package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/hashicorp/raft"
	"github.com/htcondor/cedar/message"
	cedarsecurity "github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/audit"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// Table ACLs (docs/design/table-acl.md): the daemon's side.
//
// The records live in server.TableACLsTable, which the daemon owns (in-process owner server.OwnerACL)
// from start-up, so no session writes its rows. ACL statements arrive on DBTableACL, are decided
// against the registry (server.TableACLs.Decide) and written as one row per table. The registry
// follows the table through a local watch, not through the code that wrote the row, so it is the
// same in every HA mode: the row came from DBTableACL (standalone, leader), from replication
// (follower) or from the raft log (consistent).

// Audit event types.
const (
	auditACLChanged     = "app.htcondordb.acl.changed"
	auditACLRefused     = "app.htcondordb.acl.refused"
	auditACLEnforcement = "app.htcondordb.acl.enforcement"
)

// aclMarkerFile is this node's finalization marker (finalMarker) under the database directory.
const aclMarkerFile = "table_acls.finalized"

// aclPollInterval is how often the store re-reads table_acls besides its watch: a safety net
// for what a watch does not report (the table dropped and created again, a restore).
const aclPollInterval = 5 * time.Second

// aclRole is how a node comes to hold table_acls, which decides how it establishes finalization.
type aclRole uint8

const (
	// roleWriter writes table_acls itself: standalone, or a leader-follower leader. It finalizes
	// when it first creates the table.
	roleWriter aclRole = iota
	// roleFollower replicates its leader's table_acls and takes the leader's word, from the
	// replication hello, for whether and with which nonce the leader finalized.
	roleFollower
	// roleMember is a consistent-mode member: finalization is a raft entry, and the leader
	// confirms its nonce to each member.
	roleMember
)

// leaderWord is what a follower's leader said about finalization in its replication hello.
type leaderWord struct {
	// mode is the leader's own state; known is false until a leader has answered.
	mode  server.StoredMode
	nonce string
	known bool
}

// Attributes of the meta row.
const (
	attrMetaKind      = "Kind"
	attrMetaFinalized = "Finalized"
	attrMetaNonce     = "Nonce"
	attrMetaAt        = "FinalizedAt"
)

// finalMetaAd is the meta row of a table_acls finalized with nonce.
// A zero at leaves the time out, as the raft FSM must write the same row on every member.
func finalMetaAd(nonce string, at time.Time) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(attrMetaKind, "meta")
	ad.InsertAttrBool(attrMetaFinalized, true)
	ad.InsertAttrString(attrMetaNonce, nonce)
	if !at.IsZero() {
		ad.InsertAttr(attrMetaAt, at.Unix())
	}
	return ad
}

// metaNonce is the nonce a meta row says its table_acls was finalized with, or "".
func metaNonce(ad *classad.ClassAd) string {
	if ad == nil {
		return ""
	}
	if fin, _ := ad.EvaluateAttrBool(attrMetaFinalized); !fin {
		return ""
	}
	n, _ := ad.EvaluateAttrString(attrMetaNonce)
	return n
}

// aclStore keeps the registry's stored input in step with table_acls and writes its rows.
type aclStore struct {
	cat    *db.Catalog
	acls   *server.TableACLs
	marker *finalMarker
	log    *slog.Logger
	now    func() time.Time

	// role is how this node holds table_acls.
	role func() aclRole
	// leader is what a follower's leader last said.
	leader atomic.Pointer[leaderWord]
	// writes reports whether this node takes ACL statements, and if not, who does.
	writes func() (ok bool, leader string)
	// coord is the raft coordinator in consistent mode (nil otherwise); writes are proposed
	// through it.
	coord func() *consistent.Coordinator
	// fsmRecord is the raft FSM's finalization record, on a consistent member; nil until the
	// coordinator exists.
	fsmRecord func() (nonce string, ok bool)
	// caughtUp reports, on a consistent member, whether the FSM has replayed the raft log it held at
	// start-up; nil until the coordinator exists.
	caughtUp func() bool
	// loading is set while an FSM snapshot is being restored: nothing below DAEMON is served.
	loading atomic.Bool
	// sawFinal is set once a follower's replicated table_acls has carried a finalized meta row: from
	// then on a leader that answers as one from before table ACLs is not believed.
	sawFinal atomic.Bool

	reloadMu sync.Mutex
	// lastState is the state last logged, so a standing one is logged once.
	lastState string
}

func newACLStore(cat *db.Catalog, acls *server.TableACLs, dbDir string, log *slog.Logger) *aclStore {
	s := &aclStore{
		cat:    cat,
		acls:   acls,
		marker: newFinalMarker(dbDir, aclMarkerFile),
		log:    log,
		now:    time.Now,
		role:   func() aclRole { return roleWriter },
		writes: func() (bool, string) { return true, "" },
		coord:  func() *consistent.Coordinator { return nil },
	}
	s.leader.Store(&leaderWord{})
	return s
}

// dropStrayCatalogTables drops an empty catalog table named like a virtual catalog table: a
// follower that replicated a leader's listing of them created such tables, and they hold nothing.
// One holding rows predates the reserved names; it is left alone (the virtual table shadows it for
// reads) and logged.
func dropStrayCatalogTables(cat *db.Catalog, log *slog.Logger) {
	for _, name := range server.CatalogTables() {
		d, ok := cat.Table(name)
		if !ok {
			continue
		}
		if len(d.Keys()) > 0 {
			log.Warn("table ACLs: a table holds rows under a catalog table's name; the catalog table "+
				"shadows it for reads", "table", name)
			continue
		}
		if err := cat.DropTable(name); err != nil {
			log.Warn("table ACLs: dropping an empty table named like a catalog table", "table", name, "err", err.Error())
			continue
		}
		log.Info("table ACLs: dropped an empty table named like a catalog table", "table", name)
	}
}

// forgetRestoredACLs empties table_acls after HTCONDORDB_RESTORE_FILE loaded the catalog of a
// consistent member, before raft starts. table_acls there is raft state -- the rows of Finalize
// entries and ACL statement batches -- which raft's start-up restore and log replay rebuild, so the
// backup's rows, whoever wrote them, never become this member's rules.
func forgetRestoredACLs(cat *db.Catalog, log *slog.Logger) error {
	d, ok := cat.Table(server.TableACLsTable)
	if !ok {
		return nil
	}
	keys := d.Keys()
	if len(keys) == 0 {
		return nil
	}
	tx := d.Begin()
	for _, k := range keys {
		tx.DestroyClassAd(k)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("table ACLs: emptying the restored %s: %w", server.TableACLsTable, err)
	}
	log.Warn("table ACLs: a consistent member takes "+server.TableACLsTable+" from raft, not from a restore file; "+
		"its restored rows were removed", "rows", len(keys))
	return nil
}

// claimACLTable makes table_acls the daemon's: no session writes its rows, creates or drops it.
func claimACLTable(owners *server.TableOwners) error {
	return owners.Claim(server.OwnerACL, []string{server.TableACLsTable})
}

// aclContents is what table_acls holds.
type aclContents struct {
	exists bool
	meta   *classad.ClassAd
	recs   []*server.ACLRecord
	// imps are the IMPERSONATE grants (rows keyed i:<grantee>).
	imps []*server.ImpersonationRecord
	// named are the tables the records name; unreadable is set when a row is not a record of
	// the table its key names.
	named      []string
	unreadable bool
}

func (c aclContents) empty() bool { return len(c.recs) == 0 && len(c.imps) == 0 && !c.unreadable }

func (s *aclStore) contents() aclContents {
	d, ok := s.cat.Table(server.TableACLsTable)
	if !ok {
		return aclContents{}
	}
	c := aclContents{exists: true}
	for _, k := range d.Keys() {
		ad, ok := d.LookupClassAd(k)
		if !ok {
			continue
		}
		if k == server.ACLMetaKey {
			c.meta = ad
			continue
		}
		if server.IsImpersonationKey(k) {
			ir, err := server.ParseImpersonationRecord(ad)
			if err != nil || server.ImpersonationKey(ir.Grantee) != k {
				c.unreadable = true
				continue
			}
			c.imps = append(c.imps, ir)
			continue
		}
		r, err := server.ParseACLRecord(ad)
		if err != nil || server.ACLKey(r.Table) != k {
			c.unreadable = true
			continue
		}
		c.recs = append(c.recs, r)
		c.named = append(c.named, r.Table)
	}
	return c
}

// read decides this node's stored input from table_acls and the finalization marker:
//
//   - finalized: the marker's nonce is the one the meta row carries (or table_acls holds no
//     rules), and the records apply;
//   - unfinalized: no stored rule can be legitimate here -- nothing was finalized, so rows
//     table_acls holds were not written by statements -- and they are ignored, as a daemon
//     without table ACLs ignores them;
//   - unverified: rules may exist but this node cannot establish that table_acls is the one it
//     finalized. Nothing applies, and below DAEMON every table the rows name is refused.
func (s *aclStore) read() server.StoredInput {
	c := s.contents()
	marker, mproblem := s.marker.load()
	nonce := metaNonce(c.meta)
	unverified := func(why string) server.StoredInput {
		return server.StoredInput{Mode: server.StoredUnverified, Problem: why, Named: c.named, All: c.unreadable}
	}
	finalized := func() server.StoredInput {
		if c.unreadable {
			s.log.Error("table ACLs: " + server.TableACLsTable + " holds a row that is not a record of the table its key names; it is ignored")
		}
		return server.StoredInput{Mode: server.StoredFinalized, Records: c.recs, Impersonations: c.imps}
	}
	if s.loading.Load() {
		return server.StoredInput{Mode: server.StoredUnverified, All: true, Problem: "a raft snapshot is being restored"}
	}
	if s.role() == roleMember {
		return s.readMember(c)
	}
	if s.role() == roleFollower {
		if nonce != "" {
			s.sawFinal.Store(true)
		}
		if w := s.leader.Load(); w.known && w.mode == server.StoredFinalized && w.nonce == nonce && nonce != "" && marker != nonce {
			if err := s.marker.store(nonce); err != nil {
				s.log.Error("table ACLs: recording the leader's finalization", "err", err.Error())
			} else {
				marker = nonce
			}
		}
	}
	switch {
	case marker != "" && marker == nonce:
		return finalized()
	case marker != "" && c.empty() && c.meta == nil:
		return finalized() // the daemon's table, not written yet (or emptied by a recovery)
	case marker != "":
		return unverified(fmt.Sprintf("%s does not carry this node's finalization", server.TableACLsTable))
	}
	switch s.role() {
	case roleFollower:
		w := s.leader.Load()
		switch {
		case c.empty():
			return server.StoredInput{Mode: server.StoredUnfinalized, Problem: "the leader has not reported finalization"}
		case w.known && w.mode == server.StoredUnfinalized && (nonce != "" || s.sawFinal.Load()):
			// The leader says it has no table ACLs, yet what it replicated says, or said, it
			// finalized them: believe neither.
			return unverified("the leader reports no finalization, but " + server.TableACLsTable + " carries or carried one")
		case w.known && w.mode == server.StoredUnfinalized:
			return server.StoredInput{Mode: server.StoredUnfinalized,
				Problem: "the leader has not finalized table ACLs; the rows replicated from it are ignored, as it ignores them"}
		case w.known && w.mode == server.StoredFinalized:
			return unverified("waiting for the leader's finalization to replicate")
		case w.known:
			return unverified("the leader cannot establish its own table ACLs")
		}
		return unverified("the leader has not confirmed that table ACLs are finalized")
	}
	if c.empty() {
		return server.StoredInput{Mode: server.StoredUnfinalized, Problem: "not finalized yet"}
	}
	why := server.TableACLsTable + " holds rules and this daemon has no record of finalizing it"
	if mproblem != "" {
		why += " (" + mproblem + ")"
	}
	return unverified(why + "; inspect it, then finalize or discard it")
}

// readMember is read on a consistent member: the FSM's finalization record decides. With it,
// every row of table_acls was written by the Finalize entry or an ACL statement, and applies;
// without it, no rule can be legitimate yet and the rows are ignored, as the cluster ignores them
// until its leader finalizes (which empties table_acls). The meta row is informational.
func (s *aclStore) readMember(c aclContents) server.StoredInput {
	if s.fsmRecord == nil {
		return server.StoredInput{Mode: server.StoredUnverified, All: true, Problem: "the raft state is not loaded yet"}
	}
	// Until the log written before this start has replayed, the catalog can hold a table's rows
	// without the rule that governs them: raft restored an older snapshot of table_acls, and left
	// the tables that snapshot lacks as they were.
	if s.caughtUp != nil && !s.caughtUp() {
		return server.StoredInput{Mode: server.StoredUnverified, All: true, Problem: "the raft log written before this start is replaying"}
	}
	if _, ok := s.fsmRecord(); !ok {
		return server.StoredInput{Mode: server.StoredUnfinalized,
			Problem: "the cluster has not finalized table ACLs; rows written before finalization are ignored"}
	}
	if c.unreadable {
		s.log.Error("table ACLs: " + server.TableACLsTable + " holds a row that is not a record of the table its key names; it is ignored")
	}
	return server.StoredInput{Mode: server.StoredFinalized, Records: c.recs, Impersonations: c.imps}
}

// ensure finalizes table ACLs on a node that writes table_acls itself (standalone, a
// leader-follower leader) when table_acls holds no rules: it creates the table if needed, writes
// the meta row and records the nonce. A table_acls holding rules this node has no record of
// finalizing is left alone; read reports it.
func (s *aclStore) ensure() {
	s.acls.Lock()
	defer s.acls.Unlock()
	if err := s.finalizeLocked(false); err != nil {
		s.log.Error("table ACLs: finalizing", "err", err.Error())
	}
	s.reload()
}

// errHoldsRules refuses to finalize over rules this node cannot vouch for.
var errHoldsRules = errors.New(server.TableACLsTable + " holds rules this node has no record of finalizing")

// finalizeLocked finalizes table_acls in place on a writer, under acls.Lock: keeping its nonce
// when it has one, otherwise with a fresh one. Unless trust is set it does nothing to a table
// holding rules this node did not finalize. Caller reloads.
func (s *aclStore) finalizeLocked(trust bool) error {
	c := s.contents()
	marker, _ := s.marker.load()
	nonce := metaNonce(c.meta)
	switch {
	case marker != "" && marker == nonce:
		return nil
	case !c.empty() && !trust:
		return errHoldsRules
	case nonce == "" && marker != "":
		nonce = marker
	case nonce == "":
		var err error
		if nonce, err = newNonce(); err != nil {
			return err
		}
	}
	d, ok := s.cat.Table(server.TableACLsTable)
	if !ok {
		var err error
		if d, err = s.cat.CreateTable(server.TableACLsTable); err != nil {
			return err
		}
	}
	if metaNonce(c.meta) != nonce {
		tx := d.Begin()
		tx.NewClassAd(server.ACLMetaKey, finalMetaAd(nonce, s.now()))
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return s.marker.store(nonce)
}

// discardLocked removes every row of table_acls on a writer, under acls.Lock, logging each, and
// finalizes the empty table. Caller reloads.
func (s *aclStore) discardLocked() (int, error) {
	d, ok := s.cat.Table(server.TableACLsTable)
	n := 0
	if ok {
		tx := d.Begin()
		for _, k := range d.Keys() {
			if ad, ok := d.LookupClassAd(k); ok {
				s.log.Error("table ACLs: discarding a row of "+server.TableACLsTable, "key", k, "row", ad.String())
			}
			tx.DestroyClassAd(k)
			n++
		}
		if err := tx.Commit(); err != nil {
			return 0, err
		}
	}
	nonce, err := newNonce()
	if err != nil {
		return n, err
	}
	if !ok {
		if d, err = s.cat.CreateTable(server.TableACLsTable); err != nil {
			return n, err
		}
	}
	tx := d.Begin()
	tx.NewClassAd(server.ACLMetaKey, finalMetaAd(nonce, s.now()))
	if err := tx.Commit(); err != nil {
		return n, err
	}
	return n, s.marker.store(nonce)
}

// setLeaderWord records what a follower's leader said, and re-reads table_acls.
func (s *aclStore) setLeaderWord(w leaderWord) {
	s.leader.Store(&w)
	s.reload()
}

// state is this node's own finalization: its mode and, when finalized, the nonce.
func (s *aclStore) state() (server.StoredMode, string) {
	mode, _ := s.acls.Finalization()
	if mode != server.StoredFinalized {
		return mode, ""
	}
	marker, _ := s.marker.load()
	return mode, marker
}

// reload reads table_acls and hands its records to the registry.
func (s *aclStore) reload() {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	in := s.read()
	state := in.Mode.String() + ": " + in.Problem
	if state != s.lastState {
		switch in.Mode {
		case server.StoredUnverified:
			s.log.Error("table ACLs: stored rules are not applied, and the tables they name are refused below DAEMON",
				"reason", in.Problem, "tables", strings.Join(in.Named, ","), "all_tables", in.All)
		case server.StoredUnfinalized:
			s.log.Info("table ACLs: not finalized; statements are refused", "reason", in.Problem)
		default:
			s.log.Info("table ACLs: finalized")
		}
		s.lastState = state
	}
	if err := s.acls.SetStored(in); err != nil {
		s.log.Error("table ACLs: "+err.Error(), "table", server.TableACLsTable)
	}
}

// run keeps the registry following table_acls until ctx ends: on every change its watch reports,
// and on a poll as a safety net.
func (s *aclStore) run(ctx context.Context) {
	s.reload()
	notify := make(chan struct{}, 1)
	poke := func() {
		select {
		case notify <- struct{}{}:
		default:
		}
	}
	var watching *db.DB
	var stopWatch context.CancelFunc
	watch := func() {
		d, ok := s.cat.Table(server.TableACLsTable)
		if !ok || d == watching {
			return
		}
		if stopWatch != nil {
			stopWatch()
		}
		wctx, cancel := context.WithCancel(ctx)
		cur, err := d.WatchCursor()
		if err != nil {
			cancel()
			return
		}
		seq, err := d.Watch(wctx, cur)
		if err != nil {
			cancel()
			return
		}
		watching, stopWatch = d, cancel
		go func() {
			for range seq {
				poke()
			}
			poke()
		}()
		poke()
	}
	t := time.NewTicker(aclPollInterval)
	defer t.Stop()
	defer func() {
		if stopWatch != nil {
			stopWatch()
		}
	}()
	watch()
	for {
		select {
		case <-ctx.Done():
			return
		case <-notify:
		case <-t.C:
			watch()
		}
		s.reload()
	}
}

// write stores the After record of every change in one step and waits for the registry to show it.
func (s *aclStore) write(changes []server.ACLChange, imps ...*server.ImpersonationRecord) error {
	type row struct {
		key string
		ad  *classad.ClassAd
	}
	var rows []row
	for _, c := range changes {
		if c.After != nil {
			rows = append(rows, row{server.ACLKey(c.After.Table), c.After.Ad()})
		}
	}
	for _, r := range imps { // IMPERSONATE grants: rows of their own, on the same path
		rows = append(rows, row{server.ImpersonationKey(r.Grantee), r.Ad()})
	}
	if len(rows) == 0 {
		return nil
	}
	d, have := s.cat.Table(server.TableACLsTable)
	if !have {
		return errors.New(server.TableACLsTable + " does not exist; table ACLs are not finalized")
	}
	if coord := s.coord(); coord != nil {
		b := &consistent.Batch{ACL: true}
		for _, r := range rows {
			b.Ops = append(b.Ops, consistent.Op{Kind: consistent.OpNewClassAd, Table: server.TableACLsTable,
				Key: r.key, Value: r.ad.MarshalOld()})
		}
		if err := coord.Apply(b); err != nil {
			return err
		}
	} else {
		tx := d.Begin()
		for _, r := range rows {
			tx.NewClassAd(r.key, r.ad)
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	// The watch reloads too; this makes the change visible to the caller's next request.
	s.reload()
	return nil
}

// aclController answers DBTableACL requests.
//
// Request attributes:
//
//	Action = "grant" | "revoke"   Tables, Privileges, Principals, Statement[, ExpectRevision]
//	Action = "owner"              Tables, OwnerTo ("principals" | "session_user" | "none")[, Principals],
//	                              Statement[, ExpectRevision]
//	Action = "show"               Table: the ACL as `.acl` prints it
//	Action = "explain"            Identity, Host, Table[, Op]: `.access explain`
//	Action = "announce"           Member, TableACL: a follower states the ACL version it enforces
//
// Response: Ok (bool); on failure Error (string) and Code (a stable refusal code); on success
// Note or Text (string).
type aclController struct {
	svc   *server.Service
	store *aclStore
	audit audit.AppRecorder
	log   *slog.Logger
	// members tracks replication members (mixed-version rules); nil outside HA.
	members *aclMembers
	// narrowGate refuses a statement that narrows reads while a member has not announced ACL
	// support. Nil admits.
	narrowGate func() error
	// rlsGate refuses a row-level security statement while a member does not enforce row-level
	// security. Nil admits.
	rlsGate func() error
	now     func() time.Time
}

// handle answers one request from peer at level. localRoot is an FS session on this host as root
// or the daemon's own user.
func (ac *aclController) handle(req *classad.ClassAd, peer server.Peer, level server.Level, localRoot bool) *classad.ClassAd {
	resp := classad.New()
	action, _ := req.EvaluateAttrString("Action")
	switch action {
	case "show":
		t, _ := req.EvaluateAttrString("Table")
		if t == "" {
			return failCode(resp, server.CodeBadRequest, "show needs a Table")
		}
		resp.InsertAttrBool("Ok", true)
		resp.InsertAttrString("Text", ac.svc.ACLs().Show(t))
		return resp
	case "explain":
		q := server.AccessQuestion{}
		q.User, _ = req.EvaluateAttrString("Identity")
		q.Host, _ = req.EvaluateAttrString("Host")
		q.Table, _ = req.EvaluateAttrString("Table")
		q.Op, _ = req.EvaluateAttrString("Op")
		// An identity may ask about itself; asking about another is ADMINISTRATOR or DAEMON.
		if level < server.LevelAdministrator && !localRoot && !sameIdentity(q.User, peer.Acting) {
			return failCode(resp, server.CodeNotOwner, "explaining another identity's access needs ADMINISTRATOR")
		}
		text, err := ac.svc.ExplainAccess(q)
		if err != nil {
			return failCode(resp, server.CodeBadRequest, err.Error())
		}
		resp.InsertAttrBool("Ok", true)
		resp.InsertAttrString("Text", text)
		return resp
	case actionUnverified:
		if level != server.LevelDaemon && !localRoot {
			return failCode(resp, server.CodeNotOwner, "listing "+server.TableACLsTable+" needs DAEMON or a local root session")
		}
		n, digest, text := ac.store.rows()
		resp.InsertAttrBool("Ok", true)
		resp.InsertAttrString("Text", fmt.Sprintf("%s-- %d row(s), digest %s\n", text, n, digest))
		return resp
	case actionFinalize, actionDiscard:
		caller := server.ACLCaller{Level: level, Peer: peer, LocalRoot: localRoot}
		var note string
		var err error
		if level != server.LevelDaemon && !localRoot {
			err = &server.ACLError{Code: server.CodeNotOwner, Msg: action + " needs DAEMON or a local root session"}
		} else {
			digest, _ := req.EvaluateAttrString("Digest")
			note, err = ac.recoverACLs(action, caller, digest)
		}
		ac.recordRecovery(action, caller, note, err)
		if err != nil {
			ae := server.AsACLError(err)
			return failCode(resp, ae.Code, ae.Error())
		}
		resp.InsertAttrBool("Ok", true)
		resp.InsertAttrString("Note", note)
		return resp
	case server.ACLGrant, server.ACLRevoke, server.ACLOwner,
		server.ACLRLS, server.ACLCreatePolicy, server.ACLAlterPolicy, server.ACLDropPolicy:
	case server.ACLGrantImpersonate, server.ACLRevokeImpersonate:
		return ac.handleImpersonation(req, peer, level, localRoot)
	default:
		return failCode(resp, server.CodeBadRequest, fmt.Sprintf("unknown ACL action %q", action))
	}
	st, err := statementFromAd(req)
	if err != nil {
		return failCode(resp, server.CodeBadRequest, err.Error())
	}
	caller := server.ACLCaller{Level: level, Peer: peer, LocalRoot: localRoot}
	changes, err := ac.execute(st, caller)
	if err != nil {
		ae := server.AsACLError(err)
		ac.recordRefused(st, caller, ae)
		return failCode(resp, ae.Code, ae.Error())
	}
	n := 0
	for _, c := range changes {
		if c.After != nil {
			n++
			ac.recordChanged(st, caller, c)
		}
	}
	resp.InsertAttrBool("Ok", true)
	if n == 0 {
		resp.InsertAttrString("Note", "no change")
	} else {
		resp.InsertAttrString("Note", fmt.Sprintf("ACL changed on %d table(s)", n))
	}
	return resp
}

// Recovery actions for a table_acls this node cannot establish (`.acl unverified`, `.acl finalize
// <digest>`, `.acl discard`).
const (
	actionUnverified = "unverified"
	actionFinalize   = "finalize"
	actionDiscard    = "discard"
)

// auditACLRecovery records a recovery action.
const auditACLRecovery = "app.htcondordb.acl.recovery"

// recoverACLs runs a recovery action:
//
//   - finalize keeps table_acls as it is and records it as this node's: on a writer (standalone, a
//     leader-follower leader) whatever it holds, after an administrator has inspected it; on a raft
//     leader only a table_acls the cluster finalized, whose nonce this node lost.
//   - discard removes every row of table_acls, logging each, and finalizes it empty; only on a
//     writer, since on a cluster the rules are every member's and a member's copy is replicated.
//
// A follower takes its leader's table ACLs and runs neither.
func (ac *aclController) recoverACLs(action string, caller server.ACLCaller, digest string) (string, error) {
	store := ac.store
	if ok, leader := store.writes(); !ok {
		msg := "this node does not take ACL statements"
		if leader != "" {
			msg += "; send them to the leader at " + leader
		}
		return "", &server.ACLError{Code: server.CodeNotLeader, Msg: msg}
	}
	acls := ac.svc.ACLs()
	acls.Lock()
	defer acls.Unlock()
	var note string
	switch {
	case store.role() == roleMember:
		return "", &server.ACLError{Code: server.CodeBadRequest, Msg: "a consistent cluster finalizes table ACLs by " +
			"itself: its leader does once every voter supports them, and that empties table_acls of rows written " +
			"before; there is nothing to finalize or discard on one member"}
	case action == actionDiscard:
		n, err := store.discardLocked()
		if err != nil {
			return "", err
		}
		note = fmt.Sprintf("%d row(s) of %s discarded; table ACLs finalized empty", n, server.TableACLsTable)
	default:
		// Finalizing adopts whatever table_acls holds, so it takes the digest of exactly what the
		// administrator inspected (.acl unverified).
		n, want, _ := store.rows()
		if digest != want {
			return "", &server.ACLError{Code: server.CodeBadRequest, Msg: fmt.Sprintf("%s holds %d row(s), digest %s; "+
				"inspect them with .acl unverified, then run .acl finalize %s to keep them", server.TableACLsTable, n, want, want)}
		}
		if err := store.finalizeLocked(true); err != nil {
			return "", err
		}
		note = fmt.Sprintf("%s finalized as it stands (%d row(s), digest %s)", server.TableACLsTable, n, want)
	}
	store.reload()
	if ac.members != nil {
		// A follower's session carries the finalization its hello reported; this one replaced it.
		ac.members.dropReplicas()
	}
	return note, nil
}

// recordRecovery audits a recovery action, done or refused.
func (ac *aclController) recordRecovery(action string, caller server.ACLCaller, note string, err error) {
	e := audit.NewAppEvent(auditACLRecovery, caller.Peer.Session.User)
	e.Time = ac.now()
	e.Peer = caller.Peer.Addr
	e.Details = map[string]any{"Action": action, "Note": note, "Level": caller.Level.String(), "LocalRoot": caller.LocalRoot}
	if err != nil {
		ae := server.AsACLError(err)
		e.Outcome, e.Reason, e.Error = audit.OutcomeDenied, ae.Code, ae.Msg
		ac.log.Info("table ACLs: recovery refused", "action", action, "code", ae.Code, "err", ae.Msg,
			"session_user", caller.Peer.Session.User)
	} else {
		e.Outcome = audit.OutcomeSuccess
		ac.log.Warn("table ACLs: recovery", "action", action, "note", note, "session_user", caller.Peer.Session.User)
	}
	ac.audit.RecordApp(context.Background(), e)
}

// rows lists every row of table_acls, as `.acl unverified` shows them, with their count and a
// digest naming exactly that content.
func (s *aclStore) rows() (n int, digest, text string) {
	h := sha256.New()
	var b strings.Builder
	if d, ok := s.cat.Table(server.TableACLsTable); ok {
		keys := d.Keys()
		slices.Sort(keys)
		for _, k := range keys {
			ad, ok := d.LookupClassAd(k)
			if !ok {
				continue
			}
			row := ad.String()
			h.Write([]byte(k + "\x00" + row + "\n"))
			fmt.Fprintf(&b, "%s\t%s\n", k, row)
			n++
		}
	}
	return n, hex.EncodeToString(h.Sum(nil)[:8]), b.String()
}

// execute decides and writes one statement, serialized against every other.
func (ac *aclController) execute(st server.ACLStatement, caller server.ACLCaller) ([]server.ACLChange, error) {
	if ok, leader := ac.store.writes(); !ok {
		msg := "this node does not take ACL statements"
		if leader != "" {
			msg += "; send them to the leader at " + leader
		}
		return nil, &server.ACLError{Code: server.CodeNotLeader, Msg: msg}
	}
	acls := ac.svc.ACLs()
	acls.Lock()
	defer acls.Unlock()
	if coord := ac.store.coord(); coord != nil {
		// Every committed entry applied here, and so in the registry, before the check: a leader
		// change between this and the propose fails the propose, and the new leader's barrier
		// includes whatever this one committed.
		if err := coord.Barrier(); err != nil {
			addr, _ := coord.LeaderAddr()
			return nil, &server.ACLError{Code: server.CodeNotLeader, Msg: "not the raft leader (" + err.Error() + "); leader: " + addr}
		}
		ac.store.reload()
	}
	if server.IsRowSecurityKind(st.Kind) && ac.rlsGate != nil {
		// Before the decision, not only for statements that narrow: a member that does not enforce
		// row-level security would serve a table's rows without any of it.
		if mode, _ := acls.Finalization(); mode == server.StoredFinalized {
			if err := ac.rlsGate(); err != nil {
				return nil, err
			}
		}
	}
	changes, err := acls.Decide(st, caller, ac.now(), ac.narrowGate)
	if err != nil {
		return nil, err
	}
	if err := ac.store.write(changes); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			// Whether a lost-leadership entry commits is unknown; the statement is safe to
			// repeat on the new leader (a repeated claim by its winner is a no-op).
			return nil, &server.ACLError{Code: server.CodeNotLeader, Msg: "leadership changed while storing the ACL (" +
				err.Error() + "); send the statement to the new leader"}
		}
		return nil, fmt.Errorf("storing the ACL: %w", err)
	}
	return changes, nil
}

func sameIdentity(user string, id server.Identity) bool {
	return id.Authenticated && user != "" && strings.EqualFold(user, id.User)
}

// failCode is fail with a refusal code.
func failCode(resp *classad.ClassAd, code, msg string) *classad.ClassAd {
	resp.InsertAttrString("Code", code)
	return fail(resp, msg)
}

// statementFromAd reads an ACL statement from a request.
func statementFromAd(req *classad.ClassAd) (server.ACLStatement, error) {
	st := server.ACLStatement{}
	st.Kind, _ = req.EvaluateAttrString("Action")
	st.Text, _ = req.EvaluateAttrString("Statement")
	st.OwnerTo, _ = req.EvaluateAttrString("OwnerTo")
	st.ExpectRevision, _ = req.EvaluateAttrInt("ExpectRevision")
	var err error
	if st.Tables, err = adStrings(req, "Tables"); err != nil {
		return st, err
	}
	if st.Principals, err = adStrings(req, "Principals"); err != nil {
		return st, err
	}
	if rerr := rlsFromAd(req, &st); rerr != nil {
		return st, rerr
	}
	names, err := adStrings(req, "Privileges")
	if err != nil {
		return st, err
	}
	for _, n := range names {
		p, err := server.ParsePrivilege(n)
		if err != nil {
			return st, err
		}
		st.Privileges |= p
	}
	return st, nil
}

// adStrings reads a list of strings; absent is nil.
func adStrings(ad *classad.ClassAd, name string) ([]string, error) {
	if _, ok := ad.Lookup(name); !ok {
		return nil, nil
	}
	v := ad.EvaluateAttr(name)
	if !v.IsList() {
		return nil, fmt.Errorf("%s is not a list", name)
	}
	items, _ := v.ListValue()
	out := make([]string, 0, len(items))
	for _, it := range items {
		s, err := it.StringValue()
		if err != nil {
			return nil, fmt.Errorf("%s holds a non-string", name)
		}
		out = append(out, s)
	}
	return out, nil
}

func (ac *aclController) baseEvent(typ string, st server.ACLStatement, caller server.ACLCaller) audit.AppEvent {
	e := audit.NewAppEvent(typ, caller.Peer.Session.User)
	e.Time = ac.now()
	e.Peer = caller.Peer.Addr
	if caller.Peer.Acting.User != caller.Peer.Session.User {
		e.OnBehalfOf = caller.Peer.Acting.User
	}
	e.Details = map[string]any{
		"Statement":   st.Text,
		"SessionUser": caller.Peer.Session.User,
		"ActingUser":  caller.Peer.Acting.User,
		"Level":       caller.Level.String(),
		"LocalRoot":   caller.LocalRoot,
	}
	return e
}

func (ac *aclController) recordChanged(st server.ACLStatement, caller server.ACLCaller, c server.ACLChange) {
	e := ac.baseEvent(auditACLChanged, st, caller)
	e.Outcome = audit.OutcomeSuccess
	e.Target = c.Table
	e.Subject = c.Table
	e.Details["Table"] = c.Table
	e.Details["Revision"] = c.After.Revision
	e.Details["After"] = c.After.Ad().String()
	if c.Before != nil {
		e.Details["Before"] = c.Before.Ad().String()
	}
	ac.audit.RecordApp(context.Background(), e)
	ac.log.Info("table ACL changed", "table", c.Table, "statement", st.Text, "session_user", caller.Peer.Session.User,
		"acting_user", caller.Peer.Acting.User, "level", caller.Level.String(), "revision", c.After.Revision)
}

func (ac *aclController) recordRefused(st server.ACLStatement, caller server.ACLCaller, ae *server.ACLError) {
	e := ac.baseEvent(auditACLRefused, st, caller)
	e.Outcome = audit.OutcomeDenied
	e.Reason = ae.Code
	e.Error = ae.Msg
	e.Target = strings.Join(st.Tables, ",")
	e.Details["Code"] = ae.Code
	e.Details["Tables"] = st.Tables
	ac.audit.RecordApp(context.Background(), e)
	ac.log.Info("table ACL statement refused", "tables", strings.Join(st.Tables, ","), "statement", st.Text,
		"code", ae.Code, "err", ae.Msg, "session_user", caller.Peer.Session.User, "level", caller.Level.String())
}

// isLocalRoot reports whether c is an FS session from this host as root: the break-glass identity
// that may run every ACL statement. The daemon's own account is not enough.
func isLocalRoot(c *cedarserver.Conn) bool {
	if c.Negotiation == nil || !c.Negotiation.Authentication || c.Negotiation.NegotiatedAuth != cedarsecurity.AuthFS {
		return false
	}
	if !isLoopback(c.RemoteAddr) {
		return false
	}
	// FS proved the peer's local account; root is uid 0 on this host.
	name, _, _ := strings.Cut(c.AuthorizationUser(), "@")
	return name == "root"
}

func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// registerACLControl installs the DBTableACL handler on srv, at READ: who may run which statement
// is decided per statement (server.TableACLs.Decide).
func registerACLControl(srv *cedarserver.Server, ac *aclController) {
	srv.Handle(command.DBTableACL, func(hctx context.Context, c *cedarserver.Conn) error {
		reqAd, err := message.NewMessageFromStream(c.Stream).GetClassAd(hctx)
		if err != nil {
			return err
		}
		respAd := ac.handle(reqAd, server.PeerOf(c), ac.svc.LevelOf(c), isLocalRoot(c))
		resp := message.NewMessageForStream(c.Stream)
		if err := resp.PutClassAd(hctx, respAd); err != nil {
			return err
		}
		return resp.FinishMessage(hctx)
	}, "READ")
}

// ACL configuration knobs.
const (
	knobACLEnforce     = "HTCONDORDB_ACL_ENFORCE"
	knobACLClaim       = "HTCONDORDB_ACL_CLAIM"
	knobACLClaimTables = "HTCONDORDB_ACL_CLAIM_TABLES"
	tableLockedSuffix  = "_ACL_LOCKED"
)

// aclConfigFrom reads the ACL knobs.
func aclConfigFrom(cfg *config.Config) server.ACLConfig {
	c := server.DefaultACLConfig()
	c.Enforce = !configBoolDefaultTrueIsFalse(cfg, knobACLEnforce)
	if v, set := cfg.Get(knobACLClaim); set {
		c.Claim = splitEntries(v)
	}
	if v, set := cfg.Get(knobACLClaimTables); set {
		c.ClaimTables = splitEntries(v)
	}
	c.Locked = lockedTables(cfg)
	return c
}

func splitEntries(v string) []string {
	return strings.FieldsFunc(v, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	})
}

// lockedTables returns every table HTCONDORDB_TABLE_<NAME>_ACL_LOCKED sets true.
func lockedTables(cfg *config.Config) []string {
	var out []string
	seen := map[string]bool{}
	for _, key := range cfg.Keys() {
		table, ok := tableKnobTable(key, tableLockedSuffix)
		if !ok || seen[table] {
			continue
		}
		seen[table] = true
		if configBool(cfg, tableOwnerPrefix+strings.ToUpper(table)+tableLockedSuffix) {
			out = append(out, table)
		}
	}
	return out
}

// tableKnobTable returns the table an HTCONDORDB_TABLE_<NAME><suffix> knob names, lower-cased. A
// knob scoped to this daemon (HTCONDORDB.HTCONDORDB_TABLE_...) counts as the plain one.
func tableKnobTable(key, suffix string) (string, bool) {
	bare := strings.ToUpper(key)
	if i := strings.LastIndexByte(bare, '.'); i >= 0 {
		bare = bare[i+1:]
	}
	name, ok := strings.CutPrefix(bare, tableOwnerPrefix)
	if !ok {
		return "", false
	}
	name, ok = strings.CutSuffix(name, suffix)
	if !ok || name == "" {
		return "", false
	}
	return strings.ToLower(name), true
}

// aclEnforcement applies HTCONDORDB_ACL_ENFORCE and the other ACL knobs on start-up and every
// reconfigure, logging at Error while enforcement is off, and recording each change of it.
type aclEnforcement struct {
	acls  *server.TableACLs
	audit audit.AppRecorder
	log   *slog.Logger

	mu   sync.Mutex
	last *bool
}

func (ae *aclEnforcement) apply(cfg *config.Config) error {
	c := aclConfigFrom(cfg)
	if err := ae.acls.SetConfig(c); err != nil {
		return err
	}
	ae.mu.Lock()
	changed := ae.last == nil || *ae.last != c.Enforce
	first := ae.last == nil
	on := c.Enforce
	ae.last = &on
	ae.mu.Unlock()
	if !c.Enforce {
		ae.warnOff()
	}
	if changed && (!first || !c.Enforce) {
		e := audit.NewAppEvent(auditACLEnforcement, "")
		e.Outcome = audit.OutcomeSuccess
		e.Details = map[string]any{"Enforcement": enforcementWord(c.Enforce)}
		ae.audit.RecordApp(context.Background(), e)
		ae.log.Info("table ACL enforcement changed", "enforcement", enforcementWord(c.Enforce))
	}
	return nil
}

func (ae *aclEnforcement) warnOff() {
	ae.log.Error("table ACLs are NOT enforced (" + knobACLEnforce + " = false): stored owners and privileges " +
		"are ignored; only config owners and in-process writers apply")
}

// remind logs at Error every hour while enforcement is off, until ctx ends.
func (ae *aclEnforcement) remind(ctx context.Context) {
	t := time.NewTicker(time.Hour)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !ae.acls.Enforced() {
				ae.warnOff()
			}
		}
	}
}

func enforcementWord(on bool) string {
	if on {
		return "on"
	}
	return "off"
}

// aclAugment adds the ACL attributes to the collector ad and the DBSyncStatus reply.
func aclAugment(acls *server.TableACLs, next func(*classad.ClassAd)) func(*classad.ClassAd) {
	return func(ad *classad.ClassAd) {
		if next != nil {
			next(ad)
		}
		ad.InsertAttr("HTCondorDBTableACL", server.ACLProtocolVersion)
		ad.InsertAttrString("ACLEnforcement", enforcementWord(acls.Enforced()))
		mode, _ := acls.Finalization()
		ad.InsertAttrString("ACLFinalization", mode.String())
	}
}
