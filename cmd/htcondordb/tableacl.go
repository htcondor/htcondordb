package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os/user"
	"strings"
	"sync"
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
	"github.com/htcondor/htcondordb/schedule"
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

// aclKeyFile holds the ACL key (server/acl_seal.go) under the database directory.
const aclKeyFile = "table_acls.trust"

// aclPollInterval is how often the store re-reads table_acls besides its watch: a safety net
// for what a watch does not report (the table dropped and created again, a restore).
const aclPollInterval = 5 * time.Second

// aclStore keeps the registry's stored input in step with table_acls and writes its rows.
type aclStore struct {
	cat  *db.Catalog
	acls *server.TableACLs
	// keys holds the ACL key every row is sealed under, in aclKeyFile. Only this node's own
	// first write of an empty table_acls makes one; a follower or raft member takes its leader's.
	keys *schedule.TrustStore
	log  *slog.Logger

	// writes reports whether this node takes ACL statements, and if not, who does.
	writes func() (ok bool, leader string)
	// coord is the raft coordinator in consistent mode (nil otherwise); writes are proposed
	// through it.
	coord func() *consistent.Coordinator

	reloadMu sync.Mutex
	// lastProblem is the adoption problem last logged, so a standing one is logged once.
	lastProblem string
}

func newACLStore(cat *db.Catalog, acls *server.TableACLs, dbDir string, log *slog.Logger) *aclStore {
	return &aclStore{
		cat:    cat,
		acls:   acls,
		keys:   schedule.NewTrustStoreFor(dbDir, aclKeyFile, server.TableACLsTable, server.ACLMetaKey),
		log:    log,
		writes: func() (bool, string) { return true, "" },
		coord:  func() *consistent.Coordinator { return nil },
	}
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

// claimACLTable makes table_acls the daemon's: no session writes its rows, creates or drops it.
func claimACLTable(owners *server.TableOwners) error {
	return owners.Claim(server.OwnerACL, []string{server.TableACLsTable})
}

// key is the ACL key this node holds, or nil.
func (s *aclStore) key() []byte {
	k, err := hex.DecodeString(s.keys.Token())
	if err != nil || len(k) == 0 {
		return nil
	}
	return k
}

// keyOrCreate is the ACL key, made now when this node has none and table_acls holds no rows: a
// table with rows was sealed under a key this node must be given, not one it invents.
func (s *aclStore) keyOrCreate() ([]byte, error) {
	if k := s.key(); k != nil {
		return k, nil
	}
	if d, ok := s.cat.Table(server.TableACLsTable); ok && len(d.Keys()) > 0 {
		why := "this daemon holds no key for its rows"
		if p := s.keys.Problem(); p != "" {
			why += " (" + p + ")"
		}
		return nil, errors.New(server.TableACLsTable + ": " + why)
	}
	tok, err := schedule.NewToken()
	if err != nil {
		return nil, err
	}
	if err := s.keys.Set(tok); err != nil {
		return nil, err
	}
	return s.key(), nil
}

// attrACLKey carries the ACL key, hex, in a leader's reply to a member's announcement.
const attrACLKey = "TableACLKey"

// addKeyTo puts this node's ACL key into a reply to a member's announcement, making the key when
// this node has none and table_acls holds no rows.
func (s *aclStore) addKeyTo(resp *classad.ClassAd) {
	key, err := s.keyOrCreate()
	if err != nil {
		s.log.Error("table ACLs: no key to give a member", "err", err.Error())
		return
	}
	resp.InsertAttrString(attrACLKey, hex.EncodeToString(key))
}

// setKey takes the ACL key a leader gave this node (hex), and re-reads table_acls under it.
func (s *aclStore) setKey(hexKey string) error {
	if hexKey == s.keys.Token() {
		return nil
	}
	if err := s.keys.Set(hexKey); err != nil {
		return err
	}
	s.reload()
	return nil
}

// ensure creates table_acls, sealed under this node's key, when it does not exist or holds no
// rows, on a node that writes locally (standalone or a leader-follower leader). It does not fail
// start-up: a table it cannot adopt is reported and left alone.
func (s *aclStore) ensure() {
	d, ok := s.cat.Table(server.TableACLsTable)
	if ok && len(d.Keys()) > 0 {
		return
	}
	key, err := s.keyOrCreate()
	if err != nil {
		s.log.Error("table ACLs: "+err.Error(), "table", server.TableACLsTable)
		return
	}
	if !ok {
		if d, err = s.cat.CreateTable(server.TableACLsTable); err != nil {
			s.log.Error("table ACLs: creating "+server.TableACLsTable, "err", err.Error())
			return
		}
	}
	meta, err := server.ACLMetaAd(key)
	if err != nil {
		s.log.Error("table ACLs: writing the meta row", "err", err.Error())
		return
	}
	tx := d.Begin()
	tx.NewClassAd(server.ACLMetaKey, meta)
	if err := tx.Commit(); err != nil {
		s.log.Error("table ACLs: writing the meta row", "err", err.Error())
	}
}

// reload reads table_acls and hands its records to the registry.
func (s *aclStore) reload() {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	adopted, problem, recs := s.read()
	if problem != s.lastProblem {
		if problem != "" {
			s.log.Error("table ACLs: "+server.TableACLsTable+" is not adopted; stored ACLs are not applied and "+
				"ACL statements are refused until it is dropped or renamed", "reason", problem)
		} else if s.lastProblem != "" {
			s.log.Info("table ACLs: " + server.TableACLsTable + " adopted")
		}
		s.lastProblem = problem
	}
	if err := s.acls.SetStored(adopted, problem, recs); err != nil {
		s.log.Error("table ACLs: "+err.Error(), "table", server.TableACLsTable)
	}
}

// read returns table_acls' adoption state and records. It is adopted when it holds no rows, or
// when every row carries a seal this node's key verifies; then its records apply.
func (s *aclStore) read() (adopted bool, problem string, recs []*server.ACLRecord) {
	d, ok := s.cat.Table(server.TableACLsTable)
	if !ok {
		return true, "", nil
	}
	keys := d.Keys()
	if len(keys) == 0 {
		return true, "", nil
	}
	key := s.key()
	if key == nil {
		why := "it holds rows and this daemon holds no key for them"
		if p := s.keys.Problem(); p != "" {
			why += " (" + p + ")"
		}
		return false, why, nil
	}
	for _, k := range keys {
		ad, ok := d.LookupClassAd(k)
		if !ok {
			continue
		}
		if !server.VerifyACLRow(key, k, ad) {
			why := fmt.Sprintf("row %q is not sealed under this daemon's key (key id %s)", k, server.ACLKeyID(key))
			if id, _ := ad.EvaluateAttrString(server.AttrKeyID); id != "" && id != server.ACLKeyID(key) {
				why += fmt.Sprintf("; it names key id %s", id)
			}
			return false, why, nil
		}
		if k == server.ACLMetaKey {
			continue
		}
		r, err := server.ParseACLRecord(ad)
		if err != nil || server.ACLKey(r.Table) != k {
			s.log.Error("table ACLs: unreadable record", "key", k, "err", fmt.Sprint(err))
			continue
		}
		recs = append(recs, r)
	}
	return true, "", recs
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
func (s *aclStore) write(changes []server.ACLChange) error {
	var rows []*server.ACLRecord
	for _, c := range changes {
		if c.After != nil {
			rows = append(rows, c.After)
		}
	}
	if len(rows) == 0 {
		return nil
	}
	key, err := s.keyOrCreate()
	if err != nil {
		return err
	}
	meta, err := server.ACLMetaAd(key)
	if err != nil {
		return err
	}
	sealed := make([]*classad.ClassAd, len(rows))
	for i, r := range rows {
		if sealed[i], err = r.SealedAd(key); err != nil {
			return err
		}
	}
	d, have := s.cat.Table(server.TableACLsTable)
	needMeta := !have
	if have {
		_, hasMeta := d.LookupClassAd(server.ACLMetaKey)
		needMeta = !hasMeta
	}
	if coord := s.coord(); coord != nil {
		b := &consistent.Batch{}
		if needMeta {
			b.Ops = append(b.Ops, consistent.Op{Kind: consistent.OpNewClassAd, Table: server.TableACLsTable,
				Key: server.ACLMetaKey, Value: meta.MarshalOld()})
		}
		for i, r := range rows {
			b.Ops = append(b.Ops, consistent.Op{Kind: consistent.OpNewClassAd, Table: server.TableACLsTable,
				Key: server.ACLKey(r.Table), Value: sealed[i].MarshalOld()})
		}
		if err := coord.Apply(b); err != nil {
			return err
		}
	} else {
		if !have {
			if d, err = s.cat.CreateTable(server.TableACLsTable); err != nil {
				return err
			}
		}
		tx := d.Begin()
		if needMeta {
			tx.NewClassAd(server.ACLMetaKey, meta)
		}
		for i, r := range rows {
			tx.NewClassAd(server.ACLKey(r.Table), sealed[i])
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
	now        func() time.Time
	// daemonUser is the local account the daemon runs as; an FS session as it, or as root, is
	// local root.
	daemonUser string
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
	case "announce":
		if level != server.LevelDaemon {
			return failCode(resp, server.CodeNotOwner, "only DAEMON announces replication support")
		}
		v, _ := req.EvaluateAttrInt("TableACL")
		if ac.members != nil {
			ac.members.announce(peer, int(v))
		}
		if v >= server.ACLProtocolVersion {
			// The follower seals nothing; it needs the key to tell this daemon's rows from rows
			// nobody vouches for.
			ac.store.addKeyTo(resp)
		}
		resp.InsertAttrBool("Ok", true)
		return resp
	case server.ACLGrant, server.ACLRevoke, server.ACLOwner:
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

// isLocalRoot reports whether c is an FS session on this host as root or the daemon's own user.
func isLocalRoot(c *cedarserver.Conn, daemonUser string) bool {
	if c.Negotiation == nil || !c.Negotiation.Authentication || c.Negotiation.NegotiatedAuth != cedarsecurity.AuthFS {
		return false
	}
	if !isLoopback(c.RemoteAddr) {
		return false
	}
	name, _, _ := strings.Cut(c.AuthorizationUser(), "@")
	return name == "root" || (daemonUser != "" && name == daemonUser)
}

func isLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// currentUserName is the local account the daemon runs as.
func currentUserName() string {
	u, err := user.Current()
	if err != nil {
		return ""
	}
	return u.Username
}

// registerACLControl installs the DBTableACL handler on srv, at READ: who may run which statement
// is decided per statement (server.TableACLs.Decide).
func registerACLControl(srv *cedarserver.Server, ac *aclController) {
	srv.Handle(command.DBTableACL, func(hctx context.Context, c *cedarserver.Conn) error {
		reqAd, err := message.NewMessageFromStream(c.Stream).GetClassAd(hctx)
		if err != nil {
			return err
		}
		respAd := ac.handle(reqAd, server.PeerOf(c), ac.svc.LevelOf(c), isLocalRoot(c, ac.daemonUser))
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
		adopted, _ := acls.Adoption()
		ad.InsertAttrBool("ACLTableAdopted", adopted)
	}
}
