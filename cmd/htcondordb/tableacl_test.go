package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/cedar/stream"
	"github.com/htcondor/golang-htcondor/audit"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/ha/leaderfollower"
	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/server"
)

const (
	aclOwner = "iri@ap.example"
	aclBob   = "bob@ap.example"
	aclAdmin = "admin@ap.example"
	aclDmn   = "condor@ap.example"
)

// recorder collects audit events.
type recorder struct {
	mu     sync.Mutex
	events []audit.AppEvent
}

func (r *recorder) RecordApp(_ context.Context, e audit.AppEvent) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *recorder) of(typ string) []audit.AppEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []audit.AppEvent
	for _, e := range r.events {
		if e.Type == typ {
			out = append(out, e)
		}
	}
	return out
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// aclNode is one daemon's ACL machinery over a service.
type aclNode struct {
	svc   *server.Service
	store *aclStore
	ctl   *aclController
	rec   *recorder
	dir   string
}

func newACLNode(t *testing.T, dir string, ensure bool) *aclNode {
	t.Helper()
	svc, err := server.New(server.Config{Dir: dir, Authorize: func(_, _, _ string) bool { return true }, DisableMaintenance: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	n := &aclNode{svc: svc, rec: &recorder{}, dir: dir}
	n.store = newACLStore(svc.Catalog(), svc.ACLs(), dir, quietLog())
	if err := claimACLTable(svc.Owners()); err != nil {
		t.Fatal(err)
	}
	if ensure {
		n.store.ensure()
	}
	n.store.reload()
	n.ctl = &aclController{svc: svc, store: n.store, audit: n.rec, log: quietLog(),
		members: newACLMembers(svc.ACLs(), quietLog()), now: time.Now}
	n.ctl.narrowGate = n.ctl.members.narrowGate
	return n
}

func peerOf(user string) server.Peer { return server.NewPeer("", user, "192.0.2.9:9618", true) }

// stmt builds a DBTableACL request from SQL, as htcondordb-cli does.
func stmt(t *testing.T, sql string) *classad.ClassAd {
	t.Helper()
	st, err := repl.Parse(sql)
	if err != nil {
		t.Fatalf("parse %q: %v", sql, err)
	}
	if st.ACL == nil {
		t.Fatalf("%q is not an ACL statement", sql)
	}
	sp := st.ACL
	return aclAd(repl.ACLRequest{Action: sp.Action, Tables: sp.Tables, Privileges: sp.Privileges,
		Principals: sp.Principals, OwnerTo: sp.OwnerTo, Statement: sp.Render()})
}

func aclAd(r repl.ACLRequest) *classad.ClassAd {
	req := classad.New()
	req.InsertAttrString("Action", r.Action)
	for name, v := range map[string][]string{"Tables": r.Tables, "Privileges": r.Privileges, "Principals": r.Principals} {
		if len(v) > 0 {
			_ = req.Set(name, v)
		}
	}
	for name, v := range map[string]string{"OwnerTo": r.OwnerTo, "Statement": r.Statement, "Table": r.Table,
		"Identity": r.Identity, "Op": r.Op} {
		if v != "" {
			req.InsertAttrString(name, v)
		}
	}
	return req
}

func (n *aclNode) run(t *testing.T, sql, user string, level server.Level) (ok bool, code, msg string) {
	t.Helper()
	resp := n.ctl.handle(stmt(t, sql), peerOf(user), level, false)
	ok, _ = resp.EvaluateAttrBool("Ok")
	code, _ = resp.EvaluateAttrString("Code")
	msg, _ = resp.EvaluateAttrString("Error")
	if ok {
		msg, _ = resp.EvaluateAttrString("Note")
	}
	return ok, code, msg
}

func (n *aclNode) mustRun(t *testing.T, sql, user string, level server.Level) {
	t.Helper()
	if ok, code, msg := n.run(t, sql, user, level); !ok {
		t.Fatalf("%s as %s: %s [%s]", sql, user, msg, code)
	}
}

// TestACLControllerAudit: every change and every refusal is exactly one journal record carrying
// both identities, and the record lands in table_acls.
func TestACLControllerAudit(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	if _, err := n.svc.Catalog().CreateTable("svc"); err != nil {
		t.Fatal(err)
	}
	n.mustRun(t, "ALTER TABLE svc OWNER TO SESSION_USER", aclOwner, server.LevelWrite)
	n.mustRun(t, "GRANT SELECT, INSERT ON svc TO 'bob@ap.example'", aclOwner, server.LevelWrite)
	if ok, code, _ := n.run(t, "GRANT DECRYPT ON svc TO 'bob@ap.example'", aclOwner, server.LevelWrite); ok || code != server.CodeNotOwner {
		t.Errorf("owner grants DECRYPT: ok=%v code=%s", ok, code)
	}
	// A no-op is not audited.
	n.mustRun(t, "GRANT SELECT ON svc TO 'bob@ap.example'", aclOwner, server.LevelWrite)

	changed, refused := n.rec.of(auditACLChanged), n.rec.of(auditACLRefused)
	if len(changed) != 2 || len(refused) != 1 {
		t.Fatalf("events: %d changed, %d refused; want 2 and 1", len(changed), len(refused))
	}
	for _, e := range append(changed, refused...) {
		if e.Details["SessionUser"] != aclOwner || e.Details["ActingUser"] != aclOwner || e.Actor != aclOwner {
			t.Errorf("event %s identities: %+v", e.Type, e.Details)
		}
	}
	if changed[1].Details["Statement"] != "GRANT SELECT, INSERT ON svc TO 'bob@ap.example'" {
		t.Errorf("statement recorded as %q", changed[1].Details["Statement"])
	}
	if refused[0].Reason != server.CodeNotOwner || refused[0].Outcome != audit.OutcomeDenied {
		t.Errorf("refusal event %+v", refused[0])
	}
	d, _ := n.svc.Catalog().Table(server.TableACLsTable)
	ad, ok := d.LookupClassAd(server.ACLKey("svc"))
	if !ok {
		t.Fatal("no table_acls row for svc")
	}
	r, err := server.ParseACLRecord(ad)
	if err != nil || r.Revision != 2 || !slices.Equal(r.Owner, []string{aclOwner}) {
		t.Errorf("stored record %+v %v", r, err)
	}
	// The registry enforces it.
	if acc := n.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("svc"); !acc.Insert || acc.Update {
		t.Errorf("bob's access %+v", acc)
	}
}

// TestACLClaimRaceStandalone: N concurrent claims of one name; exactly one owner and one
// acl.changed event.
func TestACLClaimRaceStandalone(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	const N = 24
	var wg sync.WaitGroup
	results := make([]bool, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			resp := n.ctl.handle(stmt(t, "ALTER TABLE iri_jobs OWNER TO SESSION_USER"),
				peerOf(fmt.Sprintf("svc%d@ap.example", i)), server.LevelWrite, false)
			results[i], _ = resp.EvaluateAttrBool("Ok")
		}(i)
	}
	wg.Wait()
	wins := 0
	for _, ok := range results {
		if ok {
			wins++
		}
	}
	if wins != 1 {
		t.Errorf("%d claims succeeded, want 1", wins)
	}
	if got := len(n.rec.of(auditACLChanged)); got != 1 {
		t.Errorf("%d acl.changed events, want 1", got)
	}
	if got := len(n.rec.of(auditACLRefused)); got != N-1 {
		t.Errorf("%d acl.refused events, want %d", got, N-1)
	}
	if r := n.svc.ACLs().Record("iri_jobs"); r == nil || len(r.Owner) != 1 {
		t.Errorf("record %+v", r)
	}
}

// TestACLAdoption: a table_acls a client created (rows, no token) is not adopted; the daemon still
// starts, serves config-only ACLs, refuses statements and reports it; a restart with the daemon's
// own table keeps its records.
func TestACLAdoption(t *testing.T) {
	dir := t.TempDir()
	// A foreign table_acls with a record that would make "unowned" private.
	pre, err := db.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	d, err := pre.CreateTable(server.TableACLsTable)
	if err != nil {
		t.Fatal(err)
	}
	rec := &server.ACLRecord{Table: "unowned", Grants: map[string]server.Grant{}}
	tx := d.Begin()
	tx.NewClassAd(server.ACLKey("unowned"), rec.Ad())
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := pre.Close(); err != nil {
		t.Fatal(err)
	}

	n := newACLNode(t, dir, true)
	if adopted, _ := n.svc.ACLs().Adoption(); adopted {
		t.Fatal("a foreign table_acls was adopted")
	}
	if !n.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("unowned").Select {
		t.Error("a foreign record applied")
	}
	if ok, code, _ := n.run(t, "GRANT SELECT ON unowned TO PUBLIC", aclDmn, server.LevelDaemon); ok || code != server.CodeNotAdopted {
		t.Errorf("statement on an unadopted table: ok=%v code=%s", ok, code)
	}
	ad := classad.New()
	aclAugment(n.svc.ACLs(), nil)(ad)
	if v, _ := ad.EvaluateAttrBool("ACLTableAdopted"); v {
		t.Error("ACLTableAdopted true")
	}

	// A meta row with a token this daemon does not hold is not adopted either.
	dirF := t.TempDir()
	pre, err = db.OpenCatalog(dirF)
	if err != nil {
		t.Fatal(err)
	}
	d, _ = pre.CreateTable(server.TableACLsTable)
	meta := classad.New()
	meta.InsertAttrString("AdoptionToken", "0123456789abcdef0123456789abcdef")
	tx = d.Begin()
	tx.NewClassAd(server.ACLMetaKey, meta)
	tx.NewClassAd(server.ACLKey("unowned"), rec.Ad())
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	_ = pre.Close()
	nf := newACLNode(t, dirF, true)
	if adopted, _ := nf.svc.ACLs().Adoption(); adopted {
		t.Error("a table_acls with a forged token was adopted")
	}

	// The daemon's own table survives a restart.
	dir2 := t.TempDir()
	n2 := newACLNode(t, dir2, true)
	n2.mustRun(t, "REVOKE SELECT ON unowned FROM PUBLIC", aclDmn, server.LevelDaemon)
	_ = n2.svc.Close()
	n3 := newACLNode(t, dir2, true)
	if adopted, problem := n3.svc.ACLs().Adoption(); !adopted {
		t.Fatalf("own table not adopted after restart: %s", problem)
	}
	if n3.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("unowned").Select {
		t.Error("the stored record did not survive a restart")
	}
}

// TestACLStoreFollowsTable: the registry follows sealed rows that arrive in table_acls without
// the controller (replication, raft), through its watch.
func TestACLStoreFollowsTable(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.store.run(ctx)
	d, _ := n.svc.Catalog().Table(server.TableACLsTable)
	rec := &server.ACLRecord{Table: "unowned", Grants: map[string]server.Grant{}, Revision: 1}
	ad, err := rec.SealedAd(n.store.key()) // as the leader wrote it
	if err != nil {
		t.Fatal(err)
	}
	tx := d.Begin()
	tx.NewClassAd(server.ACLKey("unowned"), ad)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for n.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("unowned").Select {
		if time.Now().After(deadline) {
			t.Fatal("the registry did not follow the row")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestACLShowRoundTrip: every statement `.acl` prints re-parses, and applying them to a fresh
// daemon with the same config recreates the record.
func TestACLShowRoundTrip(t *testing.T) {
	setup := func(n *aclNode) {
		for _, tb := range []string{"t1", "t2", "t3"} {
			if _, err := n.svc.Catalog().CreateTable(tb); err != nil {
				t.Fatal(err)
			}
		}
		if err := n.svc.Owners().ClaimIdentities("identity", map[string][]string{"t3": {aclOwner}}); err != nil {
			t.Fatal(err)
		}
	}
	src := newACLNode(t, t.TempDir(), true)
	setup(src)
	for _, s := range []string{
		"ALTER TABLE t1 OWNER TO 'iri@ap.example', 'ops@ap.example'",
		"REVOKE SELECT ON t1 FROM PUBLIC",
		"GRANT ALL ON t1 TO 'bob@ap.example'",
		"GRANT DECRYPT ON t1 TO 'bob@ap.example'",
		"REVOKE ALL ON t2 FROM PUBLIC",
		"GRANT SELECT ON t3 TO 'carol@ap.example'",
		"REVOKE INSERT ON t3 FROM 'iri@ap.example'",
	} {
		src.mustRun(t, s, aclDmn, server.LevelDaemon)
	}
	dst := newACLNode(t, t.TempDir(), true)
	setup(dst)
	applied := 0
	for _, tb := range []string{"t1", "t2", "t3"} {
		for _, line := range strings.Split(src.svc.ACLs().Show(tb), "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "--") {
				continue
			}
			dst.mustRun(t, line, aclDmn, server.LevelDaemon)
			applied++
		}
		a, b := src.svc.ACLs().Record(tb), dst.svc.ACLs().Record(tb)
		if a == nil || b == nil || !slices.Equal(a.Owner, b.Owner) || fmt.Sprint(privs(a)) != fmt.Sprint(privs(b)) {
			t.Errorf("%s: recreated %+v, want %+v", tb, b, a)
		}
	}
	if applied < 8 {
		t.Errorf("applied %d statements; the export printed too few", applied)
	}
}

func privs(r *server.ACLRecord) map[string]string {
	out := map[string]string{}
	for p, g := range r.Grants {
		out[p] = g.Privileges.String()
	}
	return out
}

// TestACLKnobSuffixes: every generated knob maps to exactly one table and field.
func TestACLKnobSuffixes(t *testing.T) {
	tables := []string{"foo", "foo_owner", "foo_acl_locked", "acl_locked", "owner", "x_acl", "iri_jobs"}
	var b strings.Builder
	for i, tb := range tables {
		if i%2 == 0 {
			fmt.Fprintf(&b, "HTCONDORDB_TABLE_%s_OWNER = o%d@ap.example\n", strings.ToUpper(tb), i)
		} else {
			fmt.Fprintf(&b, "HTCONDORDB_TABLE_%s_ACL_LOCKED = true\n", strings.ToUpper(tb))
		}
	}
	cfg, err := config.NewFromReaderWithOptions(strings.NewReader(b.String()), config.ConfigOptions{Subsystem: "HTCONDORDB"})
	if err != nil {
		t.Fatal(err)
	}
	owners := identityOwnerTables(cfg)
	locked := lockedTables(cfg)
	checked := 0
	for i, tb := range tables {
		_, isOwner := owners[tb]
		isLocked := slices.Contains(locked, tb)
		if (i%2 == 0) != isOwner || (i%2 == 1) != isLocked {
			t.Errorf("table %q: owner=%v locked=%v", tb, isOwner, isLocked)
		}
		checked++
	}
	if len(owners)+len(locked) != len(tables) || checked != len(tables) {
		t.Errorf("owners %v locked %v: knobs mapped to extra tables", owners, locked)
	}
	c := aclConfigFrom(cfg)
	if !c.Enforce || !slices.Equal(c.Claim, []string{"*"}) {
		t.Errorf("defaults: %+v", c)
	}
	off, _ := config.NewFromReaderWithOptions(strings.NewReader("HTCONDORDB_ACL_ENFORCE = false\nHTCONDORDB_ACL_CLAIM =\n"),
		config.ConfigOptions{Subsystem: "HTCONDORDB"})
	if c := aclConfigFrom(off); c.Enforce || len(c.Claim) != 0 {
		t.Errorf("enforce off, claims disabled: %+v", c)
	}
}

// TestACLEnforcementBreakGlass: turning enforcement off and on takes effect on reconfigure, is
// audited each way, shows in the status ad, and leaves DAEMON able to edit.
func TestACLEnforcementBreakGlass(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	n.mustRun(t, "REVOKE SELECT ON unowned FROM PUBLIC", aclDmn, server.LevelDaemon)
	rec := &recorder{}
	enf := &aclEnforcement{acls: n.svc.ACLs(), audit: rec, log: quietLog()}
	mk := func(s string) *config.Config {
		c, err := config.NewFromReaderWithOptions(strings.NewReader(s), config.ConfigOptions{Subsystem: "HTCONDORDB"})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if err := enf.apply(mk("")); err != nil {
		t.Fatal(err)
	}
	if len(rec.of(auditACLEnforcement)) != 0 {
		t.Error("start-up with enforcement on was audited as a change")
	}
	_ = enf.apply(mk("HTCONDORDB_ACL_ENFORCE = false\n"))
	if !n.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("unowned").Select {
		t.Error("safe mode did not take effect on reconfigure")
	}
	ad := classad.New()
	aclAugment(n.svc.ACLs(), nil)(ad)
	if v, _ := ad.EvaluateAttrString("ACLEnforcement"); v != "off" {
		t.Errorf("ACLEnforcement = %q", v)
	}
	if v, _ := ad.EvaluateAttrInt("HTCondorDBTableACL"); v != server.ACLProtocolVersion {
		t.Errorf("HTCondorDBTableACL = %d", v)
	}
	if ok, code, _ := n.run(t, "GRANT SELECT ON unowned TO PUBLIC", aclAdmin, server.LevelAdministrator); ok || code != server.CodeEnforcementOff {
		t.Errorf("ADMINISTRATOR in safe mode: ok=%v code=%s", ok, code)
	}
	resp := n.ctl.handle(stmt(t, "GRANT SELECT ON unowned TO 'bob@ap.example'"), peerOf("root@ap.example"), server.LevelRead, true)
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		t.Errorf("local root in safe mode: %v", resp)
	}
	_ = enf.apply(mk(""))
	if n.svc.ACLs().AccessFor(server.LevelWrite, peerOf("carol@ap.example"))("unowned").Select {
		t.Error("records not restored when enforcement came back")
	}
	if got := rec.of(auditACLEnforcement); len(got) != 2 || got[0].Details["Enforcement"] != "off" || got[1].Details["Enforcement"] != "on" {
		t.Errorf("enforcement events %+v", got)
	}
}

// TestACLExplainAndShowRequests: `.acl` and `.access explain` over the controller; explaining
// another identity needs ADMINISTRATOR.
func TestACLExplainAndShowRequests(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	resp := n.ctl.handle(aclAd(repl.ACLRequest{Action: "show", Table: "unowned"}), peerOf(aclBob), server.LevelRead, false)
	if text, _ := resp.EvaluateAttrString("Text"); !strings.Contains(text, "-- privileges: the default") {
		t.Errorf("show: %v", resp)
	}
	resp = n.ctl.handle(aclAd(repl.ACLRequest{Action: "explain", Identity: aclOwner, Table: "unowned"}), peerOf(aclBob), server.LevelWrite, false)
	if code, _ := resp.EvaluateAttrString("Code"); code != server.CodeNotOwner {
		t.Errorf("explain another identity at WRITE: %v", resp)
	}
	resp = n.ctl.handle(aclAd(repl.ACLRequest{Action: "explain", Identity: aclBob, Table: "unowned"}), peerOf(aclBob), server.LevelWrite, false)
	if text, _ := resp.EvaluateAttrString("Text"); !strings.Contains(text, "select    YES") {
		t.Errorf("explain self: %v", resp)
	}
}

// TestACLBatchPrivilegeGate: a DBControl batch is decided by INSERT/UPDATE/DELETE.
func TestACLBatchPrivilegeGate(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	d, _ := n.svc.Catalog().CreateTable("t")
	tx := d.Begin()
	tx.NewClassAd("old", classad.New())
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	n.mustRun(t, "REVOKE ALL ON t FROM PUBLIC", aclDmn, server.LevelDaemon)
	n.mustRun(t, "GRANT INSERT ON t TO 'bob@ap.example'", aclDmn, server.LevelDaemon)
	gate := batchPrivilegeGate(n.svc, server.LevelWrite, peerOf(aclBob))
	if err := gate(newBatch("t", "new", false)); err != nil {
		t.Errorf("insert a new key: %v", err)
	}
	if err := gate(newBatch("t", "old", false)); err == nil || !strings.Contains(err.Error(), "update") {
		t.Errorf("replace without UPDATE: %v", err)
	}
	if err := gate(newBatch("t", "old", true)); err == nil || !strings.Contains(err.Error(), "delete") {
		t.Errorf("destroy without DELETE: %v", err)
	}
	if err := gate(newBatch(server.TableACLsTable, "x", false)); err == nil {
		t.Error("a batch writes table_acls")
	}
}

// TestACLLeaderFollowerReplication: an ACL changed on the leader is enforced on the follower after
// replication, table_acls replicates first, and the follower trusts the replicated token so a
// promoted follower keeps it. The replication session is stable: it is not re-dialled while ACL
// statements run on the leader, rows written after it started arrive, and the follower creates
// no table for a virtual catalog name.
func TestACLLeaderFollowerReplication(t *testing.T) {
	leader := newACLNode(t, t.TempDir(), true)
	leader.mustRun(t, "REVOKE SELECT ON unowned FROM PUBLIC", aclDmn, server.LevelDaemon)
	if _, err := leader.svc.Catalog().CreateTable("unowned"); err != nil {
		t.Fatal(err)
	}
	follower := newACLNode(t, t.TempDir(), false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go follower.store.run(ctx)

	h := &haRuntime{aclStore: follower.store}
	var dials atomic.Int64
	dial := func(context.Context) (*dbrpc.Client, error) {
		dials.Add(1)
		leader.announceFrom(t, h) // as startFollower does before every session
		return leader.replicationClient(t, follower), nil
	}
	r, err := leaderfollower.NewReplicator(followerConfig(follower, h, dial))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	aclWaitUntil(t, 20*time.Second, "the follower enforces the replicated ACL", func() bool {
		return !follower.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("unowned").Select
	})
	if adopted, problem := follower.svc.ACLs().Adoption(); !adopted {
		t.Errorf("follower did not adopt the replicated table: %s", problem)
	}
	if k := follower.store.key(); k == nil || server.ACLKeyID(k) != server.ACLKeyID(leader.store.key()) {
		t.Error("the follower does not hold the leader's key, so a promoted follower would not adopt the table")
	}
	// A change on the leader reaches the follower, and a row written after the session started
	// arrives through the same session.
	leader.mustRun(t, "GRANT SELECT ON unowned TO 'bob@ap.example'", aclDmn, server.LevelDaemon)
	aclWaitUntil(t, 20*time.Second, "the follower enforces the second change", func() bool {
		return follower.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("unowned").Select
	})
	writeRow(t, leader.svc, "unowned", "late", "A = 1")
	aclWaitUntil(t, 20*time.Second, "a row written after the session started arrives", func() bool {
		d, ok := follower.svc.Catalog().Table("unowned")
		if !ok {
			return false
		}
		_, ok = d.LookupClassAd("late")
		return ok
	})
	leader.mustRun(t, "GRANT INSERT ON unowned TO 'bob@ap.example'", aclDmn, server.LevelDaemon)
	writeRow(t, leader.svc, "unowned", "later", "A = 2")
	aclWaitUntil(t, 20*time.Second, "a row written after another ACL statement arrives", func() bool {
		d, _ := follower.svc.Catalog().Table("unowned")
		_, ok := d.LookupClassAd("later")
		return ok
	})
	time.Sleep(2 * time.Second) // a window for a session that died to be re-dialled
	if n := dials.Load(); n != 1 {
		t.Errorf("the replication session was dialled %d times, want 1", n)
	}
	for _, name := range server.CatalogTables() {
		if _, ok := follower.svc.Catalog().Table(name); ok {
			t.Errorf("the follower created a table for the virtual name %q", name)
		}
	}
	// The follower refuses statements, naming nothing it cannot know but its role.
	follower.store.writes = func() (bool, string) { return false, "<192.0.2.1:9618>" }
	if ok, code, msg := follower.run(t, "GRANT SELECT ON unowned TO PUBLIC", aclDmn, server.LevelDaemon); ok || code != server.CodeNotLeader || !strings.Contains(msg, "192.0.2.1") {
		t.Errorf("statement on a follower: ok=%v code=%s msg=%s", ok, code, msg)
	}
}

// TestACLOlderFollowerReplicationStable: a follower built before table ACLs -- no First, no Skip,
// no hook -- replicates every table the leader lists. Its session stays up while ACL statements
// run on the leader, rows arrive, and it never sees a virtual catalog table.
func TestACLOlderFollowerReplicationStable(t *testing.T) {
	leader := newACLNode(t, t.TempDir(), true)
	writeRow(t, leader.svc, "unowned", "early", "A = 0")
	follower := newACLNode(t, t.TempDir(), false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var dials atomic.Int64
	r, err := leaderfollower.NewReplicator(leaderfollower.ReplicatorConfig{
		Catalog: follower.svc.Catalog(), Logger: quietLog(),
		Dial: func(context.Context) (*dbrpc.Client, error) {
			dials.Add(1)
			return leader.replicationClient(t, follower), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	arrived := func(key string) func() bool {
		return func() bool {
			d, ok := follower.svc.Catalog().Table("unowned")
			if !ok {
				return false
			}
			_, ok = d.LookupClassAd(key)
			return ok
		}
	}
	aclWaitUntil(t, 20*time.Second, "the first row arrives", arrived("early"))
	leader.mustRun(t, "GRANT SELECT ON unowned TO 'bob@ap.example'", aclDmn, server.LevelDaemon)
	writeRow(t, leader.svc, "unowned", "late", "A = 1")
	aclWaitUntil(t, 20*time.Second, "a row written after an ACL statement arrives", arrived("late"))
	time.Sleep(2 * time.Second)
	if n := dials.Load(); n != 1 {
		t.Errorf("the replication session was dialled %d times, want 1", n)
	}
	for _, name := range server.CatalogTables() {
		if _, ok := follower.svc.Catalog().Table(name); ok {
			t.Errorf("the follower created a table for the virtual name %q", name)
		}
	}
}

// announceFrom sends n the announcement a follower with runtime h sends before each session, and
// has h take the key from the reply.
func (n *aclNode) announceFrom(t *testing.T, h *haRuntime) {
	t.Helper()
	req := aclAd(repl.ACLRequest{Action: "announce"})
	req.InsertAttr("TableACL", server.ACLProtocolVersion)
	resp := n.ctl.handle(req, peerOf(aclDmn), server.LevelDaemon, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		t.Fatalf("announcement refused: %s", resp)
	}
	h.takeACLKey(resp)
}

// replicationClient opens a DAEMON connection to n, served as a follower's replication session
// is, for follower f.
func (n *aclNode) replicationClient(t *testing.T, f *aclNode) *dbrpc.Client {
	t.Helper()
	cp, sp := net.Pipe()
	opts := n.svc.ServeOptionsFor(server.LevelDaemon, peerOf(aclDmn))
	go func() { _ = n.svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	return dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(dbrpc.ServerSessionAttrs()))
}

// followerConfig is the replicator configuration startFollower builds, over dial.
func followerConfig(f *aclNode, h *haRuntime, dial func(context.Context) (*dbrpc.Client, error)) leaderfollower.ReplicatorConfig {
	return leaderfollower.ReplicatorConfig{
		Catalog: f.svc.Catalog(), Dial: dial, Logger: quietLog(),
		First: []string{server.TableACLsTable}, OnUpsert: h.observeReplicated,
		Replay: []string{server.TableACLsTable}, Skip: server.IsCatalogTable,
	}
}

// TestACLStrayCatalogTables: an empty table named like a catalog table -- what a follower that
// replicated a listing of them created -- is dropped at start-up; one holding rows is kept.
func TestACLStrayCatalogTables(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	if _, err := n.svc.Catalog().CreateTable(server.CatalogACL); err != nil {
		t.Fatal(err)
	}
	writeRow(t, n.svc, server.CatalogPolicies, "k", "A = 1")
	dropStrayCatalogTables(n.svc.Catalog(), quietLog())
	if _, ok := n.svc.Catalog().Table(server.CatalogACL); ok {
		t.Error("an empty table named like a catalog table was kept")
	}
	if _, ok := n.svc.Catalog().Table(server.CatalogPolicies); !ok {
		t.Error("a table holding rows was dropped")
	}
}

// writeRow writes one row into table on svc's catalog, creating the table if it is absent.
func writeRow(t *testing.T, svc *server.Service, table, key, text string) {
	t.Helper()
	d, err := svc.Catalog().CreateTable(table)
	if err != nil {
		t.Fatal(err)
	}
	ad, err := classad.ParseOld(text)
	if err != nil {
		t.Fatal(err)
	}
	tx := d.Begin()
	tx.NewClassAd(key, ad)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// TestACLMixedVersionMembers: a replication session that did not announce blocks statements that
// narrow reads, naming it; once read-narrowing rules exist, such a session is refused replication;
// an announced one is served.
func TestACLMixedVersionMembers(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	m := n.ctl.members
	n.svc.SetSessionHook(m.sessionHook)

	old := server.NewPeer("", aclDmn, "192.0.2.50:4000", true)
	opts, closeOld := n.svc.SessionOptions(server.LevelDaemon, old)
	opts.OnRead("WatchWire", []string{server.TableACLsTable}) // an old follower replicates table_acls like every table
	if ok, code, msg := n.run(t, "REVOKE SELECT ON unowned FROM PUBLIC", aclDmn, server.LevelDaemon); ok || code != server.CodeMemberNotReady || !strings.Contains(msg, "192.0.2.50") {
		t.Errorf("narrowing with an old member connected: ok=%v code=%s msg=%s", ok, code, msg)
	}
	if ok, _, msg := n.run(t, "GRANT INSERT ON unowned TO 'bob@ap.example'", aclDmn, server.LevelDaemon); !ok {
		t.Errorf("a write-side statement is gated: %s", msg)
	}
	closeOld() // the old member disconnects
	n.mustRun(t, "REVOKE SELECT ON unowned FROM PUBLIC", aclDmn, server.LevelDaemon)

	// Read-narrowing rules exist now: an unannounced replication session is refused.
	old2 := server.NewPeer("", aclDmn, "192.0.2.51:4000", true)
	opts2, close2 := n.svc.SessionOptions(server.LevelDaemon, old2)
	defer close2()
	opts2.OnRead("Snapshot", []string{server.TableACLsTable})
	if opts2.TableAccess(server.TableACLsTable).Select || opts2.TableAccess("unowned").Select {
		t.Error("an unannounced follower is served once read-narrowing rules exist")
	}
	// An announced one is served.
	newer := server.NewPeer("", aclDmn, "192.0.2.52:4000", true)
	n.ctl.handle(aclAd(repl.ACLRequest{Action: "announce"}), newer, server.LevelDaemon, false)
	if m.isAnnounced(newer) {
		t.Error("an announcement with no TableACL version was taken as support")
	}
	req := aclAd(repl.ACLRequest{Action: "announce"})
	req.InsertAttr("TableACL", server.ACLProtocolVersion)
	n.ctl.handle(req, newer, server.LevelDaemon, false)
	opts3, close3 := n.svc.SessionOptions(server.LevelDaemon, newer)
	defer close3()
	opts3.OnRead("WatchWire", []string{server.TableACLsTable})
	if !opts3.TableAccess(server.TableACLsTable).Select || !opts3.TableAccess("unowned").Select {
		t.Error("an announced follower is refused")
	}
	// Announcing needs DAEMON.
	resp := n.ctl.handle(req, peerOf(aclBob), server.LevelWrite, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
		t.Error("a WRITE session announced replication support")
	}
}

// sessionClient serves a dbrpc connection to n as a DBSession connection from peer at level is
// served -- session hooks included -- and closes the hooks when the connection ends.
func (n *aclNode) sessionClient(t *testing.T, level server.Level, peer server.Peer) *dbrpc.Client {
	t.Helper()
	cp, sp := net.Pipe()
	opts, closeHooks := n.svc.SessionOptions(level, peer)
	go func() {
		defer closeHooks()
		_ = n.svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), opts)
	}()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(dbrpc.ServerSessionAttrs()))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestACLReplicationMembersAreReplicas: only a DAEMON session that watches or snapshots
// table_acls counts as a replication member. Listing tables, reading other tables, or querying
// table_acls does not; Flight sessions never do; a member is forgotten when its connection
// closes.
func TestACLReplicationMembersAreReplicas(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	m := n.ctl.members
	n.svc.SetSessionHook(m.sessionHook)
	if _, err := n.svc.Catalog().CreateTable("unowned"); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	admin := n.sessionClient(t, server.LevelDaemon, server.NewPeer("", aclDmn, "192.0.2.77:5000", true))
	if _, err := admin.Tables(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.QueryTable(ctx, "unowned", "true", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.QueryTable(ctx, server.TableACLsTable, "true", 0); err != nil {
		t.Fatal(err)
	}
	if err := m.narrowGate(); err != nil {
		t.Errorf("a DAEMON client that listed and queried tables counts as a replica: %v", err)
	}
	f := flightOptionsFor(n.svc)(dbrpc.ServeOptions{ReadOnly: true, IncludePrivate: true, Privileged: true}, "192.0.2.78:1", aclDmn)
	if f.OnRead != nil {
		t.Error("a Flight session carries the replication hook")
	}

	wctx, cancel := context.WithCancel(ctx)
	replica := n.sessionClient(t, server.LevelDaemon, server.NewPeer("", aclDmn, "192.0.2.79:5000", true))
	ch, stop, err := replica.WatchTable(wctx, server.TableACLsTable, nil)
	if err != nil {
		t.Fatal(err)
	}
	aclWaitUntil(t, 10*time.Second, "the watching session counts as a replica", func() bool { return m.narrowGate() != nil })
	stop()
	cancel()
	for range ch {
	}
	_ = replica.Close()
	aclWaitUntil(t, 10*time.Second, "the replica is forgotten once it closes", func() bool { return m.narrowGate() == nil })
}

// TestACLReplicationMembersBounded: the leader tracks a bounded number of replication sessions and
// announcements; past the bound, sessions still block read-narrowing statements, and forgetting
// them on close brings the count back.
func TestACLReplicationMembersBounded(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	m := n.ctl.members
	m.limit = 2
	var closes []func()
	for i := 0; i < 5; i++ {
		p := server.NewPeer("", aclDmn, fmt.Sprintf("192.0.2.%d:1", 100+i), true)
		m.announce(p, server.ACLProtocolVersion)
		h := m.sessionHook(p, server.LevelDaemon)
		h.OnRead("WatchWire", []string{server.TableACLsTable})
		closes = append(closes, h.Close)
	}
	m.mu.Lock()
	nAnn, nAct, nUn := len(m.announced), len(m.active), m.untracked
	m.mu.Unlock()
	if nAnn > 2 || nAct > 2 || nUn != 3 {
		t.Fatalf("announced=%d active=%d untracked=%d, want at most 2, 2 and 3", nAnn, nAct, nUn)
	}
	if err := m.narrowGate(); err == nil {
		t.Error("untracked replication sessions do not block read-narrowing statements")
	}
	for _, c := range closes {
		c()
		c() // closing twice changes nothing
	}
	m.mu.Lock()
	nAct, nUn = len(m.active), m.untracked
	m.mu.Unlock()
	if nAct != 0 || nUn != 0 {
		t.Fatalf("after every session closed: active=%d untracked=%d", nAct, nUn)
	}
	if err := m.narrowGate(); err != nil {
		t.Errorf("narrowGate after every session closed: %v", err)
	}
}

// TestACLReplicationHooksConcurrent: one connection's hooks are used from many request goroutines
// at once (run under -race).
func TestACLReplicationHooksConcurrent(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	m := n.ctl.members
	n.svc.SetSessionHook(m.sessionHook)
	for i := 0; i < 50; i++ {
		opts, closeHooks := n.svc.SessionOptions(server.LevelDaemon, server.NewPeer("", aclDmn, "192.0.2.1:1", true))
		var wg sync.WaitGroup
		for _, fn := range []func(){
			func() { opts.OnRead("WatchWire", []string{server.TableACLsTable}) },
			func() { opts.TableAccess(server.TableACLsTable) },
			func() { opts.TableAccess("unowned") },
			func() { _ = m.narrowGate() },
		} {
			wg.Add(1)
			go func() { defer wg.Done(); fn() }()
		}
		wg.Wait()
		closeHooks()
	}
}

func aclWaitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func newBatch(table, key string, destroy bool) *consistent.Batch {
	if destroy {
		return consistent.NewBatch().DestroyClassAdIn(table, key)
	}
	return consistent.NewBatch().NewClassAdIn(table, key, "A = 1")
}

// TestACLClaimRaceConsistent: N concurrent claims of one name across a 3-node raft cluster, with
// leadership moved mid-race: exactly one owner on every node, and one acl.changed event.
func TestACLClaimRaceConsistent(t *testing.T) {
	var mu sync.Mutex
	reg := map[string]*consistent.Coordinator{}
	dial := func(_ context.Context, addr string, _ time.Duration) (*stream.Stream, error) {
		mu.Lock()
		target := reg[addr]
		mu.Unlock()
		if target == nil {
			return nil, fmt.Errorf("no peer %q", addr)
		}
		a, b := net.Pipe()
		go func() { _, _ = target.Layer().DeliverWait(stream.NewStream(b)) }()
		return stream.NewStream(a), nil
	}
	type node struct {
		*aclNode
		coord *consistent.Coordinator
		h     *haRuntime
	}
	var nodes []node
	for i, id := range []string{"n1", "n2", "n3"} {
		an := newACLNode(t, t.TempDir(), false)
		h := &haRuntime{aclStore: an.store}
		cc := consistent.CoordinatorConfig{
			NodeID: id, Advertise: id, Catalog: an.svc.Catalog(), Dial: dial, DataDir: t.TempDir(),
			Bootstrap: i == 0, Timeout: 10 * time.Second, Logger: quietLog(),
		}
		h.coordinatorHooks(an.svc, &cc)
		c, err := consistent.NewCoordinator(cc)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		mu.Lock()
		reg[id] = c
		mu.Unlock()
		an.store.coord = func() *consistent.Coordinator { return c }
		an.store.writes = func() (bool, string) {
			if c.IsLeader() {
				return true, ""
			}
			addr, _ := c.LeaderAddr()
			return false, addr
		}
		h.coord = c
		an.ctl.narrowGate = consistentNarrowGate(c, h.aclKeyID)
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go an.store.run(ctx)
		nodes = append(nodes, node{an, c, h})
	}
	if _, err := nodes[0].coord.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"n2", "n3"} {
		if err := nodes[0].coord.RegisterPeer(id, id); err != nil {
			t.Fatal(err)
		}
	}
	// Each member announces to the leader and takes its key, as announceLoop does.
	for _, nd := range nodes[1:] {
		resp := nodes[0].coord.HandleControl(consistent.BuildAnnounceRequest(nd.coord.NodeID(),
			consistent.TableACLVersion, nd.h.aclKeyID()))
		nd.h.takeACLKey(resp)
		if nd.store.key() == nil {
			t.Fatalf("%s did not get the leader's key", nd.coord.NodeID())
		}
	}

	// Every claimer retries against whichever node leads until it gets an answer that is not
	// NotLeader.
	const N = 12
	var wg sync.WaitGroup
	wins := make([]bool, N)
	start := make(chan struct{})
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			req := stmt(t, "ALTER TABLE iri_jobs OWNER TO SESSION_USER")
			deadline := time.Now().Add(60 * time.Second)
			for time.Now().Before(deadline) {
				for _, nd := range nodes {
					resp := nd.ctl.handle(req, peerOf(fmt.Sprintf("svc%d@ap.example", i)), server.LevelWrite, false)
					code, _ := resp.EvaluateAttrString("Code")
					if code == server.CodeNotLeader {
						continue
					}
					wins[i], _ = resp.EvaluateAttrBool("Ok")
					if !wins[i] {
						msg, _ := resp.EvaluateAttrString("Error")
						t.Logf("claimer %d: %s [%s]", i, msg, code)
					}
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Errorf("claimer %d never reached a leader", i)
		}(i)
	}
	close(start)
	// Move leadership while the claims are in flight.
	if err := nodes[0].coord.TransferLeadership(); err != nil {
		t.Fatalf("leadership transfer: %v", err)
	}
	wg.Wait()
	aclWaitUntil(t, 20*time.Second, "leadership moved off n1", func() bool {
		addr, _ := nodes[1].coord.LeaderAddr()
		return addr != "" && addr != "n1"
	})

	n := 0
	for _, w := range wins {
		if w {
			n++
		}
	}
	if n != 1 {
		t.Errorf("%d claims succeeded, want 1", n)
	}
	events := 0
	for _, nd := range nodes {
		events += len(nd.rec.of(auditACLChanged))
	}
	if events != 1 {
		t.Errorf("%d acl.changed events across the cluster, want 1", events)
	}
	var owner []string
	aclWaitUntil(t, 20*time.Second, "every node holds the one owner", func() bool {
		owner = nil
		for _, nd := range nodes {
			r := nd.svc.ACLs().Record("iri_jobs")
			if r == nil || len(r.Owner) != 1 {
				return false
			}
			if owner != nil && !slices.Equal(owner, r.Owner) {
				return false
			}
			owner = r.Owner
		}
		return true
	})
	for _, nd := range nodes {
		if adopted, problem := nd.svc.ACLs().Adoption(); !adopted {
			t.Errorf("a node did not adopt the raft-written table: %s", problem)
		}
	}
}

// TestACLFlightOptions: Flight sessions are served through the daemon's ServeOptionsFor, so the
// table privileges apply there too, and stay read-only.
func TestACLFlightOptions(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	n.mustRun(t, "REVOKE SELECT ON unowned FROM PUBLIC", aclDmn, server.LevelDaemon)
	f := flightOptionsFor(n.svc)
	opts := f(dbrpc.ServeOptions{ReadOnly: true}, "192.0.2.9:1", aclBob)
	if opts.TableAccess == nil || opts.TableAccess("unowned").Select {
		t.Error("Flight reader not subject to table privileges")
	}
	if opts.IncludePrivate {
		t.Error("a READ Flight session includes private attributes")
	}
	dopts := f(dbrpc.ServeOptions{ReadOnly: true, IncludePrivate: true, Privileged: true}, "192.0.2.9:1", aclDmn)
	if !dopts.TableAccess("unowned").Select || !dopts.IncludePrivate {
		t.Error("a DAEMON Flight session lost DAEMON's reads")
	}
}
