package main

import (
	"strings"
	"testing"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// TestRLSOverDBTableACL: row-level security and impersonation statements as htcondordb-cli sends
// them: decided, stored in table_acls, reloaded from it, audited, and refused before finalization.
func TestRLSOverDBTableACL(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	if _, err := n.svc.Catalog().CreateTable("iri_metrics"); err != nil {
		t.Fatal(err)
	}
	n.mustRun(t, "ALTER TABLE iri_metrics OWNER TO SESSION_USER", aclOwner, server.LevelWrite)
	n.mustRun(t, "ALTER TABLE iri_metrics ENABLE ROW LEVEL SECURITY", aclOwner, server.LevelWrite)
	n.mustRun(t, `CREATE POLICY instance_totals ON iri_metrics FOR SELECT USING (Kind != "userhour")`, aclOwner, server.LevelWrite)
	n.mustRun(t, `CREATE POLICY own_rows ON iri_metrics FOR SELECT USING (same_user(User, current_user()))`, aclOwner, server.LevelWrite)
	if ok, code, _ := n.run(t, `CREATE POLICY clock ON iri_metrics USING (time() > 0)`, aclOwner, server.LevelWrite); ok || code != server.CodeBadPolicy {
		t.Errorf("a clock policy: ok=%v code=%s", ok, code)
	}
	if ok, code, _ := n.run(t, `ALTER TABLE iri_metrics FORCE ROW LEVEL SECURITY`, aclBob, server.LevelWrite); ok || code != server.CodeNotOwner {
		t.Errorf("bob forces RLS: ok=%v code=%s", ok, code)
	}

	// The record lands in table_acls and the registry reloads it from there.
	n.store.reload()
	r := n.svc.ACLs().Record("iri_metrics")
	if r == nil || !r.RLSEnabled || len(r.Policies) != 2 {
		t.Fatalf("stored record: %+v", r)
	}
	acc := n.svc.ACLs().AccessFor(server.LevelWrite, peerOf(aclBob))("iri_metrics")
	if acc.Rows == nil || len(acc.Rows.Policies) != 2 || !strings.Contains(acc.Rows.Policies[1].Using, aclBob) {
		t.Fatalf("bob's bound policies: %+v", acc.Rows)
	}

	// IMPERSONATE: operators only; stored as its own row, reloaded.
	if ok, code, _ := n.run(t, `GRANT IMPERSONATE ON USERS 'bob@ap.example' TO 'portal@ap.example'`, aclOwner, server.LevelWrite); ok || code != server.CodeNotOwner {
		t.Errorf("an owner grants IMPERSONATE: ok=%v code=%s", ok, code)
	}
	n.mustRun(t, `GRANT IMPERSONATE ON USERS 'bob@ap.example' TO 'portal@ap.example'`, aclAdmin, server.LevelAdministrator)
	n.store.reload()
	if err := n.svc.ACLs().MayImpersonate(server.Identity{User: "portal@ap.example", Authenticated: true}, aclBob); err != nil {
		t.Fatalf("after GRANT IMPERSONATE: %v", err)
	}
	if got := len(n.rec.of(auditImpersonationChanged)); got != 1 {
		t.Errorf("%d impersonation audit records", got)
	}
	n.mustRun(t, `REVOKE IMPERSONATE ON USERS 'bob@ap.example' FROM 'portal@ap.example'`, aclAdmin, server.LevelAdministrator)
	n.store.reload()
	if err := n.svc.ACLs().MayImpersonate(server.Identity{User: "portal@ap.example", Authenticated: true}, aclBob); err == nil {
		t.Fatal("after REVOKE IMPERSONATE the service still acts")
	}
	if mode, _ := n.svc.ACLs().Finalization(); mode != server.StoredFinalized {
		t.Fatalf("an impersonation row left the node %s", mode)
	}

	// `.acl` recreates the policies.
	show := n.svc.ACLs().Show("iri_metrics")
	if !strings.Contains(show, "CREATE POLICY own_rows ON iri_metrics AS PERMISSIVE FOR SELECT TO PUBLIC USING (same_user(User, current_user()))") {
		t.Errorf(".acl:\n%s", show)
	}

	// Before finalization every one of them is refused.
	u := newACLNode(t, t.TempDir(), false)
	if _, err := u.svc.Catalog().CreateTable("t"); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"ALTER TABLE t ENABLE ROW LEVEL SECURITY", `CREATE POLICY p ON t USING (true)`,
		`GRANT IMPERSONATE ON USERS 'bob@x' TO 'portal@x'`} {
		if ok, code, _ := u.run(t, sql, aclDmn, server.LevelDaemon); ok || code != server.CodeNotFinalized {
			t.Errorf("%s before finalization: ok=%v code=%s", sql, ok, code)
		}
	}
}

// TestRLSRaft: on a consistent member, policies and IMPERSONATE grants land through the ACL
// statement path, and an impersonation row a client writes into table_acls outside it does not.
func TestRLSRaft(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	h.raftACLRound(coord, noVoters)
	wantMode(t, "finalized", n, server.StoredFinalized)
	writeRow(t, n.svc, "jobs", "k", `User = "bob@ap.example"`)
	n.mustRun(t, "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY", aclDmn, server.LevelDaemon)
	n.mustRun(t, `CREATE POLICY own ON jobs USING (same_user(User, current_user()))`, aclDmn, server.LevelDaemon)
	n.mustRun(t, `GRANT IMPERSONATE ON USERS 'bob@ap.example' TO 'portal@ap.example'`, aclDmn, server.LevelDaemon)
	n.store.reload()
	if r := n.svc.ACLs().Record("jobs"); r == nil || !r.RLSEnabled || len(r.Policies) != 1 {
		t.Fatalf("the policy did not land through raft: %+v", r)
	}
	portal := server.Identity{User: "portal@ap.example", Authenticated: true}
	if err := n.svc.ACLs().MayImpersonate(portal, aclBob); err != nil {
		t.Fatalf("the grant did not land through raft: %v", err)
	}
	// A client-proposed impersonation row is skipped.
	rogue := &server.ImpersonationRecord{Grantee: "rogue@ap.example", Users: []string{"bob@ap.example"}}
	b := consistent.NewBatch().NewClassAdIn(server.TableACLsTable, server.ImpersonationKey(rogue.Grantee), rogue.Ad().MarshalOld())
	if err := coord.Apply(b); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	if err := n.svc.ACLs().MayImpersonate(server.Identity{User: rogue.Grantee, Authenticated: true}, aclBob); err == nil {
		t.Error("an impersonation row written outside the ACL statement path took effect")
	}
}

// TestRLSOlderReplica: a follower whose hello states table-ACL version 1 is served, is refused the
// copy of a table with row-level security on, and blocks row-level security statements while it
// is connected; a current one blocks nothing.
func TestRLSOlderReplica(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	writeRow(t, n.svc, "jobs", "k", `User = "bob@ap.example"`)
	n.ctl.rlsGate = n.ctl.members.rlsGate
	cur := n.ctl.members.sessionHook(server.SessionInfo{Peer: peerOf(aclDmn), Level: server.LevelDaemon, Replica: true,
		ReplicaACLVersion: server.ACLProtocolVersion})
	n.mustRun(t, "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY", aclDmn, server.LevelDaemon)
	cur.Close()

	old := n.ctl.members.sessionHook(server.SessionInfo{Peer: peerOf("condor@old.example"), Level: server.LevelDaemon,
		Replica: true, ReplicaACLVersion: 1})
	if ok, code, msg := n.run(t, `CREATE POLICY p ON jobs USING (true)`, aclDmn, server.LevelDaemon); ok || code != server.CodeMemberNotReady {
		t.Errorf("a row-level security statement with a version-1 follower connected: ok=%v code=%s %s", ok, code, msg)
	}
	inner := n.svc.ACLs().AccessFor(server.LevelDaemon, peerOf("condor@old.example"))
	if acc := old.Access(inner)("jobs"); acc.Select {
		t.Error("a version-1 follower may copy a table with row-level security on")
	}
	writeRow(t, n.svc, "plain", "k", `A = 1`)
	if acc := old.Access(inner)("plain"); !acc.Select {
		t.Error("a version-1 follower is refused a table without row-level security")
	}
	old.Close()
	n.mustRun(t, `CREATE POLICY p ON jobs USING (true)`, aclDmn, server.LevelDaemon)
}
