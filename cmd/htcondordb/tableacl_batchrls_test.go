package main

import (
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// TestRLSBatchGate: a DBControl batch is held to the table's row-level security as the same writes
// over dbrpc are, and judging one writes nothing.
func TestRLSBatchGate(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	writeRow(t, n.svc, "jobs", "bobs", `User = "bob@ap.example"`)
	writeRow(t, n.svc, "jobs", "alices", `User = "alice@ap.example"`)
	writeRow(t, n.svc, "open", "alices", `User = "alice@ap.example"`)
	n.mustRun(t, "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY", aclDmn, server.LevelDaemon)
	n.mustRun(t, `CREATE POLICY own ON jobs USING (same_user(User, current_user()))`, aclDmn, server.LevelDaemon)

	b := consistent.NewBatch
	const bobAd, aliceAd = `User = "bob@ap.example"`, `User = "alice@ap.example"`
	cases := []struct {
		name  string
		batch *consistent.Batch
		admit bool
	}{
		{"insert own", b().NewClassAdIn("jobs", "new", bobAd), true},
		{"change own", b().SetAttributeIn("jobs", "bobs", "Prio", "1"), true},
		{"destroy own", b().DestroyClassAdIn("jobs", "bobs"), true},
		{"another table", b().DestroyClassAdIn("open", "alices"), true},
		{"insert as another", b().NewClassAdIn("jobs", "new", aliceAd), false},
		{"replace another's", b().NewClassAdIn("jobs", "alices", bobAd), false},
		{"change another's", b().SetAttributeIn("jobs", "alices", "Prio", "1"), false},
		{"delete another's attribute", b().DeleteAttributeIn("jobs", "alices", "User"), false},
		{"destroy another's", b().DestroyClassAdIn("jobs", "alices"), false},
		{"give own away", b().SetAttributeIn("jobs", "bobs", "User", `"alice@ap.example"`), false},
		{"one bad write among good", b().NewClassAdIn("jobs", "new", bobAd).DestroyClassAdIn("jobs", "alices"), false},
		{"destroy and rewrite another's", b().DestroyClassAdIn("jobs", "alices").NewClassAdIn("jobs", "alices", bobAd), false},
	}
	for _, level := range []server.Level{server.LevelWrite, server.LevelAdministrator} {
		gate := batchPrivilegeGate(n.svc, level, peerOf(aclBob))
		for _, c := range cases {
			if err := gate(c.batch); (err == nil) != c.admit {
				t.Errorf("level %v, %s: err = %v, want admitted = %v", level, c.name, err, c.admit)
			}
		}
	}
	// DAEMON is not subject to row-level security.
	if err := batchPrivilegeGate(n.svc, server.LevelDaemon, peerOf(aclDmn))(b().DestroyClassAdIn("jobs", "alices")); err != nil {
		t.Errorf("DAEMON: %v", err)
	}
	// A system key is refused whatever the level, on a table without policies too.
	for _, level := range []server.Level{server.LevelWrite, server.LevelDaemon} {
		for name, batch := range map[string]*consistent.Batch{
			"insert":  b().NewClassAdIn("open", db.SystemKey("x"), bobAd),
			"destroy": b().DestroyClassAdIn("open", db.SystemKey("x")),
			"change":  b().SetAttributeIn("open", db.SystemKey("x"), "A", "1"),
		} {
			if err := batchPrivilegeGate(n.svc, level, peerOf(aclDmn))(batch); err == nil || !strings.Contains(err.Error(), "system key") {
				t.Errorf("level %v, %s of a system key: err = %v", level, name, err)
			}
		}
	}
	// Nothing an admitted batch did reached the store.
	d, _ := n.svc.Catalog().Table("jobs")
	if _, ok := d.LookupClassAd("new"); ok {
		t.Error("judging an insert stored it")
	}
	ad, ok := d.LookupClassAd("bobs")
	if !ok {
		t.Fatal("judging a destroy removed the row")
	}
	if _, ok := ad.Lookup("Prio"); ok {
		t.Error("judging a change stored it")
	}
}

// TestRLSBatchGateMissingTable: the first batch to a table creates it, so one whose policies were
// written first is judged as an empty table, and judging it does not create it.
func TestRLSBatchGateMissingTable(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	writeRow(t, n.svc, "fresh", "x", `User = "bob@ap.example"`)
	n.mustRun(t, "ALTER TABLE fresh ENABLE ROW LEVEL SECURITY", aclDmn, server.LevelDaemon)
	n.mustRun(t, `CREATE POLICY own ON fresh USING (same_user(User, current_user()))`, aclDmn, server.LevelDaemon)
	if err := n.svc.Catalog().DropTable("fresh"); err != nil {
		t.Fatal(err)
	}
	gate := batchPrivilegeGate(n.svc, server.LevelWrite, peerOf(aclBob))
	if err := gate(consistent.NewBatch().NewClassAdIn("fresh", "1", `User = "bob@ap.example"`)); err != nil {
		t.Errorf("inserting one's own row: %v", err)
	}
	if err := gate(consistent.NewBatch().NewClassAdIn("fresh", "1", `User = "alice@ap.example"`)); err == nil {
		t.Error("inserting another's row was admitted")
	}
	if _, ok := n.svc.Catalog().Table("fresh"); ok {
		t.Error("judging a batch created the table")
	}
}

// TestRLSControlApply: the same through the control protocol, against a raft member.
func TestRLSControlApply(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	h.raftACLRound(coord, noVoters)
	wantMode(t, "finalized", n, server.StoredFinalized)
	writeRow(t, n.svc, "jobs", "alices", `User = "alice@ap.example"`)
	n.mustRun(t, "ALTER TABLE jobs ENABLE ROW LEVEL SECURITY", aclDmn, server.LevelDaemon)
	n.mustRun(t, `CREATE POLICY own ON jobs USING (same_user(User, current_user()))`, aclDmn, server.LevelDaemon)
	n.store.reload()
	apply := func(b *consistent.Batch) (bool, string) {
		req, err := consistent.BuildApplyRequest(b)
		if err != nil {
			t.Fatal(err)
		}
		resp := coord.HandleControlGated(req, consistent.ControlCaller{Addr: "192.0.2.9:9618"}, nil,
			batchPrivilegeGate(n.svc, server.LevelWrite, peerOf(aclBob)))
		ok, _ := resp.EvaluateAttrBool(consistent.AttrResult)
		msg, _ := resp.EvaluateAttrString(consistent.AttrErrorString)
		return ok, msg
	}
	if ok, msg := apply(consistent.NewBatch().DestroyClassAdIn("jobs", "alices")); ok || !strings.Contains(msg, "batch not applied") {
		t.Errorf("destroying another's row: ok=%v %q", ok, msg)
	}
	if ok, msg := apply(consistent.NewBatch().NewClassAdIn("jobs", "bobs", `User = "bob@ap.example"`)); !ok {
		t.Errorf("inserting one's own row: %s", msg)
	}
	d, _ := n.svc.Catalog().Table("jobs")
	for _, key := range []string{"alices", "bobs"} {
		if _, ok := d.LookupClassAd(key); !ok {
			t.Errorf("row %q is missing", key)
		}
	}
}
