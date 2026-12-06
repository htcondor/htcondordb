package leaderfollower

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/schedule"
)

func pkIs(cat *db.Catalog, table string, want []string) bool {
	d, ok := cat.Table(table)
	return ok && slices.Equal(d.PrimaryKey(), want)
}

// A table's PRIMARY KEY replicates with its rows: declared before the follower connects, changed
// while it follows, and dropped. Without it a promoted follower could not run INSERT ... SELECT
// (or a schedule) into any table, since the server derives each row's key from the declaration.
func TestReplicatorReplicatesPrimaryKeys(t *testing.T) {
	lcat := newCat(t)
	daily, _ := lcat.CreateTable("daily")
	if err := daily.SetPrimaryKey([]string{"Day", "Owner"}); err != nil {
		t.Fatal(err)
	}
	commit(t, daily, "k1", "Day = 1\nOwner = \"alice\"")
	plain, _ := lcat.CreateTable("plain")
	commit(t, plain, "p1", "X = 1")

	fcat := follow(t, lcat, ReplicatorConfig{}).cat

	waitFor(t, 3*time.Second, func() bool { return has(fcat, "daily", "k1") && has(fcat, "plain", "p1") }, "rows to replicate")
	waitFor(t, 3*time.Second, func() bool { return pkIs(fcat, "daily", []string{"Day", "Owner"}) },
		"the declared PRIMARY KEY to replicate")
	if !pkIs(fcat, "plain", nil) {
		t.Error("a table with no PRIMARY KEY gained one on the follower")
	}

	if err := daily.SetPrimaryKey([]string{"Owner"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool { return pkIs(fcat, "daily", []string{"Owner"}) }, "a changed PRIMARY KEY")
	if err := daily.SetPrimaryKey(nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool { return pkIs(fcat, "daily", nil) }, "a dropped PRIMARY KEY")
}

// Failover for schedules, through the real replicator: a follower that replicated a leader's
// schedule, once promoted, adopts the schedules table and its run writes the target -- which
// needs the target's PRIMARY KEY to have replicated.
//
// The promotion happens the moment the schedule's row is on the follower, which is the window
// the replication order closes: schedule_meta, the record that the scheduler created the table,
// is caught up before the schedules table starts replicating, so a schedules row never reaches
// the follower without it. The follower trusts that record because the replicator's upsert hook
// saw it arrive from the leader; the promoted scheduler reads the same trust store.
func TestPromotedFollowerRunsReplicatedSchedule(t *testing.T) {
	lcat := newCat(t)
	jobs, _ := lcat.CreateTable("jobs")
	commit(t, jobs, "1.0", "Owner = \"alice\"")
	commit(t, jobs, "2.0", "Owner = \"bob\"")
	daily, _ := lcat.CreateTable("daily")
	if err := daily.SetPrimaryKey([]string{"Owner"}); err != nil {
		t.Fatal(err)
	}
	noop := func(context.Context, schedule.Definition, *repl.Statement) (int, error) { return 0, nil }
	leader := schedule.New(schedule.Config{Catalog: lcat, Run: noop})
	defer leader.Close()
	if _, err := leader.Create(schedule.Request{Name: "rollup", EveryText: "1h",
		Statement: "INSERT INTO daily SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner"}, "admin@x"); err != nil {
		t.Fatal(err)
	}

	stateDir := t.TempDir() // the follower's database directory
	trust := schedule.NewTrustStore(stateDir)
	f := follow(t, lcat, ReplicatorConfig{Order: schedule.ReplicationOrder(), OnUpsert: trust.ObserveReplicated})
	waitFor(t, 5*time.Second, func() bool {
		return has(f.cat, repl.ScheduleTable, "rollup") && has(f.cat, "jobs", "2.0") && pkIs(f.cat, "daily", []string{"Owner"})
	}, "the schedule, its source and its target's key on the follower")
	f.stop() // the leader is gone; this node is promoted

	// Without the record of its arrival the same table is someone else's.
	untrusting := schedule.New(schedule.Config{Catalog: f.cat})
	defer untrusting.Close()
	if untrusting.Adoptable() == "" {
		t.Fatal("a schedules table adopted with no trusted record of the scheduler creating it")
	}
	promoted := schedule.New(schedule.Config{Catalog: f.cat, Trust: schedule.NewTrustStore(stateDir),
		Run: schedule.LoopbackRunner(f.server(), dbrpc.ServeOptions{})})
	defer promoted.Close()
	if reason := promoted.Adoptable(); reason != "" {
		t.Fatalf("the promoted follower does not adopt the replicated table: %s", reason)
	}
	promoted.Tick(time.Now())
	promoted.Wait()
	s := promoted.Snapshots()
	if len(s) != 1 || s[0].LastError != "" || s[0].LastRows != 2 {
		t.Fatalf("the promoted follower's run: %+v", s)
	}
}
