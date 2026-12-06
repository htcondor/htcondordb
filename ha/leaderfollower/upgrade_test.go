package leaderfollower

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/schedule"
)

// Rolling upgrade, leader first: the token-bearing schedule_meta record reaches a follower still
// running a build without the upsert hook. Upgraded, the follower resumes from its cursors, and
// schedule_meta is read again from the start, so the hook sees the record and a promotion adopts
// the schedules.
func TestFollowerUpgradedAfterTheRecordArrivedTrustsIt(t *testing.T) {
	lcat := newCat(t)
	jobs, _ := lcat.CreateTable("jobs")
	commit(t, jobs, "1.0", "Owner = \"alice\"")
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
	ls := dbrpc.NewServerCatalog(lcat)
	defer ls.Close()
	cdir, stateDir := t.TempDir(), t.TempDir()
	fcat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fcat.Close() }()

	run := func(hook func(string, string, *classad.ClassAd) error, replay []string, until func() bool, what string) {
		t.Helper()
		r, err := NewReplicator(ReplicatorConfig{Catalog: fcat, Dial: pipeDialer(ls), CursorDir: cdir,
			FlushInterval: 10 * time.Millisecond, ReconnectMin: 20 * time.Millisecond,
			DiscoverInterval: 50 * time.Millisecond, Order: schedule.ReplicationOrder(),
			OnUpsert: hook, Replay: replay})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); _ = r.Run(ctx) }()
		defer func() { cancel(); <-done }()
		waitFor(t, 5*time.Second, until, what)
	}
	cursorSaved := func(table string) func() bool {
		return func() bool {
			_, err := os.Stat(filepath.Join(cdir, table+".cursor"))
			return err == nil
		}
	}

	// The build before the hook: the rows and their cursors arrive.
	run(nil, nil, func() bool {
		return has(fcat, repl.ScheduleTable, "rollup") && cursorSaved(schedule.MetaTable)() && cursorSaved(repl.ScheduleTable)()
	}, "the schedule and its record to replicate, with cursors saved")

	// The upgraded build, over the same catalog and cursors.
	trust := schedule.NewTrustStore(stateDir)
	run(trust.ObserveReplicated, schedule.ReplicationReplay(), func() bool { return trust.Token() != "" },
		"the upgraded follower to trust the replicated record")

	promoted := schedule.New(schedule.Config{Catalog: fcat, Trust: schedule.NewTrustStore(stateDir), Run: noop})
	defer promoted.Close()
	if reason := promoted.Adoptable(); reason != "" {
		t.Fatalf("the promoted follower does not adopt the replicated schedules: %s", reason)
	}
}

// A Replay table is replaced row by row, not cleared: the reconnect is not counted as a resync,
// rows the leader still has stay in place throughout, and a row the leader deleted while the
// follower was away is removed once the replay has caught up.
func TestReplayReplacesInPlace(t *testing.T) {
	lcat := newCat(t)
	meta, _ := lcat.CreateTable("meta")
	commit(t, meta, "keep", "X = 1")
	commit(t, meta, "gone", "X = 2")
	ls := dbrpc.NewServerCatalog(lcat)
	defer ls.Close()
	cdir := t.TempDir()
	fcat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fcat.Close() }()

	var removedKeep bool
	session := func(watch bool, until func() bool, what string) uint64 {
		t.Helper()
		r, err := NewReplicator(ReplicatorConfig{Catalog: fcat, Dial: pipeDialer(ls), CursorDir: cdir,
			FlushInterval: 10 * time.Millisecond, ReconnectMin: 20 * time.Millisecond,
			DiscoverInterval: 50 * time.Millisecond, Replay: []string{"meta"}})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); _ = r.Run(ctx) }()
		// Watch the follower's copy for the moment "keep" is absent, as a clear would make it.
		stopWatch := make(chan struct{})
		watched := make(chan struct{})
		go func() {
			defer close(watched)
			for {
				select {
				case <-stopWatch:
					return
				default:
				}
				if watch && !has(fcat, "meta", "keep") {
					removedKeep = true
				}
			}
		}()
		waitFor(t, 5*time.Second, until, what)
		close(stopWatch)
		<-watched
		cancel()
		<-done
		return r.ResetCount()
	}
	session(false, func() bool { return has(fcat, "meta", "keep") && has(fcat, "meta", "gone") }, "the first replication")
	del(t, meta, "gone")
	resets := session(true, func() bool { return has(fcat, "meta", "keep") && !has(fcat, "meta", "gone") },
		"the deleted row to be removed by the replay")
	if resets != 0 {
		t.Errorf("the replay counted %d resyncs", resets)
	}
	if removedKeep {
		t.Error("a row the leader kept was absent from the follower during the replay")
	}
}
