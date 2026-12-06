package schedule

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/repl"
)

// The interval logic is driven by Tick with explicit instants, and run completion is awaited
// with Wait, so nothing here sleeps.

var t0 = time.Unix(1_800_000_000, 0)

const rollup = `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Jobs, SUM(RemoteWallClockTime) AS WallSec
	FROM jobs GROUP BY Day, Owner`

// fixture is a catalog with a source table and a keyed summary table, and a scheduler over it
// whose runs go through a real dbrpc server.
type fixture struct {
	t   *testing.T
	dir string
	// stateDir is the daemon-local directory the trust store keeps its token in; it outlives
	// a restart, as the database directory does.
	stateDir string
	cat      *db.Catalog
	sched    *Scheduler
	clock    atomic.Int64 // unix seconds Now reports
	runs     atomic.Int64
	// gate, when set, is waited on by every run before it executes.
	gate   chan struct{}
	active atomic.Bool
	fail   error
	// servers are the dbrpc servers a run reaches the catalog through. close shuts them down
	// before the catalog: Server.Close waits for in-flight requests, and a server-side INSERT
	// ... SELECT that outlived its run (Close and DROP do not wait for one over a mutable
	// table) would otherwise commit into a store already closed.
	servers []*dbrpc.Server
}

// server is a dbrpc server over the fixture's catalog that close shuts down before the catalog.
func (f *fixture) server() *dbrpc.Server {
	srv := dbrpc.NewServerCatalog(f.cat)
	f.servers = append(f.servers, srv)
	return srv
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{t: t, dir: t.TempDir(), stateDir: t.TempDir()}
	f.active.Store(true)
	f.open()
	jobs, err := f.cat.CreateTable("jobs")
	if err != nil {
		t.Fatal(err)
	}
	put(t, jobs, "1.0", "alice", 1, 100)
	put(t, jobs, "2.0", "alice", 1, 50)
	put(t, jobs, "3.0", "alice", 2, 10)
	put(t, jobs, "4.0", "bob", 1, 7)
	daily, err := f.cat.CreateTable("daily")
	if err != nil {
		t.Fatal(err)
	}
	if err := daily.SetPrimaryKey([]string{"Day", "Owner"}); err != nil {
		t.Fatal(err)
	}
	return f
}

// open (re)opens the catalog and builds a scheduler over it, as a daemon start does.
func (f *fixture) open() {
	f.t.Helper()
	cat, err := db.OpenCatalog(f.dir)
	if err != nil {
		f.t.Fatal(err)
	}
	f.cat = cat
	f.clock.Store(t0.Unix())
	loop := LoopbackRunner(f.server(), dbrpc.ServeOptions{}) // WRITE level, as the daemon runs
	f.sched = New(Config{
		Catalog: cat,
		Owned:   func(table string) bool { return strings.EqualFold(table, "mirror") },
		Run: func(ctx context.Context, def Definition, st *repl.Statement) (int, error) {
			f.runs.Add(1)
			if f.gate != nil {
				<-f.gate
			}
			if f.fail != nil {
				return 0, f.fail
			}
			return loop(ctx, def, st)
		},
		Active: f.active.Load,
		Now:    func() time.Time { return time.Unix(f.clock.Load(), 0) },
		Trust:  NewTrustStore(f.stateDir),
	})
	f.t.Cleanup(f.close)
}

func (f *fixture) close() {
	if f.sched != nil {
		f.sched.Close()
		f.sched = nil
	}
	for _, srv := range f.servers {
		srv.Close()
	}
	f.servers = nil
	if f.cat != nil {
		_ = f.cat.Close()
		f.cat = nil
	}
}

func put(t *testing.T, tbl *db.DB, key, owner string, day, wall int64) {
	t.Helper()
	a := classad.New()
	a.InsertAttrString("Owner", owner)
	a.InsertAttr("Day", day)
	a.InsertAttr("RemoteWallClockTime", wall)
	tx := tbl.Begin()
	tx.NewClassAd(key, a)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) create(name, every, stmt string) (string, error) {
	return f.sched.Create(Request{Name: name, EveryText: every, Statement: stmt}, "admin@test")
}

func (f *fixture) mustCreate(name, every, stmt string) string {
	f.t.Helper()
	note, err := f.create(name, every, stmt)
	if err != nil {
		f.t.Fatalf("CREATE SCHEDULE %s: %v", name, err)
	}
	return note
}

// tick runs one Tick at t0+offset and waits for every run it started.
func (f *fixture) tick(offset time.Duration) {
	f.clock.Store(t0.Add(offset).Unix())
	f.sched.Tick(t0.Add(offset))
	f.sched.Wait()
}

func (f *fixture) snap(name string) Snapshot {
	f.t.Helper()
	for _, s := range f.sched.Snapshots() {
		if strings.EqualFold(s.Name, name) {
			return s
		}
	}
	f.t.Fatalf("no schedule %s", name)
	return Snapshot{}
}

func (f *fixture) summary(day int64, owner string) (jobs, wall int64, ok bool) {
	f.t.Helper()
	tbl, _ := f.cat.Table("daily")
	for _, k := range tbl.Keys() {
		a, found := tbl.LookupClassAd(k)
		if !found {
			continue
		}
		d, _ := a.EvaluateAttrInt("Day")
		o, _ := a.EvaluateAttrString("Owner")
		if d == day && o == owner {
			jobs, _ = a.EvaluateAttrInt("Jobs")
			wall, _ = a.EvaluateAttrInt("WallSec")
			return jobs, wall, true
		}
	}
	return 0, 0, false
}

func (f *fixture) rowCount(table string) int {
	tbl, ok := f.cat.Table(table)
	if !ok {
		return 0
	}
	n := 0
	for _, k := range tbl.Keys() {
		if !db.IsSystemKey(k) {
			n++
		}
	}
	return n
}

// A run writes the roll-up, a rerun converges on the source's new state rather than adding
// rows, and covered_through advances to each successful run's start.
func TestRunWritesAndRerunConverges(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)

	f.tick(0)
	if got := f.rowCount("daily"); got != 3 {
		t.Fatalf("first run wrote %d rows, want 3", got)
	}
	if jobs, wall, _ := f.summary(1, "alice"); jobs != 2 || wall != 150 {
		t.Fatalf("alice/day1 = %d jobs %d s, want 2 jobs 150 s", jobs, wall)
	}
	s := f.snap("daily_rollup")
	if s.Runs != 1 || s.LastRows != 3 || s.LastError != "" || !s.CoveredThrough.Equal(t0) {
		t.Fatalf("status after the first run: %+v", s.Status)
	}

	jobs, _ := f.cat.Table("jobs")
	put(t, jobs, "5.0", "bob", 1, 3)

	f.tick(30 * time.Minute) // not due
	if f.runs.Load() != 1 {
		t.Fatalf("a run started before the interval passed (%d runs)", f.runs.Load())
	}
	f.tick(time.Hour)
	if got := f.rowCount("daily"); got != 3 {
		t.Fatalf("the rerun left %d rows, want 3 (it must replace, not add)", got)
	}
	if jobs, wall, _ := f.summary(1, "bob"); jobs != 2 || wall != 10 {
		t.Fatalf("bob/day1 after the rerun = %d jobs %d s, want 2 jobs 10 s", jobs, wall)
	}
	s = f.snap("daily_rollup")
	if s.Runs != 2 || !s.CoveredThrough.Equal(t0.Add(time.Hour)) || !s.LastStart.Equal(t0.Add(time.Hour)) {
		t.Fatalf("covered_through did not advance to the second run's start: %+v", s.Status)
	}
}

// The definition and its status live in the catalog, so a restarted daemon has both, runs on
// the interval it was on, and collapses the intervals it missed into one run.
func TestScheduleSurvivesRestart(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	f.tick(0)
	f.close()

	f.open()
	s := f.snap("daily_rollup")
	if s.Runs != 1 || !s.CoveredThrough.Equal(t0) || s.Target != "daily" || s.EveryText != "1h" {
		t.Fatalf("after a restart the schedule reads back as %+v", s)
	}
	if !strings.Contains(s.Statement, "INSERT INTO daily") || s.CreatedBy != "admin@test" {
		t.Fatalf("definition after restart: %+v", s.Definition)
	}

	before := f.runs.Load()
	f.tick(10 * time.Minute)
	if f.runs.Load() != before {
		t.Fatal("a restart ran the schedule before its interval was up")
	}
	// Three intervals missed: one run catches up.
	f.tick(3*time.Hour + 5*time.Minute)
	if got := f.runs.Load() - before; got != 1 {
		t.Fatalf("missed intervals produced %d runs, want 1", got)
	}
	s = f.snap("daily_rollup")
	if s.Runs != 2 || !s.CoveredThrough.Equal(t0.Add(3*time.Hour+5*time.Minute)) {
		t.Fatalf("status after catch-up: %+v", s.Status)
	}
	// The next one is an interval after the catch-up run, not on the old phase.
	f.tick(4 * time.Hour)
	if got := f.runs.Load() - before; got != 1 {
		t.Fatalf("a run started %v after the catch-up run, before its interval", 55*time.Minute)
	}
}

func TestCreateRefusals(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	if _, err := f.cat.CreateTable("nokey"); err != nil {
		t.Fatal(err)
	}
	other, err := f.cat.CreateTable("other")
	if err != nil {
		t.Fatal(err)
	}
	if err := other.SetPrimaryKey([]string{"Owner"}); err != nil {
		t.Fatal(err)
	}
	mirror, err := f.cat.CreateTable("mirror")
	if err != nil {
		t.Fatal(err)
	}
	if err := mirror.SetPrimaryKey([]string{"Owner"}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.cat.CreateArchiveTable("hist", db.ArchiveConfig{}); err != nil {
		t.Fatal(err)
	}
	f.mustCreate("first", "1h", rollup)

	cases := []struct {
		name, every, stmt, want string
	}{
		{"upd", "1h", `UPDATE jobs SET Owner = "x"`, "the statement given is an UPDATE"},
		{"sel", "1h", `SELECT Owner, COUNT(*) FROM jobs GROUP BY Owner`, "the statement given is a SELECT"},
		{"del", "1h", `DELETE FROM jobs`, "the statement given is a DELETE"},
		{"vals", "1h", `INSERT INTO other (Owner) VALUES ('a')`, "INSERT ... VALUES"},
		{"nokey", "1h", `INSERT INTO nokey SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner`, "declares no PRIMARY KEY"},
		{"keycol", "1h", `INSERT INTO other SELECT Day, COUNT(*) AS N FROM jobs GROUP BY Day`, "produces no Owner column"},
		{"missing", "1h", `INSERT INTO nowhere SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner`, "no such table: nowhere"},
		{"nosrc", "1h", `INSERT INTO other SELECT Owner, COUNT(*) AS N FROM nosuch GROUP BY Owner`, "no such table: nosuch"},
		{"arch", "1h", `INSERT INTO hist SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner`, "is an archive"},
		{"owned", "1h", `INSERT INTO mirror SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner`, "maintained by a writer"},
		{"self", "1h", `INSERT INTO schedules SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner`, "holds the schedules"},
		{"second", "1h", `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Other FROM jobs GROUP BY Day, Owner`, "schedule first already writes daily"},
		{"first", "1h", `INSERT INTO other SELECT Owner, COUNT(*) AS N FROM jobs GROUP BY Owner`, "already exists"},
		{"short", "30s", rollup, "shorter than the minimum"},
		{"badint", "soon", rollup, "invalid interval"},
		{"bad-name", "1h", rollup, "not a usable schedule name"},
		{"unaliased", "1h", `INSERT INTO other SELECT Owner, COUNT(*) FROM jobs GROUP BY Owner`, "not a usable attribute name"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := f.create(c.name, c.every, c.stmt)
			if err == nil {
				t.Fatalf("accepted %q", c.stmt)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Fatalf("refusal %q does not say %q", err, c.want)
			}
		})
	}
	if n := len(f.sched.Snapshots()); n != 1 {
		t.Fatalf("%d schedules stored after the refusals, want 1", n)
	}
}

// A run still going when the next interval comes due is not overlapped: the interval is
// skipped and counted, once, and the schedule resumes on the following one.
func TestOverlappingRunIsSkipped(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.gate = make(chan struct{})
	f.mustCreate("daily_rollup", "1h", rollup)

	f.clock.Store(t0.Unix())
	f.sched.Tick(t0) // starts, blocks on the gate
	f.sched.Tick(t0.Add(time.Hour))
	f.sched.Tick(t0.Add(time.Hour + 30*time.Second)) // same interval: no second skip
	s := f.snap("daily_rollup")
	if !s.Running || s.Skips != 1 || s.Runs != 1 {
		t.Fatalf("while a run was going: running=%v runs=%d skips=%d, want true/1/1", s.Running, s.Runs, s.Skips)
	}
	close(f.gate)
	f.sched.Wait()
	f.gate = nil

	f.tick(90 * time.Minute) // the skipped slot is not made up
	if f.runs.Load() != 1 {
		t.Fatalf("%d runs, want 1: the skipped interval was run late", f.runs.Load())
	}
	f.tick(2 * time.Hour)
	s = f.snap("daily_rollup")
	if s.Runs != 2 || s.Skips != 1 || f.runs.Load() != 2 {
		t.Fatalf("after the overlap: runs=%d skips=%d executed=%d, want 2/1/2", s.Runs, s.Skips, f.runs.Load())
	}
}

// A failing run is in the status row and does not advance covered_through; the next good run
// clears the error.
func TestFailingRunShowsInStatus(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	f.tick(0)

	if err := f.cat.DropTable("daily"); err != nil {
		t.Fatal(err)
	}
	f.tick(time.Hour)
	s := f.snap("daily_rollup")
	if s.Failures != 1 || s.LastError == "" || !s.CoveredThrough.Equal(t0) || !s.LastFinish.Equal(t0.Add(time.Hour)) {
		t.Fatalf("status after a failed run: %+v", s.Status)
	}
	if !strings.Contains(s.LastError, "daily") {
		t.Errorf("LastError does not name the table: %q", s.LastError)
	}
	// The row says so too, for a reader of the table.
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	row, _ := tbl.LookupClassAd(Key("daily_rollup"))
	if msg, _ := row.EvaluateAttrString(AttrLastError); msg != s.LastError {
		t.Errorf("stored LastError %q, live %q", msg, s.LastError)
	}

	daily, _ := f.cat.CreateTable("daily")
	_ = daily.SetPrimaryKey([]string{"Day", "Owner"})
	f.fail = errors.New("injected")
	f.tick(2 * time.Hour)
	f.fail = nil
	if s := f.snap("daily_rollup"); s.Failures != 2 || s.LastError != "injected" {
		t.Fatalf("second failure: %+v", s.Status)
	}

	f.tick(3 * time.Hour)
	s = f.snap("daily_rollup")
	if s.LastError != "" || s.Failures != 2 || !s.CoveredThrough.Equal(t0.Add(3*time.Hour)) {
		t.Fatalf("a good run after failures: %+v", s.Status)
	}
	if row, _ := tbl.LookupClassAd(Key("daily_rollup")); row != nil {
		if _, has := row.EvaluateAttrString(AttrLastError); has {
			t.Error("the stored row still carries LastError after a successful run")
		}
	}
}

// A node that does not accept writes runs nothing, counts nothing and refuses DDL; one that
// starts accepting them picks the schedules up from the table.
func TestInactiveNodeDoesNotRun(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	f.active.Store(false)

	f.tick(0)
	f.tick(5 * time.Hour)
	if f.runs.Load() != 0 {
		t.Fatalf("an inactive node ran %d times", f.runs.Load())
	}
	if f.sched.Snapshots() != nil {
		t.Error("an inactive node reports schedules")
	}
	if _, err := f.create("other", "1h", rollup); !errors.Is(err, ErrNotActive) {
		t.Errorf("CREATE on an inactive node: %v", err)
	}
	if _, err := f.sched.Drop("daily_rollup"); !errors.Is(err, ErrNotActive) {
		t.Errorf("DROP on an inactive node: %v", err)
	}

	f.active.Store(true)
	f.tick(6 * time.Hour)
	if f.runs.Load() != 1 {
		t.Fatalf("a node that became active ran %d times, want 1", f.runs.Load())
	}
	if s := f.snap("daily_rollup"); s.Skips != 0 || s.Runs != 1 {
		t.Fatalf("status after activation: %+v", s.Status)
	}
}

// A node that stops accepting writes mid-run cancels it and records nothing from it.
func TestDeactivationCancelsRun(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	var cancelled atomic.Bool
	var started sync.WaitGroup
	started.Add(1)
	f.sched.cfg.Run = func(ctx context.Context, def Definition, st *repl.Statement) (int, error) {
		started.Done()
		<-ctx.Done()
		cancelled.Store(true)
		return 0, ctx.Err()
	}
	f.sched.Tick(t0)
	started.Wait()
	f.active.Store(false)
	f.sched.Tick(t0.Add(time.Minute))
	f.sched.Wait()
	if !cancelled.Load() {
		t.Fatal("the run was not cancelled when the node stopped accepting writes")
	}
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	row, _ := tbl.LookupClassAd(Key("daily_rollup"))
	if n, _ := row.EvaluateAttrInt(AttrFailures); n != 0 {
		t.Errorf("a cancelled run on a node that stepped down was recorded as a failure")
	}
}

func TestDropRemovesSchedule(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	f.tick(0)
	note, err := f.sched.Drop("DAILY_ROLLUP")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(note, "stay") {
		t.Errorf("DROP note does not say the rows stay: %s", note)
	}
	if f.rowCount(repl.ScheduleTable) != 0 {
		t.Fatal("the schedule's row is still stored")
	}
	if f.rowCount("daily") != 3 {
		t.Fatal("DROP SCHEDULE removed the rows it had written")
	}
	f.tick(5 * time.Hour)
	if f.runs.Load() != 1 {
		t.Fatal("a dropped schedule ran")
	}
	if _, err := f.sched.Drop("daily_rollup"); err == nil {
		t.Fatal("dropping a missing schedule succeeded")
	}
	// The target is free again.
	f.mustCreate("again", "1h", rollup)
}

// The window guard: a bound on the retention attribute that reaches past the archive's age
// retention is refused; one inside it passes silently; anything not checkable is a warning.
func TestRetentionGuard(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	arch, err := f.cat.CreateArchiveTable("history", db.ArchiveConfig{ZoneAttrs: []string{"EnteredHistoryTime"}})
	if err != nil {
		t.Fatal(err)
	}
	stmt := func(where string) string {
		return `INSERT INTO daily SELECT time_bucket(EnteredHistoryTime, '1d') AS Day, Owner, COUNT(*) AS Jobs
			FROM history ` + where + ` GROUP BY Day, Owner`
	}

	// No retention: nothing to say.
	if note := f.mustCreate("r0", "1h", stmt("")); strings.Contains(note, "warning") {
		t.Fatalf("warned with no retention configured: %s", note)
	}
	_, _ = f.sched.Drop("r0")

	if err := arch.SetRetention(collections.Retention{MaxAgeAttr: "EnteredHistoryTime", MaxAge: 7 * 86400}); err != nil {
		t.Fatal(err)
	}
	_, err = f.create("r1", "1h", stmt("WHERE EnteredHistoryTime >= time() - 30*86400"))
	if err == nil || !strings.Contains(err.Error(), "past the 7d history keeps") {
		t.Fatalf("a 30d window over 7d retention: %v", err)
	}
	_, err = f.create("r1", "1h", stmt(`WHERE Owner != "x" && (EnteredHistoryTime > CurrentTime - 8*86400)`))
	if err == nil {
		t.Fatal("an 8d window inside a conjunction was accepted over 7d retention")
	}
	note := f.mustCreate("r2", "1h", stmt("WHERE EnteredHistoryTime >= time() - 2*86400"))
	if strings.Contains(note, "warning") {
		t.Fatalf("a 2d window over 7d retention warned: %s", note)
	}
	_, _ = f.sched.Drop("r2")
	note = f.mustCreate("r3", "1h", stmt(""))
	if !strings.Contains(note, "warning") || !strings.Contains(note, "no lower bound") {
		t.Fatalf("an unbounded window over 7d retention did not warn: %s", note)
	}
	_, _ = f.sched.Drop("r3")
	note = f.mustCreate("r4", "1h", stmt("WHERE QDate >= time() - 30*86400"))
	if !strings.Contains(note, "bounded on QDate") {
		t.Fatalf("a bound on another attribute did not warn: %s", note)
	}
	_, _ = f.sched.Drop("r4")

	if err := arch.SetRetention(collections.Retention{MaxBytes: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	note = f.mustCreate("r5", "1h", stmt("WHERE EnteredHistoryTime >= time() - 2*86400"))
	if !strings.Contains(note, "by size") {
		t.Fatalf("size-only retention did not warn: %s", note)
	}
}

func TestWindowLowerBound(t *testing.T) {
	t.Parallel()
	cases := []struct {
		where string
		attr  string
		reach float64
		ok    bool
	}{
		{"EnteredHistoryTime >= time() - 2*86400", "EnteredHistoryTime", 2 * 86400, true},
		{`Owner == "a" && CompletionDate > time() - 1000`, "CompletionDate", 1000, true},
		{`(Owner == "a&&b") && (QDate >= CurrentTime - 60)`, "QDate", 60, true},
		{"EnteredHistoryTime >= time() - 86400 || Owner == \"x\"", "", 0, false},
		{"EnteredHistoryTime <= time()", "", 0, false},
		{"Q >= OtherAttr", "", 0, false},
		{"", "", 0, false},
	}
	for _, c := range cases {
		attr, reach, ok := windowLowerBound(c.where)
		if ok != c.ok || attr != c.attr || (ok && (reach < c.reach-2 || reach > c.reach+2)) {
			t.Errorf("windowLowerBound(%q) = %q %v %v, want %q %v %v", c.where, attr, reach, ok, c.attr, c.reach, c.ok)
		}
	}
}

// An interval past the maximum is refused at CREATE. Unbounded, '10000000000s' overflowed
// time.Duration into a negative Every that ran on every tick and wedged the skip path.
func TestIntervalOverflowRefused(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	for _, every := range []string{"10000000000s", "9223372036854775807w", "1M"} {
		if _, err := f.create("huge", every, rollup); err == nil {
			t.Errorf("EVERY '%s' was accepted", every)
		}
	}
	if n := len(f.sched.Snapshots()); n != 0 {
		t.Fatalf("%d schedules stored", n)
	}
}

// A skipped interval defers the next attempt one interval from the skip, computed directly
// rather than by stepping, so no stored interval can make Tick loop.
func TestSkipDefersOneIntervalFromNow(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.gate = make(chan struct{})
	f.mustCreate("daily_rollup", "1h", rollup)
	f.sched.Tick(t0)
	f.sched.Tick(t0.Add(70 * time.Minute)) // skipped; next attempt at t0+2h10m
	close(f.gate)
	f.sched.Wait()
	f.gate = nil
	f.tick(2*time.Hour + 5*time.Minute)
	if f.runs.Load() != 1 {
		t.Fatalf("ran at t0+2h05m, before one interval had passed since the skip")
	}
	f.tick(2*time.Hour + 10*time.Minute)
	if f.runs.Load() != 2 {
		t.Fatalf("did not run one interval after the skip (%d runs)", f.runs.Load())
	}
}

// putRow writes a row into the scheduler's own schedules table (its MetaTable record included),
// as replication, a restore or another build could.
func (f *fixture) putRow(key string, attrs map[string]any) {
	f.t.Helper()
	meta, err := f.cat.CreateTable(MetaTable)
	if err != nil {
		f.t.Fatal(err)
	}
	tok := f.sched.cfg.Trust.Token()
	if tok == "" {
		tok = "0123456789abcdef0123456789abcdef"
		if err := f.sched.cfg.Trust.Set(tok); err != nil {
			f.t.Fatal(err)
		}
	}
	a := classad.New()
	a.InsertAttr(AttrFormat, 1)
	a.InsertAttrString(AttrToken, tok)
	tx := meta.Begin()
	tx.NewClassAd(metaKey, a)
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
	f.putForeignRow(key, attrs)
}

// putForeignRow writes a row into a table named schedules without the scheduler's marker, as a
// client that created that table for itself would.
func (f *fixture) putForeignRow(key string, attrs map[string]any) {
	f.t.Helper()
	tbl, err := f.cat.CreateTable(repl.ScheduleTable)
	if err != nil {
		f.t.Fatal(err)
	}
	a := classad.New()
	for k, v := range attrs {
		switch v := v.(type) {
		case string:
			a.InsertAttrString(k, v)
		case int:
			a.InsertAttr(k, int64(v))
		}
	}
	tx := tbl.Begin()
	tx.NewClassAd(key, a)
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

// Retention is checked again before every run, against the source's retention as it is now. A
// window that has come to reach past it is refused and said so in the row; one that can no longer
// be shown safe runs with the warning in the row; a fix clears both.
func TestRetentionIsRecheckedAtEachRun(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	arch, err := f.cat.CreateArchiveTable("history", db.ArchiveConfig{ZoneAttrs: []string{"EnteredHistoryTime"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := arch.SetRetention(collections.Retention{MaxAgeAttr: "EnteredHistoryTime", MaxAge: 30 * 86400}); err != nil {
		t.Fatal(err)
	}
	f.mustCreate("r", "1h", `INSERT INTO daily SELECT time_bucket(EnteredHistoryTime, '1d') AS Day, Owner,
		COUNT(*) AS Jobs FROM history WHERE EnteredHistoryTime >= time() - 7*86400 GROUP BY Day, Owner`)
	f.tick(0)
	if s := f.snap("r"); s.LastError != "" || s.RetentionWarning != "" || s.Failures != 0 {
		t.Fatalf("a 7d window over 30d retention: LastError=%q RetentionWarning=%q", s.LastError, s.RetentionWarning)
	}

	// Retention shortened below the window after CREATE.
	if err := arch.SetRetention(collections.Retention{MaxAgeAttr: "EnteredHistoryTime", MaxAge: 2 * 86400}); err != nil {
		t.Fatal(err)
	}
	runs := f.runs.Load()
	f.tick(time.Hour)
	s := f.snap("r")
	if f.runs.Load() != runs {
		t.Fatal("a run whose window now reaches past retention was executed")
	}
	if !s.RetentionExceeded || s.Failures != 1 || !strings.Contains(s.LastError, "past the 2d history keeps") {
		t.Fatalf("after retention shrank: exceeded=%v failures=%d LastError=%q", s.RetentionExceeded, s.Failures, s.LastError)
	}
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	row, _ := tbl.LookupClassAd(Key("r"))
	if ex, _ := row.EvaluateAttrBool(AttrRetentionExceeded); !ex {
		t.Fatal("the row does not record RetentionExceeded")
	}

	// A size cap: the window cannot be shown safe, so the run goes ahead with a warning.
	if err := arch.SetRetention(collections.Retention{MaxBytes: 1 << 30}); err != nil {
		t.Fatal(err)
	}
	f.tick(2 * time.Hour)
	s = f.snap("r")
	if s.RetentionExceeded || s.LastError != "" || !strings.Contains(s.RetentionWarning, "by size") {
		t.Fatalf("under a size cap: exceeded=%v LastError=%q RetentionWarning=%q", s.RetentionExceeded, s.LastError, s.RetentionWarning)
	}

	if err := arch.SetRetention(collections.Retention{}); err != nil {
		t.Fatal(err)
	}
	f.tick(3 * time.Hour)
	if s := f.snap("r"); s.RetentionWarning != "" || s.RetentionExceeded {
		t.Fatalf("with no retention the warning stayed: %q", s.RetentionWarning)
	}
}

// A stored row is checked before it is trusted: a statement that is not an INSERT ... SELECT,
// an interval out of range, or a statement that disagrees with the row's own target is never
// run. Such a row is listed as unusable, holds its name, and DROP removes it.
func TestStoredRowIsRecheckedBeforeRunning(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putRow("evil", map[string]any{AttrFormat: 1, AttrName: "evil", AttrEvery: 3600,
		AttrStatement: "DELETE FROM jobs", AttrTarget: "jobs", AttrSource: "jobs"})
	f.putRow("tight", map[string]any{AttrFormat: 1, AttrName: "tight", AttrEvery: 1,
		AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs"})
	f.putRow("liar", map[string]any{AttrFormat: 1, AttrName: "liar", AttrEvery: 3600,
		AttrStatement: rollup, AttrTarget: "other", AttrSource: "jobs"})
	before := f.rowCount("jobs")

	f.tick(0)
	f.tick(2 * time.Hour)
	if got := f.rowCount("jobs"); got != before {
		t.Fatalf("a stored DELETE ran: jobs went from %d to %d rows", before, got)
	}
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("%d runs of rows that fail the checks", n)
	}
	for name, class := range map[string]string{"evil": UnusableStatement, "tight": UnusableInterval, "liar": UnusableMismatch} {
		s := f.snap(name)
		if s.Unusable == "" {
			t.Errorf("%s is not reported unusable", name)
		}
		if s.UnusableClass != class {
			t.Errorf("%s: unusable class %q, want %q", name, s.UnusableClass, class)
		}
	}
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	if row, _ := tbl.LookupClassAd("evil"); row != nil {
		if msg, _ := row.EvaluateAttrString(AttrUnusable); !strings.Contains(msg, "DELETE") {
			t.Errorf("the stored row does not say why it is unusable: %q", msg)
		}
	}
	if _, err := f.create("evil", "1h", rollup); err == nil {
		t.Error("an unusable row's name was free to take")
	}
	if _, err := f.sched.Drop("evil"); err != nil {
		t.Fatalf("an unusable row cannot be dropped: %v", err)
	}
	if _, err := f.sched.Drop("liar"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.sched.Drop("tight"); err != nil {
		t.Fatal(err)
	}
	f.mustCreate("evil", "1h", rollup)
}

// A table named schedules that the scheduler did not write is not adopted: its rows are not
// run and CREATE says why.
func TestForeignSchedulesTableIsNotAdopted(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putForeignRow("mine", map[string]any{AttrName: "mine", AttrEvery: 3600, AttrStatement: rollup,
		AttrTarget: "daily", AttrSource: "jobs"})
	f.tick(0)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("a row in a foreign schedules table ran (%d runs)", n)
	}
	if _, err := f.create("daily_rollup", "1h", rollup); err == nil || !strings.Contains(err.Error(), "did not write") {
		t.Fatalf("CREATE on a foreign table: %v", err)
	}
}

// Close stops the scheduler: a Tick after it starts nothing and writes nothing.
func TestTickAfterCloseDoesNothing(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	f.sched.Close()
	f.sched.Tick(t0)
	f.sched.Wait()
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	row, _ := tbl.LookupClassAd(Key("daily_rollup"))
	runs, _ := row.EvaluateAttrInt(AttrRuns)
	if f.runs.Load() != 0 || runs != 0 {
		t.Fatalf("a Tick after Close started a run (%d) and stored Runs=%d", f.runs.Load(), runs)
	}
	if _, err := f.create("other", "1h", rollup); err == nil {
		t.Error("CREATE after Close succeeded")
	}
}

// A run cut short by shutdown is not a failure, and is retried as soon as the schedules are
// loaded again rather than an interval after it started.
func TestInterruptedRunIsRetriedAtStart(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1d", rollup)
	started := make(chan struct{})
	f.sched.cfg.Run = func(ctx context.Context, def Definition, st *repl.Statement) (int, error) {
		f.runs.Add(1)
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	}
	f.sched.Tick(t0)
	<-started
	f.close() // shutdown mid-run

	f.open()
	if s := f.snap("daily_rollup"); s.Failures != 0 || s.LastError != "" {
		t.Fatalf("the shutdown was recorded as a failure: %+v", s.Status)
	}
	before := f.runs.Load()
	f.tick(time.Minute)
	if f.runs.Load() != before+1 {
		t.Fatal("the interrupted run was not retried at the first tick after restart")
	}
	if s := f.snap("daily_rollup"); s.Failures != 0 || !s.CoveredThrough.Equal(t0.Add(time.Minute)) {
		t.Fatalf("after the retry: %+v", s.Status)
	}
}

// A failed run is retried after a backoff, not a whole interval later; the backoff doubles and
// never exceeds the interval.
func TestFailedRunIsRetriedSooner(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1d", rollup)
	f.fail = errors.New("transient")
	f.tick(0)
	f.tick(30 * time.Second)
	if f.runs.Load() != 1 {
		t.Fatalf("retried before the backoff (%d runs)", f.runs.Load())
	}
	f.tick(time.Minute) // first retry: 1m after the failure
	if f.runs.Load() != 2 {
		t.Fatalf("not retried 1m after the failure (%d runs)", f.runs.Load())
	}
	f.tick(2 * time.Minute) // second retry waits 2m
	if f.runs.Load() != 2 {
		t.Fatalf("the backoff did not double (%d runs)", f.runs.Load())
	}
	f.fail = nil
	f.tick(3 * time.Minute)
	if f.runs.Load() != 3 || f.snap("daily_rollup").LastError != "" {
		t.Fatalf("second retry: %d runs, %+v", f.runs.Load(), f.snap("daily_rollup").Status)
	}
	// Back on the interval after a success.
	f.tick(time.Hour)
	if f.runs.Load() != 3 {
		t.Fatal("ran again before the interval after a successful retry")
	}
	if d := retryDelay(30, time.Hour); d != time.Hour {
		t.Errorf("retryDelay(30, 1h) = %v, want the interval", d)
	}
}

// A LastStart in the future (written by a clock that was fast) does not stall the schedule for
// longer than one interval.
func TestFutureLastStartDoesNotStall(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	f.tick(48 * time.Hour) // stamped by a clock two days fast
	f.close()
	f.open()
	f.snap("daily_rollup") // loaded at t0, with the clock corrected
	before := f.runs.Load()
	f.tick(59 * time.Minute)
	if f.runs.Load() != before {
		t.Fatal("ran before an interval had passed since the restart")
	}
	f.tick(time.Hour)
	if f.runs.Load() != before+1 {
		t.Fatalf("an hourly schedule did not run an hour after the restart (LastStart in the future)")
	}
}

// A cancelled run may still be writing. Until it returns, DROP + CREATE on its target is
// refused, and a node that stepped down and back up does not start a second run beside it.
func TestCancelledRunBlocksItsTarget(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	var inflight, maxInflight atomic.Int32
	entered := make(chan struct{}, 4)
	var release chan struct{}
	var once *sync.Once
	arm := func() { release, once = make(chan struct{}), &sync.Once{} }
	let := func() { once.Do(func() { close(release) }) }
	arm()
	// A failure below must not leave a run blocked, or cleanup's Close waits forever.
	t.Cleanup(func() { let() })
	f.sched.cfg.Run = func(ctx context.Context, def Definition, st *repl.Statement) (int, error) {
		n := inflight.Add(1)
		defer inflight.Add(-1)
		for m := maxInflight.Load(); n > m && !maxInflight.CompareAndSwap(m, n); m = maxInflight.Load() {
		}
		entered <- struct{}{}
		f.sched.mu.Lock() // read the current gate under a lock the test's writes also take
		r := release
		f.sched.mu.Unlock()
		<-r // work that does not observe ctx, as the server-side reduce does not
		return 0, nil
	}
	f.sched.Tick(t0)
	<-entered
	if _, err := f.sched.Drop("daily_rollup"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.create("daily_rollup", "1h", rollup); err == nil || !strings.Contains(err.Error(), "still finishing") {
		t.Fatalf("CREATE on a target whose cancelled run is still going: %v", err)
	}
	let()
	f.sched.Wait()
	f.mustCreate("daily_rollup", "1h", rollup)

	// Step down and back up while a run is going.
	f.sched.mu.Lock()
	arm()
	f.sched.mu.Unlock()
	t.Cleanup(func() { let() })
	f.sched.Tick(t0.Add(time.Hour))
	<-entered
	f.active.Store(false)
	f.sched.Tick(t0.Add(time.Hour + time.Second))
	f.active.Store(true)
	f.sched.Tick(t0.Add(time.Hour + 2*time.Second)) // reloads; the old run still holds the target
	if n := inflight.Load(); n != 1 {
		t.Fatalf("%d runs on one target after stepping down and up", n)
	}
	let()
	f.sched.Wait()
	if m := maxInflight.Load(); m != 1 {
		t.Fatalf("at most %d runs were writing one target at once, want 1", m)
	}
	f.tick(time.Hour + 3*time.Second) // the target is free: the reloaded schedule runs
	if s := f.snap("daily_rollup"); s.LastError != "" || !s.CoveredThrough.Equal(t0.Add(time.Hour+3*time.Second)) {
		t.Fatalf("after the old run returned: %+v", s.Status)
	}
}

// CoveredThrough is the run's START, not its end: rows committed while the run was going may
// not have been seen.
func TestCoveredThroughIsTheRunStart(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.gate = make(chan struct{})
	f.mustCreate("daily_rollup", "1h", rollup)
	f.clock.Store(t0.Unix())
	f.sched.Tick(t0)
	f.clock.Store(t0.Add(10 * time.Minute).Unix()) // the run takes ten minutes
	close(f.gate)
	f.sched.Wait()
	f.gate = nil
	s := f.snap("daily_rollup")
	if !s.CoveredThrough.Equal(t0) || !s.LastFinish.Equal(t0.Add(10*time.Minute)) ||
		s.LastDuration != 10*time.Minute {
		t.Fatalf("covered=%v finish=%v duration=%v; want covered at the start, t0", s.CoveredThrough,
			s.LastFinish, s.LastDuration)
	}
}

// DROP cancels a run in progress.
func TestDropCancelsRunningRun(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	f.sched.cfg.Run = func(ctx context.Context, def Definition, st *repl.Statement) (int, error) {
		close(entered)
		select {
		case <-ctx.Done():
			close(cancelled)
		case <-release:
		}
		return 0, ctx.Err()
	}
	f.sched.Tick(t0)
	<-entered
	note, err := f.sched.Drop("daily_rollup")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	case <-time.After(10 * time.Second): // a guard against hanging, not timing logic
		close(release)
		t.Fatal("DROP did not cancel the run in progress")
	}
	f.sched.Wait()
	if !strings.Contains(note, "cannot be stopped") {
		t.Errorf("DROP note does not say what happens to the run in progress: %s", note)
	}
}

// The guard's false negatives: a size cap or GC floor beside an age limit, a checkable bound
// hidden behind an unrelated one, and a continuous-aggregate view's sealed retention.
func TestRetentionGuardSeesEveryLimit(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	arch, err := f.cat.CreateArchiveTable("history", db.ArchiveConfig{ZoneAttrs: []string{"EnteredHistoryTime", "QDate"}})
	if err != nil {
		t.Fatal(err)
	}
	stmt := func(where string) string {
		return `INSERT INTO daily SELECT time_bucket(EnteredHistoryTime, '1d') AS Day, Owner, COUNT(*) AS Jobs
			FROM history ` + where + ` GROUP BY Day, Owner`
	}
	// An age limit with a size cap: the 6d window is inside the age limit, and the cap can still
	// cut it.
	if err := arch.SetRetention(collections.Retention{MaxAgeAttr: "EnteredHistoryTime", MaxAge: 7 * 86400, MaxBytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	note := f.mustCreate("a", "1h", stmt("WHERE EnteredHistoryTime >= time() - 6*86400"))
	if !strings.Contains(note, "warning") || !strings.Contains(note, "by size") {
		t.Fatalf("a size cap beside an age limit did not warn: %q", note)
	}
	_, _ = f.sched.Drop("a")

	// A GC floor beside an age limit.
	if err := arch.SetRetention(collections.Retention{MaxAgeAttr: "EnteredHistoryTime", MaxAge: 7 * 86400,
		MinAgeAttr: "EnteredHistoryTime", MinAge: 3600}); err != nil {
		t.Fatal(err)
	}
	note = f.mustCreate("g", "1h", stmt("WHERE EnteredHistoryTime >= time() - 6*86400"))
	if !strings.Contains(note, "GC floor") {
		t.Fatalf("a GC floor did not warn: %q", note)
	}
	_, _ = f.sched.Drop("g")

	// An unrelated bound first does not hide the one on the retention attribute.
	if err := arch.SetRetention(collections.Retention{MaxAgeAttr: "EnteredHistoryTime", MaxAge: 7 * 86400}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.create("b", "1h", stmt("WHERE QDate >= time() - 60 && EnteredHistoryTime >= time() - 30*86400")); err == nil {
		t.Fatal("a 30d bound on the retention attribute was accepted because another bound came first")
	}
	// The tighter of two bounds on the attribute is the window.
	if note := f.mustCreate("c", "1h", stmt("WHERE EnteredHistoryTime >= time() - 30*86400 && EnteredHistoryTime >= time() - 86400")); strings.Contains(note, "warning") {
		t.Fatalf("a 1d window warned: %q", note)
	}
	_, _ = f.sched.Drop("c")

	// A continuous-aggregate view seals into an archive with its own retention.
	if err := f.cat.CreateView("hourly", db.ViewSpec{BaseTable: "jobs",
		Groups:      []db.ViewGroupCol{{Attr: "Day", Alias: "time", BucketWidth: 3600}, {Attr: "Owner", Alias: "label_owner"}},
		Metrics:     []db.ViewMetric{{Func: db.ViewCount, Arg: "*", Alias: "metric_jobs"}},
		Cardinality: 1000, Retention: 86400}); err != nil {
		t.Fatal(err)
	}
	other, _ := f.cat.CreateTable("rollup2")
	_ = other.SetPrimaryKey([]string{"label_owner"})
	_, err = f.create("v", "1h", `INSERT INTO rollup2 SELECT label_owner, SUM(metric_jobs) AS Jobs FROM hourly
		WHERE time >= time() - 7*86400 GROUP BY label_owner`)
	if err == nil || !strings.Contains(err.Error(), "past the 1d hourly keeps") {
		t.Fatalf("a 7d window over a view keeping 1d: %v", err)
	}
}

// CoveredThrough's premise: a run sees every archive row appended before it starts, through
// each strategy the server answers an archive aggregate with. Each case pins its strategy by
// asking the archive the same question directly and checking ScanStats.Tier, then checks the
// scheduled run counted every row: rows sealed before the accelerator was built, rows sealed
// after, the active segment, and rows appended with AppendDeferred (schedd sync's path) and not
// yet flushed.
func TestRunSeesEveryArchiveRowAppendedBeforeStart(t *testing.T) {
	cases := []struct {
		name       string
		cfg        db.ArchiveConfig
		accelerate bool
		where      string // ClassAd constraint, "" for none
		groups     []db.GroupCol
		aggs       []db.AggSpec
		target     string
		stmt       string
		tier       collections.AggTier
	}{
		{
			name: "columnar", cfg: db.ArchiveConfig{SegmentSize: 64 << 10, ZoneAttrs: []string{"EnteredHistoryTime"}},
			accelerate: true, where: "true",
			groups: []db.GroupCol{{Attr: "Day"}, {Attr: "Owner"}},
			aggs:   []db.AggSpec{{Func: db.AggCount, Arg: "*"}, {Func: db.AggSum, Arg: "RemoteWallClockTime"}},
			target: "daily",
			stmt:   `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Jobs, SUM(RemoteWallClockTime) AS WallSec FROM history GROUP BY Day, Owner`,
			tier:   collections.TierColumnar,
		},
		{
			name: "index", cfg: db.ArchiveConfig{SegmentSize: 64 << 10, CategoricalAttrs: []string{"Owner"}},
			where:  "true",
			groups: []db.GroupCol{{Attr: "Owner"}},
			aggs:   []db.AggSpec{{Func: db.AggCount, Arg: "*"}},
			target: "byowner",
			stmt:   `INSERT INTO byowner SELECT Owner, COUNT(*) AS Jobs FROM history GROUP BY Owner`,
			tier:   collections.TierIndex,
		},
		{
			name: "scan", cfg: db.ArchiveConfig{SegmentSize: 64 << 10, ZoneAttrs: []string{"EnteredHistoryTime"}},
			where:  "EnteredHistoryTime >= time() - 86400",
			groups: []db.GroupCol{{Attr: "Day"}, {Attr: "Owner"}},
			aggs:   []db.AggSpec{{Func: db.AggCount, Arg: "*"}, {Func: db.AggSum, Arg: "RemoteWallClockTime"}},
			target: "daily",
			stmt: `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Jobs, SUM(RemoteWallClockTime) AS WallSec FROM history
				WHERE EnteredHistoryTime >= time() - 86400 GROUP BY Day, Owner`,
			tier: collections.TierScan,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t)
			arch, err := f.cat.CreateArchiveTable("history", c.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := f.cat.Table(c.target); !ok {
				tgt, _ := f.cat.CreateTable(c.target)
				_ = tgt.SetPrimaryKey([]string{"Owner"})
			}
			n := 0
			add := func(k int, deferred bool) {
				for i := 0; i < k; i++ {
					a := classad.New()
					a.InsertAttrString("Owner", []string{"alice", "bob", "carol"}[n%3])
					a.InsertAttr("Day", int64(1+n%2))
					a.InsertAttr("RemoteWallClockTime", 1)
					a.InsertAttr("EnteredHistoryTime", time.Now().Unix())
					a.InsertAttrString("Pad", strings.Repeat("x", 200)) // several sealed segments
					if deferred {
						err = arch.AppendDeferred(a)
					} else {
						err = arch.Append(a)
					}
					if err != nil {
						t.Fatal(err)
					}
					n++
				}
			}
			add(1200, false)
			if c.accelerate && !arch.BuildAndEnableSchemaScan(4096, 32) {
				t.Fatal("the columnar accelerator did not build")
			}
			add(300, false)
			add(37, true) // appended, not flushed
			if segs := arch.Stats().Segments; segs < 3 {
				t.Fatalf("the archive has %d segments; the test needs sealed ones", segs)
			}

			var st collections.ScanStats
			if _, err := arch.AggregateColsStatsRedacted(c.where, c.groups, c.aggs, &st); err != nil {
				t.Fatal(err)
			}
			if st.Tier != c.tier {
				t.Fatalf("the question is answered at tier %d, not the %s tier (%d) this case is for", st.Tier,
					c.name, c.tier)
			}

			f.mustCreate("h", "1h", c.stmt)
			f.tick(0)
			total := int64(0)
			tbl, _ := f.cat.Table(c.target)
			for _, k := range tbl.Keys() {
				if a, ok := tbl.LookupClassAd(k); ok && !db.IsSystemKey(k) {
					j, _ := a.EvaluateAttrInt("Jobs")
					total += j
				}
			}
			if total != int64(n) {
				t.Fatalf("the run counted %d of the %d rows appended before it started (%s tier)", total, n, c.name)
			}
		})
	}
}

// crashDuringRun starts a run of name at offset and leaves the schedules row as a daemon that
// died during the run would: LastStart written, no finish, no resume mark. The fixture is then
// reopened as a restart.
func (f *fixture) crashDuringRun(name string, offset time.Duration) {
	f.t.Helper()
	f.gate = make(chan struct{})
	f.clock.Store(t0.Add(offset).Unix())
	f.sched.Tick(t0.Add(offset))
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	row, ok := tbl.LookupClassAd(Key(name))
	if !ok {
		f.t.Fatalf("no row for %s", name)
	}
	if st, _ := row.EvaluateAttrInt(AttrLastStart); st != t0.Add(offset).Unix() {
		f.t.Fatalf("the run's start was not stored before it ran")
	}
	died := row // a decoded copy, not a view of the store
	close(f.gate)
	f.close() // waits for the run, so the gate is no longer read
	f.gate = nil
	f.open()
	tbl, _ = f.cat.Table(repl.ScheduleTable)
	tx := tbl.Begin()
	tx.NewClassAd(Key(name), died)
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

// A run the daemon does not live through is a failure, said in LastError; the first is retried
// at once and consecutive ones back off, so a run that crashes the daemon does not do so at
// every restart. A clean shutdown is neither (TestInterruptedRunIsRetriedAtStart).
func TestCrashDuringRunBacksOff(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("poison", "1d", rollup)

	f.crashDuringRun("poison", 0)
	f.clock.Store(t0.Add(time.Hour).Unix())
	s := f.snap("poison") // the restarted daemon loads it
	if s.Failures != 1 || s.Crashes != 1 || !strings.Contains(s.LastError, "stopped during the run") {
		t.Fatalf("after one crash: %+v", s.Status)
	}
	// The retry, at once, crashes too.
	before := f.runs.Load()
	f.crashDuringRun("poison", time.Hour)
	if f.runs.Load() != before+1 {
		t.Fatal("the first crashed run was not retried at once")
	}
	f.clock.Store(t0.Add(2 * time.Hour).Unix())
	if s := f.snap("poison"); s.Crashes != 2 || s.Failures != 2 {
		t.Fatalf("after two crashes in a row: %+v", s.Status)
	}
	before = f.runs.Load()
	f.tick(2 * time.Hour)
	if f.runs.Load() != before {
		t.Fatal("a second consecutive crash was retried at once, with no backoff")
	}
	f.tick(2*time.Hour + time.Minute)
	if f.runs.Load() != before+1 {
		t.Fatal("not retried after the backoff")
	}
	// A finished run ends the streak.
	if s := f.snap("poison"); s.Crashes != 0 || s.LastError != "" {
		t.Fatalf("after a finished run: %+v", s.Status)
	}
}

// Only a table the scheduler created is adopted. Rows that carry every attribute the scheduler
// writes, ScheduleFormat and a CreatedBy included, are not run from a table it did not create.
func TestForgedRowsAreNotAdopted(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putForeignRow("forged", map[string]any{AttrFormat: 1, AttrName: "forged", AttrEvery: 3600,
		AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs", AttrCreatedBy: "admin@pool"})
	if f.sched.Adoptable() == "" {
		t.Fatal("a table the scheduler did not create was adoptable")
	}
	f.tick(0)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("a forged row ran (%d runs)", n)
	}
}

// putPreexistingMeta writes a schedule_meta record as a client could have before the daemon
// claimed the name: in the shape the scheduler writes, a token included.
func (f *fixture) putPreexistingMeta(tok string) {
	f.t.Helper()
	meta, err := f.cat.CreateTable(MetaTable)
	if err != nil {
		f.t.Fatal(err)
	}
	a := classad.New()
	a.InsertAttr(AttrFormat, 1)
	a.InsertAttrString("Table", repl.ScheduleTable)
	a.InsertAttrString("AdoptionToken", tok)
	tx := meta.Begin()
	tx.NewClassAd(metaKey, a)
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

// A schedule_meta table that a client created before the daemon owned the name is not taken as
// the scheduler's record, however it is shaped: only a record whose token the daemon's own trust
// store holds is. The forged schedules rows beside it never run, before or after a restart.
func TestPreexistingMetaRecordIsNotTrusted(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putPreexistingMeta("chosen-by-the-client")
	f.putForeignRow("forged", map[string]any{AttrFormat: 1, AttrName: "forged", AttrEvery: 3600,
		AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs", AttrCreatedBy: "admin@pool"})
	if f.sched.Adoptable() == "" {
		t.Fatal("a schedule_meta record the daemon did not write made the table adoptable")
	}
	f.tick(0)
	f.close()
	f.open()
	f.tick(time.Hour)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("a forged row ran (%d runs)", n)
	}
	if _, err := f.create("daily_rollup", "1h", rollup); err == nil {
		t.Fatal("CREATE adopted the table the forged record named")
	}
}

// Once the scheduler has taken the name it rewrites the record with a token of its own, and a
// restart over the same trust store adopts its table.
func TestOwnRecordIsTrustedAcrossRestart(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putPreexistingMeta("left-by-someone")
	f.mustCreate("daily_rollup", "1h", rollup) // the schedules table is absent, so CREATE takes it
	meta, _ := f.cat.Table(MetaTable)
	rec, _ := meta.LookupClassAd(metaKey)
	if tok, _ := rec.EvaluateAttrString(AttrToken); tok == "" || tok == "left-by-someone" {
		t.Fatalf("the record's token after CREATE is %q; want a fresh one", tok)
	}
	f.close()
	f.open()
	if reason := f.sched.Adoptable(); reason != "" {
		t.Fatalf("after a restart the scheduler's own table is not adoptable: %s", reason)
	}
	f.tick(0)
	if n := f.runs.Load(); n != 1 {
		t.Fatalf("%d runs after the restart, want 1", n)
	}
}

// An administrator's restore at start-up vouches for the restored record, giving one written
// before tokens existed a token, so the restored schedules are adopted.
func TestRestoredRecordIsVouchedFor(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	if err := f.sched.cfg.Trust.SetAsideForRestore(f.cat); err != nil { // none: the record below stands for one the restore brought
		t.Fatal(err)
	}
	meta, err := f.cat.CreateTable(MetaTable)
	if err != nil {
		t.Fatal(err)
	}
	a := classad.New()
	a.InsertAttr(AttrFormat, 1) // as an older build wrote it: no token
	tx := meta.Begin()
	tx.NewClassAd(metaKey, a)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	f.putForeignRow("daily_rollup", map[string]any{AttrFormat: 1, AttrName: "daily_rollup", AttrEvery: 3600,
		AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs", AttrDialect: "classad"})
	if f.sched.Adoptable() == "" {
		t.Fatal("a record with no token was trusted")
	}
	if err := f.sched.cfg.Trust.FinishRestore(f.cat); err != nil {
		t.Fatal(err)
	}
	if reason := f.sched.Adoptable(); reason != "" {
		t.Fatalf("after vouching for the restore: %s", reason)
	}
}

// A foreign schedules table blocks schedules only while it is there: once it is dropped, CREATE
// claims the name and goes ahead, with no restart.
func TestForeignTableIsRecheckedAtCreate(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var claims atomic.Int32
	f.sched.cfg.Claim = func() error { claims.Add(1); return nil }
	f.putForeignRow("theirs", map[string]any{"Meeting": "standup"})
	_, err := f.create("daily_rollup", "1h", rollup)
	if err == nil || !strings.Contains(err.Error(), "drop or rename") {
		t.Fatalf("CREATE with a foreign table: %v", err)
	}
	if err := f.cat.DropTable(repl.ScheduleTable); err != nil {
		t.Fatal(err)
	}
	f.mustCreate("daily_rollup", "1h", rollup)
	if claims.Load() != 1 {
		t.Fatalf("the freed table was claimed %d times, want 1", claims.Load())
	}
	f.tick(0)
	if f.runs.Load() != 1 {
		t.Fatal("the schedule created after the foreign table went did not run")
	}
}

// A run that finishes after this node stepped down is not read back, when the node runs
// schedules again, as one the daemon died during.
func TestRunFinishedWhileSteppedDownIsNotACrash(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.gate = make(chan struct{})
	f.mustCreate("daily_rollup", "1h", rollup)
	f.sched.Tick(t0)
	f.active.Store(false)
	f.sched.Tick(t0.Add(time.Second)) // steps down; the run goes on
	close(f.gate)
	f.sched.Wait()
	f.gate = nil
	f.active.Store(true)
	s := f.snap("daily_rollup")
	if s.Crashes != 0 || s.Failures != 0 || s.LastError != "" || s.InProgress {
		t.Fatalf("a run that finished while stepped down was recorded as a crash: %+v", s.Status)
	}
	f.tick(30 * time.Minute)
	if f.runs.Load() != 1 {
		t.Fatal("it was rerun at once, as if it had not finished")
	}
}
