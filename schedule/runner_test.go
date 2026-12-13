package schedule

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/repl"
)

// serverGate holds the server-side reduce of a real run: scheduleTestHold(x) blocks its first
// caller until the gate is opened, and is true for every row. It is a registered ClassAd
// function, so it runs inside the dbrpc server exactly where the reduce runs.
var serverGate struct {
	once    sync.Once
	mu      sync.Mutex
	entered chan struct{}
	open    chan struct{}
}

func armServerGate(t *testing.T) (entered <-chan struct{}, open func()) {
	t.Helper()
	serverGate.once.Do(func() {
		if err := classad.RegisterFunction("scheduleTestHold", 1, 1, func([]classad.Value) classad.Value {
			serverGate.mu.Lock()
			e, o := serverGate.entered, serverGate.open
			serverGate.entered = nil // only the first caller waits
			serverGate.mu.Unlock()
			if e != nil {
				close(e)
				<-o
			}
			return classad.NewBoolValue(true)
		}); err != nil {
			t.Fatal(err)
		}
	})
	e, o := make(chan struct{}), make(chan struct{})
	serverGate.mu.Lock()
	serverGate.entered, serverGate.open = e, o
	serverGate.mu.Unlock()
	var once sync.Once
	opener := func() { once.Do(func() { close(o) }) }
	t.Cleanup(opener)
	return e, opener
}

// A cancelled run holds its target until the SERVER has finished, not until the client gave
// up: the server-side INSERT ... SELECT over an archive does not stop when the client cancels,
// and its write lands afterwards. Driven through the real loopback runner.
func TestCancelledRunHoldsTargetUntilServerFinishes(t *testing.T) {
	f := newFixture(t)
	arch, err := f.cat.CreateArchiveTable("hist", db.ArchiveConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		a := classad.New()
		a.InsertAttrString("Owner", []string{"alice", "bob"}[i%2])
		if err := arch.Append(a); err != nil {
			t.Fatal(err)
		}
	}
	tgt, _ := f.cat.CreateTable("byowner")
	_ = tgt.SetPrimaryKey([]string{"Owner"})
	stmt := `INSERT INTO byowner SELECT Owner, COUNT(*) AS N FROM hist WHERE scheduleTestHold(Owner) GROUP BY Owner`
	f.mustCreate("held", "1h", stmt)

	entered, open := armServerGate(t)
	f.sched.Tick(t0)
	select {
	case <-entered: // the server is inside the reduce
	case <-time.After(20 * time.Second):
		t.Fatal("the run never reached the server-side reduce")
	}
	if _, err := f.sched.Drop("held"); err != nil {
		t.Fatal(err)
	}
	// Whatever the client does with the cancel, the server is still holding the reduce, so
	// the target must still be held.
	if _, err := f.create("again", "1h", stmt); err == nil || !strings.Contains(err.Error(), "still finishing") {
		t.Fatalf("CREATE on the target while the server-side write is pending: %v", err)
	}
	open()
	f.sched.Wait()
	if n := f.rowCount("byowner"); n != 2 {
		t.Fatalf("the cancelled run's server-side write: %d rows, want 2 (it is not stoppable)", n)
	}
	f.mustCreate("again", "1h", stmt)
}

// The runner refuses anything but INSERT ... SELECT on its own, whatever it is handed.
func TestLoopbackRunnerRunsOnlyInsertSelect(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	run := LoopbackRunner(f.server(), dbrpc.ServeOptions{})
	before := f.rowCount("jobs")
	for _, text := range []string{`DELETE FROM jobs`, `UPDATE jobs SET Owner = "x"`,
		`INSERT INTO daily (Day, Owner) VALUES (9, 'z')`} {
		st, err := repl.Parse(text)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := run(context.Background(), Definition{Name: "x", Dialect: "classad"}, st); err == nil {
			t.Errorf("the runner executed %q", text)
		}
	}
	if got := f.rowCount("jobs"); got != before {
		t.Fatalf("jobs went from %d to %d rows", before, got)
	}
	if got := f.rowCount("daily"); got != 0 {
		t.Fatalf("daily has %d rows", got)
	}
	if _, err := run(context.Background(), Definition{Name: "x"}, nil); err == nil {
		t.Error("the runner accepted a nil statement")
	}
}

// runHeldOverJobs starts a run over the mutable jobs table through the real loopback runner, and
// returns once its server side is held inside the reduce by scheduleTestHold.
func runHeldOverJobs(t *testing.T) (f *fixture, open func()) {
	t.Helper()
	f = newFixture(t)
	f.sched.cfg.Run = LoopbackRunner(f.server(), dbrpc.ServeOptions{})
	f.mustCreate("held", "1h", `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Jobs FROM jobs
		WHERE scheduleTestHold(Owner) GROUP BY Day, Owner`)
	entered, open := armServerGate(t)
	f.sched.Tick(t0)
	select {
	case <-entered:
	case <-time.After(20 * time.Second):
		t.Fatal("the run never reached the server-side reduce")
	}
	return f, open
}

// Close does not wait out a run whose server-side work stops when its connection does -- a
// reduce over a mutable table or a view. The run is resumed at the next start, not counted as a
// failure.
func TestCloseDoesNotWaitOutAMutableReduce(t *testing.T) {
	f, open := runHeldOverJobs(t)
	closed := make(chan struct{})
	go func() {
		f.sched.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second): // a guard against hanging, not timing logic
		open()
		<-closed
		t.Fatal("Close waited for a run over a mutable table, which the server's own shutdown would have stopped")
	}
	open()
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	row, _ := tbl.LookupClassAd(Key("held"))
	resume, _ := row.EvaluateAttrBool(AttrResume)
	fails, _ := row.EvaluateAttrInt(AttrFailures)
	if !resume || fails != 0 {
		t.Fatalf("after Close: ResumeAtStart=%v Failures=%d; want a resume, no failure", resume, fails)
	}
}

// A run whose runner returns the moment the shutdown context is done -- as LoopbackRunner does
// for a reduce over a mutable table -- is resumed, not failed, however soon after that the
// scheduler records it. Cancelling the shutdown context closes its Done before it cancels its
// children, a run's own context among them; each runner hangs many more children on it, so
// the runs finish while Close is still cancelling.
func TestCloseResumesRunsThatReturnOnShutdown(t *testing.T) {
	const n, children = 4, 5000
	f := newFixture(t)
	for i := range n {
		tgt, err := f.cat.CreateTable(fmt.Sprintf("daily%d", i))
		if err != nil {
			t.Fatal(err)
		}
		if err := tgt.SetPrimaryKey([]string{"Day", "Owner"}); err != nil {
			t.Fatal(err)
		}
		f.mustCreate(fmt.Sprintf("s%d", i), "1h", fmt.Sprintf(
			`INSERT INTO daily%d SELECT Day, Owner, COUNT(*) AS Jobs FROM jobs GROUP BY Day, Owner`, i))
	}
	var (
		started sync.WaitGroup
		mu      sync.Mutex
		cancels []context.CancelFunc
	)
	started.Add(n)
	f.sched.cfg.Run = func(ctx context.Context, _ Definition, _ *repl.Statement) (int, error) {
		sd := ShutdownContext(ctx)
		mine := make([]context.CancelFunc, 0, children)
		for range children {
			_, cancel := context.WithCancel(sd)
			mine = append(mine, cancel)
		}
		// Released after Close: a cancel here would wait for the parent's lock, which its
		// cancellation holds until every child is cancelled.
		mu.Lock()
		cancels = append(cancels, mine...)
		mu.Unlock()
		started.Done()
		<-sd.Done()
		return 0, sd.Err()
	}
	f.sched.Tick(t0)
	started.Wait()
	f.sched.Close()
	for _, cancel := range cancels {
		cancel()
	}
	tbl, _ := f.cat.Table(repl.ScheduleTable)
	for i := range n {
		row, _ := tbl.LookupClassAd(Key(fmt.Sprintf("s%d", i)))
		resume, _ := row.EvaluateAttrBool(AttrResume)
		fails, _ := row.EvaluateAttrInt(AttrFailures)
		if !resume || fails != 0 {
			t.Errorf("s%d after Close: ResumeAtStart=%v Failures=%d; want a resume, no failure", i, resume, fails)
		}
	}
}

// A mutable table whose name differs from an archive's only in case is a mutable table: Close
// does not wait out a run over it.
func TestCloseDoesNotWaitOutAReduceOverACaseVariantOfAnArchive(t *testing.T) {
	f := newFixture(t)
	if _, err := f.cat.CreateArchiveTable("hist", db.ArchiveConfig{}); err != nil {
		t.Fatal(err)
	}
	src, err := f.cat.CreateTable("Hist")
	if err != nil {
		t.Fatal(err)
	}
	put(t, src, "1.0", "alice", 1, 100)
	f.sched.cfg.Run = LoopbackRunner(f.server(), dbrpc.ServeOptions{})
	f.mustCreate("held", "1h", `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Jobs FROM Hist
		WHERE scheduleTestHold(Owner) GROUP BY Day, Owner`)
	entered, open := armServerGate(t)
	f.sched.Tick(t0)
	select {
	case <-entered:
	case <-time.After(20 * time.Second):
		t.Fatal("the run never reached the server-side reduce")
	}
	closed := make(chan struct{})
	go func() {
		f.sched.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second): // a guard against hanging, not timing logic
		open()
		<-closed
		t.Fatal("Close waited for a run over the mutable table Hist as though it were the archive hist")
	}
	open()
}

// DROP is not shutdown: a run over a mutable table still finishes on the server, so its target
// stays held until it has.
func TestDropHoldsMutableTargetUntilServerFinishes(t *testing.T) {
	f, open := runHeldOverJobs(t)
	if _, err := f.sched.Drop("held"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.create("again", "1h", rollup); err == nil || !strings.Contains(err.Error(), "still finishing") {
		t.Fatalf("CREATE on the target while the server-side run is pending: %v", err)
	}
	open()
	f.sched.Wait()
	f.mustCreate("again", "1h", rollup)
}

// Nothing a client can write into a table named schedules makes the scheduler adopt it: the
// adoption record lives outside that table, in one the daemon owns from start-up. Here a WRITE
// session tries to write the very row the scheduler itself once used as its marker (a system
// key), which the server refuses, and then writes rows that look like schedules; neither
// CREATE's re-check nor a restart adopts them.
func TestClientWrittenMarkerIsNotTrusted(t *testing.T) {
	f := newFixture(t)
	if _, err := f.cat.CreateTable(repl.ScheduleTable); err != nil {
		t.Fatal(err)
	}
	srv := f.server() // closed before the catalog, at the restart below and at teardown
	cp, sp := net.Pipe()
	go func() { _ = srv.ServeConnOpts(dbrpc.NewStreamConn(sp), dbrpc.ServeOptions{}) }() // WRITE
	cl := dbrpc.NewClient(dbrpc.NewStreamConn(cp))
	defer func() { _ = cl.Close() }()
	ctx := context.Background()
	tx, err := cl.BeginTable(ctx, repl.ScheduleTable)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.NewClassAd(ctx, db.SystemKey("htcondordb-schedules"), "ScheduleFormat = 1"); !errors.Is(err, dbrpc.ErrSystemKey) {
		t.Fatalf("writing the scheduler's system-key marker: got %v, want %v", err, dbrpc.ErrSystemKey)
	}
	if err := tx.Abort(ctx); err != nil {
		t.Fatal(err)
	}
	if tx, err = cl.BeginTable(ctx, repl.ScheduleTable); err != nil {
		t.Fatal(err)
	}
	row := fmt.Sprintf("ScheduleFormat = 1\nName = \"forged\"\nEvery = 3600\nStatement = %q\nTarget = \"daily\"\nSource = \"jobs\"\nCreatedBy = \"admin@pool\"", rollup)
	if err := tx.NewClassAd(ctx, "forged", row); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	if reason := f.sched.Adoptable(); reason == "" {
		t.Fatal("a table a client wrote is adoptable")
	}
	if _, err := f.create("daily_rollup", "1h", rollup); err == nil {
		t.Fatal("CREATE's re-check adopted a table a client wrote")
	}
	f.close()
	f.open()
	f.tick(0)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("after a restart the forged row ran (%d runs)", n)
	}
}
