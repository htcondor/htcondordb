package scheddsync

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
)

func TestConflictBackoff(t *testing.T) {
	want := []time.Duration{0, 0, time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second,
		16 * time.Second, 30 * time.Second, 30 * time.Second}
	for n, w := range want {
		if got := conflictBackoff(n); got != w {
			t.Errorf("conflictBackoff(%d) = %v, want %v", n, got, w)
		}
	}
	if got := conflictBackoff(1000); got != conflictBackoffMax {
		t.Errorf("conflictBackoff(1000) = %v, want %v", got, conflictBackoffMax)
	}
}

// conflictFixture is a JobSync over a log holding job 1.0 (JobStatus 1), synced and checkpointed,
// with an update to JobStatus 2 appended and not yet read. While *active, every commit the tailer
// makes loses to an interloper that writes back the job as it was before the update -- what a
// second writer holding an older copy of the record does -- and reports the conflict.
type conflictFixture struct {
	s       *JobSync
	target  *db.DB
	logPath string
	clock   *time.Time
	active  *bool
	start   time.Time
	// reconciles is how many reconciles the setup ran (the first poll, with no saved position,
	// loads the log by one).
	reconciles int64
}

func newConflictFixture(t *testing.T) *conflictFixture {
	t.Helper()
	clock := time.Unix(base, 0)
	realNow := nowFn
	t.Cleanup(func() { nowFn = realNow })
	nowFn = func() time.Time { return clock }

	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "105\n101 1.0 Job Machine\n103 1.0 ProcId 0\n103 1.0 Owner \"alice\"\n103 1.0 JobStatus 1\n106\n")
	target, err := db.Open("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	s := NewJobSync(target, JobSyncConfig{Filename: logPath, Store: &FileStore{Path: filepath.Join(dir, "jobs.pos")}})
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.persistedOffset == 0 {
		t.Fatal("no durable position after the first poll; the rewind target would be the log start")
	}
	stale := func() *classad.ClassAd {
		ad := classad.New()
		ad.InsertAttrString(KeyAttr, "1.0")
		ad.InsertAttr("ProcId", 0)
		ad.InsertAttrString("Owner", "alice")
		ad.InsertAttr("JobStatus", 1)
		return ad
	}

	active := true
	prev := commitErrorHook
	t.Cleanup(func() { commitErrorHook = prev })
	commitErrorHook = func(err error, _ int) error {
		if !active {
			return err
		}
		tx := target.Begin()
		tx.NewClassAd("1.0", stale())
		if cerr := tx.Commit(); cerr != nil {
			t.Errorf("interloper commit: %v", cerr)
		}
		return &db.ConflictError{Keys: []string{"1.0"}}
	}
	appendFile(t, logPath, "105\n103 1.0 JobStatus 2\n106\n")
	return &conflictFixture{s: s, target: target, logPath: logPath, clock: &clock, active: &active, start: clock,
		reconciles: s.mReconciles.Load()}
}

func (f *conflictFixture) jobStatus(t *testing.T) int64 {
	t.Helper()
	ad, ok := f.target.LookupClassAd("1.0")
	if !ok {
		t.Fatal("job 1.0 missing")
	}
	v, _ := ad.EvaluateAttrInt("JobStatus")
	return v
}

// escalations is how many reconciles ran since the setup.
func (f *conflictFixture) escalations() int64 { return f.s.mReconciles.Load() - f.reconciles }

// retry moves the clock to the pending retry and polls.
func (f *conflictFixture) retry(t *testing.T) {
	t.Helper()
	if f.s.conflictRetryAt.IsZero() {
		t.Fatal("no retry pending")
	}
	*f.clock = f.s.conflictRetryAt
	if err := f.s.Poll(context.Background()); err != nil {
		t.Fatalf("poll: %v", err)
	}
}

// A burst of conflicts shorter than the escalation window backs off and does not rebuild the
// mirror, even past the count threshold; once the other writer stops, the next retry applies the
// update and ends the streak. While the retry waits, the tailer reads nothing.
func TestJobSyncCommitConflictBurstBacksOffWithoutEscalating(t *testing.T) {
	f := newConflictFixture(t)
	s := f.s
	ctx := context.Background()
	durable := s.persistedOffset

	// The first conflict is re-applied at once, in the same poll; that conflicts too, and the
	// retry after it waits.
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if got := s.mConflicts.Load(); got != 2 {
		t.Fatalf("mConflicts = %d after the first poll, want 2 (the conflict and its immediate re-apply)", got)
	}
	if got, want := s.conflictRetryAt, f.start.Add(conflictBackoffMin); !got.Equal(want) {
		t.Fatalf("retry at %v, want %v", got, want)
	}
	if got := s.Status().CommitConflicts; got != 2 {
		t.Fatalf("Status().CommitConflicts = %d, want 2", got)
	}

	// Before the retry is due, a poll reads nothing.
	*f.clock = f.start.Add(conflictBackoffMin / 2)
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if got := s.mConflicts.Load(); got != 2 {
		t.Fatalf("a poll during the backoff re-applied: mConflicts = %d, want 2", got)
	}
	if got := s.parser.GetNextOffset(); got != durable {
		t.Fatalf("read position %d during the backoff, want the durable offset %d", got, durable)
	}

	// Retries continue, each later than the last, for most of the window.
	prevDelay := time.Duration(0)
	for s.conflictRetryAt.Sub(f.start) < conflictEscalateAfter-time.Minute {
		at := *f.clock
		f.retry(t)
		if delay := s.conflictRetryAt.Sub(*f.clock); delay < prevDelay || delay > conflictBackoffMax {
			t.Fatalf("backoff %v after %v (at %v)", delay, prevDelay, at.Sub(f.start))
		} else {
			prevDelay = delay
		}
		if got := f.escalations(); got != 0 {
			t.Fatalf("escalated to a reconcile %v into the streak, after %d conflicts", f.clock.Sub(f.start), s.conflictRuns)
		}
		if got := s.parser.GetNextOffset(); got != durable {
			t.Fatalf("read position %d after a conflicted retry, want the durable offset %d", got, durable)
		}
	}
	if s.conflictRuns < conflictEscalateRuns {
		t.Fatalf("the burst reached only %d conflicts; it must pass the count threshold (%d) to show the window decides",
			s.conflictRuns, conflictEscalateRuns)
	}
	if got := f.jobStatus(t); got != 1 {
		t.Fatalf("JobStatus = %d while the other writer wins, want 1", got)
	}

	// The other writer stops: the next retry applies the update.
	*f.active = false
	f.retry(t)
	if got := f.jobStatus(t); got != 2 {
		t.Fatalf("JobStatus = %d after the other writer stopped, want 2", got)
	}
	if s.conflictRuns != 0 || !s.conflictRetryAt.IsZero() {
		t.Fatalf("streak still open after a clean pass: runs=%d retryAt=%v", s.conflictRuns, s.conflictRetryAt)
	}
	st := s.Status()
	if st.Reconciles != f.reconciles || st.ConflictReconciles != 0 {
		t.Fatalf("Reconciles = %d, ConflictReconciles = %d, want %d and 0", st.Reconciles, st.ConflictReconciles, f.reconciles)
	}
	if st.CommitConflicts != s.mConflicts.Load() || st.CommitConflicts < conflictEscalateRuns {
		t.Fatalf("Status().CommitConflicts = %d, want %d", st.CommitConflicts, s.mConflicts.Load())
	}
	if !st.CaughtUp {
		t.Fatalf("not caught up after the recovery: offset %d, lag %d", st.Offset, st.LagBytes)
	}
}

// Conflicts that persist at one offset past both the window and the count escalate to a full
// reconcile, once, and not before.
func TestJobSyncCommitConflictEscalatesToReconcile(t *testing.T) {
	f := newConflictFixture(t)
	s := f.s
	if err := s.Poll(context.Background()); err != nil {
		t.Fatalf("poll: %v", err)
	}
	for i := 0; f.escalations() == 0; i++ {
		// The policy escalates within about 15 conflicts; a streak this long never will.
		if i >= 1000 {
			t.Fatalf("no reconcile after %d conflicts (runs=%d)", i, s.conflictRuns)
		}
		runs, lasted := s.conflictRuns, f.s.conflictRetryAt.Sub(f.start)
		if lasted >= conflictEscalateAfter && runs+1 >= conflictEscalateRuns {
			f.retry(t) // this one escalates
			break
		}
		f.retry(t)
		if got := f.escalations(); got != 0 {
			t.Fatalf("escalated %v into the streak after %d conflicts", lasted, runs+1)
		}
	}
	if got := f.escalations(); got != 1 {
		t.Fatalf("%d reconciles since the setup, want 1", got)
	}
	if lasted := f.clock.Sub(f.start); lasted < conflictEscalateAfter {
		t.Fatalf("escalated after %v, before the %v window", lasted, conflictEscalateAfter)
	}
	st := s.Status()
	if st.ConflictReconciles != 1 || st.Reconciles != f.reconciles+1 {
		t.Fatalf("ConflictReconciles = %d, Reconciles = %d, want 1 and %d", st.ConflictReconciles, st.Reconciles, f.reconciles+1)
	}
	if st.CommitConflicts < conflictEscalateRuns {
		t.Fatalf("CommitConflicts = %d, want at least %d", st.CommitConflicts, conflictEscalateRuns)
	}
	if s.conflictRuns != 0 || !s.conflictRetryAt.IsZero() {
		t.Fatalf("streak still open after the reconcile: runs=%d retryAt=%v", s.conflictRuns, s.conflictRetryAt)
	}
	// The reconcile writes through its own transactions, so it applied the update.
	if got := f.jobStatus(t); got != 2 {
		t.Fatalf("JobStatus = %d after the reconcile, want 2", got)
	}
}

// Two conflicts at one offset far apart in time are not a persistent writer: the window alone
// does not escalate.
func TestJobSyncCommitConflictSparseDoesNotEscalate(t *testing.T) {
	f := newConflictFixture(t)
	s := f.s
	ctx := context.Background()
	conflict := &db.ConflictError{Keys: []string{"1.0"}}
	for i := 1; i < conflictEscalateRuns; i++ {
		if _, err := s.handleCommitConflict(ctx, conflict, logHead{}); err != nil {
			t.Fatalf("conflict %d: %v", i, err)
		}
		*f.clock = f.clock.Add(conflictEscalateAfter)
	}
	if got := f.escalations(); got != 0 {
		t.Fatalf("%d conflicts over %v escalated", conflictEscalateRuns-1, f.clock.Sub(f.start))
	}
	if _, err := s.handleCommitConflict(ctx, conflict, logHead{}); err != nil {
		t.Fatalf("conflict %d: %v", conflictEscalateRuns, err)
	}
	if got := f.escalations(); got != 1 {
		t.Fatalf("%d reconciles after %d conflicts over %v, want 1", got, conflictEscalateRuns, f.clock.Sub(f.start))
	}
}

// compactionFixture is a JobSync over a log holding jobs 1.0 (JobStatus 1) and 2.0, synced and
// checkpointed, with an update of 1.0 to JobStatus 2 and the removal of 2.0 appended and not yet
// read. compacted is the log the schedd writes when it compacts that one: 1.0 running, 2.0 gone,
// and a job 3.0 submitted since. Each test sets commitErrorHook itself.
type compactionFixture struct {
	s         *JobSync
	target    *db.DB
	logPath   string
	store     *FileStore
	clock     *time.Time
	compacted string
	// reconciles is how many reconciles the setup ran.
	reconciles int64
}

const (
	compactionJobs = "105\n101 1.0 Job Machine\n103 1.0 ProcId 0\n103 1.0 Owner \"alice\"\n103 1.0 JobStatus 1\n" +
		"101 2.0 Job Machine\n103 2.0 ProcId 0\n103 2.0 Owner \"bob\"\n106\n"
	compactionAppend    = "105\n103 1.0 JobStatus 2\n102 2.0\n106\n"
	compactionCompacted = "105\n101 1.0 Job Machine\n103 1.0 ProcId 0\n103 1.0 Owner \"alice\"\n103 1.0 JobStatus 2\n" +
		"101 3.0 Job Machine\n103 3.0 ProcId 0\n103 3.0 Owner \"carol\"\n106\n"
)

// newCompactionFixture builds the fixture. With header, an op-107 line leads the log, and the
// compacted log carries the next sequence number.
func newCompactionFixture(t *testing.T, header bool) *compactionFixture {
	t.Helper()
	clock := time.Unix(base, 0)
	realNow := nowFn
	t.Cleanup(func() { nowFn = realNow })
	nowFn = func() time.Time { return clock }
	prev := commitErrorHook
	t.Cleanup(func() { commitErrorHook = prev })

	initial, compacted := compactionJobs, compactionCompacted
	if header {
		initial = "107 1 CreationTimestamp 1000\n" + initial
		compacted = "107 2 CreationTimestamp 1000\n" + compacted
	}
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, initial)
	target, err := db.Open("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = target.Close() })
	store := &FileStore{Path: filepath.Join(dir, "jobs.pos")}
	s := NewJobSync(target, JobSyncConfig{Filename: logPath, Store: store})
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.persistedOffset == 0 {
		t.Fatal("no durable position after the first poll")
	}
	appendFile(t, logPath, compactionAppend)
	return &compactionFixture{s: s, target: target, logPath: logPath, store: store, clock: &clock,
		compacted: compacted, reconciles: s.mReconciles.Load()}
}

func (f *compactionFixture) escalations() int64 { return f.s.mReconciles.Load() - f.reconciles }

// jobStatus is job key's JobStatus in the mirror.
func (f *compactionFixture) jobStatus(t *testing.T, key string) int64 {
	t.Helper()
	ad, ok := f.target.LookupClassAd(key)
	if !ok {
		t.Fatalf("job %s missing", key)
	}
	v, _ := ad.EvaluateAttrInt("JobStatus")
	return v
}

// checkCompacted fails unless the mirror holds the compacted log's jobs.
func (f *compactionFixture) checkCompacted(t *testing.T) {
	t.Helper()
	if _, ok := f.target.LookupClassAd("2.0"); ok {
		t.Error("job 2.0, removed before the compaction, is still in the mirror")
	}
	if _, ok := f.target.LookupClassAd("3.0"); !ok {
		t.Error("job 3.0, only in the compacted log, is missing from the mirror")
	}
	if got := f.jobStatus(t, "1.0"); got != 2 {
		t.Errorf("1.0 JobStatus = %d, want 2", got)
	}
}

// The log is replaced (a new inode, no 107 header) between the read and the first conflict. The
// immediate re-apply must not read the new file at the old offset; the next poll sees the
// rotation and rebuilds.
func TestJobSyncCommitConflictRotationSkipsImmediateRetry(t *testing.T) {
	f := newCompactionFixture(t, false)
	s := f.s
	ctx := context.Background()
	durable := s.persistedOffset
	fired := false
	commitErrorHook = func(err error, _ int) error {
		if fired {
			return err
		}
		fired = true
		renameOver(t, f.logPath, f.compacted)
		return &db.ConflictError{Keys: []string{"1.0"}}
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if got := s.mConflicts.Load(); got != 1 {
		t.Fatalf("mConflicts = %d, want 1", got)
	}
	if got := s.parser.GetNextOffset(); got != durable {
		t.Fatalf("read position %d after the conflict, want the durable offset %d", got, durable)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll after the rotation: %v", err)
	}
	if got := f.escalations(); got != 1 {
		t.Fatalf("%d reconciles after the rotation, want 1", got)
	}
	f.checkCompacted(t)
}

// The schedd compacts the log in place -- the same inode, a bumped 107 sequence -- between the
// read and the first conflict. The inode alone says the path names the file just read; the
// header says otherwise, so the conflict is not re-applied at the old offset in the new file, and
// the next poll rebuilds.
func TestJobSyncCommitConflictInPlaceCompactionSkipsImmediateRetry(t *testing.T) {
	f := newCompactionFixture(t, true)
	s := f.s
	ctx := context.Background()
	durable := s.persistedOffset
	// Long enough that the old offset falls inside it, so a re-apply there would read.
	compacted := f.compacted + "105\n103 3.0 Note \"" + strings.Repeat("x", int(durable)) + "\"\n106\n"
	before, err := statIdentity(f.logPath)
	if err != nil {
		t.Fatal(err)
	}
	fired := false
	commitErrorHook = func(err error, _ int) error {
		if fired {
			return err
		}
		fired = true
		if werr := os.WriteFile(f.logPath, []byte(compacted), 0o644); werr != nil {
			t.Error(werr)
		}
		return &db.ConflictError{Keys: []string{"1.0"}}
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if after, err := statIdentity(f.logPath); err != nil || !sameFileIdentity(before, after) {
		t.Fatalf("the rewrite did not keep the inode (err %v); the test needs it to", err)
	}
	if got := s.mConflicts.Load(); got != 1 {
		t.Fatalf("mConflicts = %d, want 1", got)
	}
	if got := s.parser.GetNextOffset(); got != durable {
		t.Fatalf("read position %d after the conflict, want the durable offset %d: the retry read the compacted file at the old offset",
			got, durable)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll after the compaction: %v", err)
	}
	if got := f.escalations(); got != 1 {
		t.Fatalf("%d reconciles after the compaction, want 1", got)
	}
	f.checkCompacted(t)
}

// The log is replaced while a conflict waits out its backoff. The rotation checks come before the
// backoff gate, so the next poll rebuilds without waiting, the rebuild ends the streak, and the
// tailer reads on from the new log at once.
func TestJobSyncCommitConflictRotationDuringBackoff(t *testing.T) {
	f := newCompactionFixture(t, false)
	s := f.s
	ctx := context.Background()
	active := true
	commitErrorHook = func(err error, _ int) error {
		if !active {
			return err
		}
		return &db.ConflictError{Keys: []string{"1.0"}}
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if s.conflictRetryAt.IsZero() || s.conflictRuns != 2 {
		t.Fatalf("no backoff after two conflicts: runs=%d retryAt=%v", s.conflictRuns, s.conflictRetryAt)
	}
	active = false
	renameOver(t, f.logPath, f.compacted)
	*f.clock = f.clock.Add(conflictBackoffMin / 2) // the retry is not due yet
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll during the backoff: %v", err)
	}
	if got := f.escalations(); got != 1 {
		t.Fatalf("%d reconciles after a rotation during the backoff, want 1", got)
	}
	if s.conflictRuns != 0 || !s.conflictRetryAt.IsZero() {
		t.Fatalf("streak still open after the reconcile: runs=%d retryAt=%v", s.conflictRuns, s.conflictRetryAt)
	}
	f.checkCompacted(t)
	appendFile(t, f.logPath, "105\n103 3.0 JobStatus 2\n106\n")
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll after the reconcile: %v", err)
	}
	if got := f.jobStatus(t, "3.0"); got != 2 {
		t.Fatalf("3.0 JobStatus = %d, want 2: the tailer still waited on the old backoff", got)
	}
}

// A shutdown during a backoff saves no position past the conflicted region, so a restart
// re-applies it, and Run returns promptly when cancelled while backing off.
func TestJobSyncCommitConflictShutdownDuringBackoff(t *testing.T) {
	f := newCompactionFixture(t, false)
	s := f.s
	active := true
	commitErrorHook = func(err error, _ int) error {
		if !active {
			return err
		}
		return &db.ConflictError{Keys: []string{"1.0"}}
	}
	durable := s.persistedOffset
	s.interval, s.idleMax = 5*time.Millisecond, 5*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }() // the clock is pinned, so the backoff never ends
	for deadline := time.Now().Add(5 * time.Second); s.mConflicts.Load() < 2; {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("Run reached %d conflicts, want 2", s.mConflicts.Load())
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // a few polls inside the backoff
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after a cancel during the backoff")
	}
	if got := s.mConflicts.Load(); got != 2 {
		t.Fatalf("mConflicts = %d, want 2: a poll during the backoff re-applied", got)
	}
	blob, ok, err := f.store.Load()
	if err != nil || !ok {
		t.Fatalf("load position: ok=%v err=%v", ok, err)
	}
	pos, err := decodeJobPosition(blob)
	if err != nil {
		t.Fatal(err)
	}
	if pos.Offset != durable {
		t.Fatalf("saved offset %d, want the durable offset from before the conflict, %d", pos.Offset, durable)
	}
	active = false
	s2 := restartJobSync(f.target, f.logPath, f.store)
	if err := s2.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.jobStatus(t, "1.0"); got != 2 {
		t.Errorf("1.0 JobStatus = %d after the restart, want 2", got)
	}
	if _, ok := f.target.LookupClassAd("2.0"); ok {
		t.Error("2.0 is still in the mirror: the restart lost the removal in the conflicted region")
	}
}

// One commit spans two tables: one conflicts and the other reports writes it could not apply.
// The conflict decides: the pass rewinds and is re-applied, whichever table commitAll reached
// first. Reporting the unapplied write instead would take the pass as progress and drop the
// conflicted table's writes. The tables are committed in map order, so the test runs several
// rounds to see both orders.
func TestJobSyncCommitConflictInOneTableWinsOverUnappliedInAnother(t *testing.T) {
	f := newConflictFixture(t)
	s := f.s
	*f.active = false
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil { // apply the fixture's update
		t.Fatalf("poll: %v", err)
	}
	t.Cleanup(func() { tableCommitHook = nil })
	for round := range 16 {
		conflictFired, unappliedFired := false, false
		tableCommitHook = func(table *db.DB, err error) error {
			switch {
			case table == s.clusters && !conflictFired:
				conflictFired = true
				return &db.ConflictError{Keys: []string{"2.-1"}}
			case table == s.target && !unappliedFired:
				unappliedFired = true
				return &db.UnappliedError{Keys: []string{"1.0"}, Reasons: []string{"test"}, Errs: []error{nil}}
			}
			return err
		}
		conflicts, unapplied := s.mConflicts.Load(), s.mUnapplied.Load()
		status := 10 + round
		appendFile(t, f.logPath, "105\n103 1.0 JobStatus "+strconv.Itoa(status)+"\n"+
			"101 2.-1 Job Machine\n103 2.-1 Round "+strconv.Itoa(round)+"\n106\n")
		if err := s.Poll(ctx); err != nil {
			t.Fatalf("round %d: poll: %v", round, err)
		}
		if !conflictFired || !unappliedFired {
			t.Fatalf("round %d: the pass did not commit to both tables", round)
		}
		if got := s.mConflicts.Load() - conflicts; got != 1 {
			t.Fatalf("round %d: %d conflicts counted, want 1", round, got)
		}
		if got := s.mUnapplied.Load() - unapplied; got != 0 {
			t.Fatalf("round %d: %d unapplied writes counted, want 0: the unapplied write hid the conflict", round, got)
		}
		if s.conflictRuns != 0 {
			t.Fatalf("round %d: streak open after the clean re-apply: runs=%d", round, s.conflictRuns)
		}
		if got := f.jobStatus(t); got != int64(status) {
			t.Fatalf("round %d: JobStatus = %d, want %d", round, got, status)
		}
	}
}
