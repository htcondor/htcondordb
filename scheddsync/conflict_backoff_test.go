package scheddsync

import (
	"context"
	"path/filepath"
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
	s      *JobSync
	target *db.DB
	clock  *time.Time
	active *bool
	start  time.Time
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
	return &conflictFixture{s: s, target: target, clock: &clock, active: &active, start: clock,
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
	for f.escalations() == 0 {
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
		if _, err := s.handleCommitConflict(ctx, conflict); err != nil {
			t.Fatalf("conflict %d: %v", i, err)
		}
		*f.clock = f.clock.Add(conflictEscalateAfter)
	}
	if got := f.escalations(); got != 0 {
		t.Fatalf("%d conflicts over %v escalated", conflictEscalateRuns-1, f.clock.Sub(f.start))
	}
	if _, err := s.handleCommitConflict(ctx, conflict); err != nil {
		t.Fatalf("conflict %d: %v", conflictEscalateRuns, err)
	}
	if got := f.escalations(); got != 1 {
		t.Fatalf("%d reconciles after %d conflicts over %v, want 1", got, conflictEscalateRuns, f.clock.Sub(f.start))
	}
}
