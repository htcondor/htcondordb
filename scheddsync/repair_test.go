package scheddsync

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
)

// A key the store holds but cannot read refuses every patch, so the only write that brings it back
// is a whole one. These tests make a key unreadable at htcondordb's boundary -- the reconcile's
// lookup (unreadableHook) or the error a pass returns (applyErrorHook) -- since a record that really
// will not read back can only be made through a classad-internal seam.

// repairLog is a log whose proc 1.0 is written in three runs that are not contiguous, with a
// deleted attribute and a cluster ad to chain from: the shapes a whole rewrite has to get right.
const repairLog = "107 1 CreationTimestamp 1000\n" +
	"105 \n" +
	"101 01.-1 Job Machine\n103 01.-1 Owner \"alice\"\n103 01.-1 ClusterId 1\n" +
	"101 1.0 Job Machine\n103 1.0 ClusterId 1\n103 1.0 ProcId 0\n103 1.0 JobStatus 1\n103 1.0 HoldReason \"x\"\n" +
	"101 1.1 Job Machine\n103 1.1 ClusterId 1\n103 1.1 ProcId 1\n103 1.1 JobStatus 1\n" +
	"106 \n" +
	"105 \n103 1.0 JobStatus 2\n104 1.0 HoldReason\n103 1.1 JobStatus 2\n103 1.0 RemoteHost \"slot1@ep\"\n106 \n"

// freshMirror loads logPath into a new table from scratch: what the table should hold.
func freshMirror(t *testing.T, logPath string) *db.DB {
	t.Helper()
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := s.reconcileReload(context.Background(), "fresh load"); err != nil {
		t.Fatal(err)
	}
	return d
}

// adText renders an ad with its attributes sorted, for comparison.
func adText(ad *classad.ClassAd) string {
	names := ad.GetAttributes()
	slices.Sort(names)
	var b strings.Builder
	for _, n := range names {
		e, _ := ad.Lookup(n)
		fmt.Fprintf(&b, "%s = %s\n", n, e.String())
	}
	return b.String()
}

// assertMatches fails unless got holds exactly the keys and ads want does.
func assertMatches(t *testing.T, got, want *db.DB) {
	t.Helper()
	gk, wk := got.Keys(), want.Keys()
	slices.Sort(gk)
	slices.Sort(wk)
	if !slices.Equal(gk, wk) {
		t.Fatalf("keys = %v, want %v", gk, wk)
	}
	for _, k := range wk {
		g, ok := got.LookupClassAd(k)
		if !ok {
			t.Fatalf("%s does not read back", k)
		}
		w, _ := want.LookupClassAd(k)
		if gt, wt := adText(g), adText(w); gt != wt {
			t.Errorf("%s:\n got:\n%s want:\n%s", k, gt, wt)
		}
	}
}

func putAd(t *testing.T, d *db.DB, key string, attrs map[string]int64) {
	t.Helper()
	ad := classad.New()
	for n, v := range attrs {
		ad.InsertAttr(n, v)
	}
	if err := d.Put(key, ad); err != nil {
		t.Fatal(err)
	}
}

// TestReconcileRewritesUnreadableKeysWhole: a reconcile that cannot read a key the table holds
// writes it whole from every run of it in the log, so the table ends up matching the log; a key it
// cannot read that the log no longer has is deleted; and the whole thing is one log line.
func TestReconcileRewritesUnreadableKeysWhole(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, repairLog)
	want := freshMirror(t, logPath)

	var buf bytes.Buffer
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath,
		Logger: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	// The rows as a store that lost their records leaves them: what is there is wrong, and the
	// reconcile cannot read it. Stale and JobStatus 7 come from no run of the log, so a merge onto
	// the stored row rather than a whole write would show.
	putAd(t, d, "1.0", map[string]int64{"Stale": 1, "JobStatus": 7})
	putAd(t, d, "1.1", map[string]int64{"Stale": 1})
	putAd(t, d, "9.0", map[string]int64{"ClusterId": 9}) // not in the log
	unreadable := map[string]bool{"1.0": true, "1.1": true, "9.0": true}
	unreadableHook = func(table *db.DB, key string) bool { return table == d && unreadable[key] }
	t.Cleanup(func() { unreadableHook = nil })

	if err := s.reconcileReload(ctx, "test"); err != nil {
		t.Fatal(err)
	}

	assertMatches(t, d, want)
	if ad, _ := d.LookupClassAd("1.0"); ad != nil {
		if owner, _ := ad.EvaluateAttrString("Owner"); owner != "alice" {
			t.Errorf("1.0 Owner = %q: the rewritten proc was not chained to its cluster ad", owner)
		}
	}
	st := s.Status()
	if st.ReconcileLookupMiss != 2 {
		t.Errorf("ReconcileLookupMiss = %d, want 2", st.ReconcileLookupMiss)
	}
	if st.Repaired != 2 {
		t.Errorf("Repaired = %d, want 2", st.Repaired)
	}
	if n := strings.Count(buf.String(), "could not read"); n != 1 {
		t.Errorf("%d log lines about unreadable keys, want one summary:\n%s", n, buf.String())
	}
}

// TestReconcileDeletesUnreadableKeyDestroyedInLog: a key the reconcile cannot read that the log
// destroys is deleted, not rewritten from the runs before the destroy.
func TestReconcileDeletesUnreadableKeyDestroyedInLog(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, repairLog+"105 \n102 1.1\n106 \n")
	want := freshMirror(t, logPath)

	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	putAd(t, d, "1.1", map[string]int64{"Stale": 1})
	unreadableHook = func(table *db.DB, key string) bool { return table == d && key == "1.1" }
	t.Cleanup(func() { unreadableHook = nil })
	if err := s.reconcileReload(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	assertMatches(t, d, want)
	if _, ok := d.LookupClassAd("1.1"); ok {
		t.Error("1.1 was destroyed in the log but is still in the table")
	}
}

// unappliedOnce makes the next pass report keys as unapplied, the way Commit reports a patch to a
// key it cannot read, and then gets out of the way.
func unappliedOnce(t *testing.T, keys ...string) *int {
	t.Helper()
	calls := 0
	reasons := make([]string, len(keys))
	for i := range reasons {
		reasons[i] = "delta-no-base"
	}
	applyErrorHook = func(err error) error {
		calls++
		if calls > 1 {
			return err
		}
		return &db.UnappliedError{Keys: keys, Reasons: reasons, Errs: make([]error, len(keys))}
	}
	t.Cleanup(func() { applyErrorHook = nil })
	return &calls
}

// TestRefusedUpdateRepairsKeyWhole: on the incremental path, an update the store refuses for a key it
// cannot read is followed by a whole rewrite of that key from the log, so the key is not stuck.
func TestRefusedUpdateRepairsKeyWhole(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, repairLog)

	var buf bytes.Buffer
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath,
		Logger: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	// What the stored row holds is not the job any more.
	putAd(t, d, "1.0", map[string]int64{"CompletionDate": 5})

	appendFile(t, logPath, "105 \n103 1.0 JobStatus 4\n103 1.1 JobStatus 4\n106 \n")
	calls := unappliedOnce(t, "1.0")
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll: %v", err)
	}
	if *calls == 0 {
		t.Fatal("the pass never returned through the hook; nothing was refused")
	}

	assertMatches(t, d, freshMirror(t, logPath))
	if got := s.Status().Repaired; got != 1 {
		t.Errorf("Repaired = %d, want 1", got)
	}
	if len(s.repairs.keys) != 0 {
		t.Errorf("keys still queued after a repair that landed: %v", s.repairs.keys)
	}
	if n := strings.Count(buf.String(), "could not read"); n != 1 {
		t.Errorf("%d repair summary lines, want 1:\n%s", n, buf.String())
	}
}

// TestRefusedUpdateRepairIsPaced: the incremental repair reads the whole log, so a second refusal
// soon after the first waits rather than reading it again on the next poll -- and is repaired, up
// to the position the tailer has reached by then, once the wait is over.
func TestRefusedUpdateRepairIsPaced(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}

	appendFile(t, logPath, "105 \n103 1.0 JobStatus 4\n106 \n")
	unappliedOnce(t, "1.0")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Repaired; got != 1 {
		t.Fatalf("Repaired = %d after the first refusal, want 1", got)
	}

	putAd(t, d, "1.1", map[string]int64{"Stale": 1})
	appendFile(t, logPath, "105 \n103 1.1 JobStatus 4\n106 \n")
	unappliedOnce(t, "1.1")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Repaired; got != 1 {
		t.Errorf("Repaired = %d: the log was read again straight after the last repair", got)
	}
	if _, queued := s.repairs.keys["1.1"]; !queued {
		t.Fatal("the refused key was dropped instead of waiting for the next repair")
	}

	// Once the wait is over the next pass repairs it from the log as it then stands.
	s.repairs.nextAt = time.Time{}
	appendFile(t, logPath, "105 \n103 1.1 RemoteHost \"slot2@ep\"\n106 \n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Repaired; got != 2 {
		t.Errorf("Repaired = %d, want 2", got)
	}
	assertMatches(t, d, freshMirror(t, logPath))
}

// TestReconcileClearsQueuedRepairs: a reconcile reads every key, so keys the incremental path had
// queued or given up on are settled by it: the next pass reads the log for none of them, and a key
// given up on can be queued again. This holds whether or not the reconcile itself met an
// unreadable key.
func TestReconcileClearsQueuedRepairs(t *testing.T) {
	for _, withMiss := range []bool{false, true} {
		t.Run(fmt.Sprintf("reconcile_met_unreadable_key=%v", withMiss), func(t *testing.T) {
			logPath := filepath.Join(t.TempDir(), "job_queue.log")
			writeFile(t, logPath, repairLog)
			d := persistentDB(t)
			s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
			ctx := context.Background()
			if err := s.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			s.repairs.add([]string{"1.0"})
			s.repairs.abandoned = map[string]struct{}{"1.1": {}}
			if withMiss {
				putAd(t, d, "1.1", map[string]int64{"Stale": 1})
				unreadableHook = func(table *db.DB, key string) bool { return table == d && key == "1.1" }
				t.Cleanup(func() { unreadableHook = nil })
			}
			if err := s.reconcileReload(ctx, "test"); err != nil {
				t.Fatal(err)
			}
			unreadableHook = nil
			before := s.Status().Repaired

			// A pass after the reconcile: a key still queued would be read for and rewritten.
			appendFile(t, logPath, "105 \n103 1.1 JobStatus 4\n106 \n")
			if err := s.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			if got := s.Status().Repaired; got != before {
				t.Errorf("Repaired %d -> %d: a key queued before the reconcile was rewritten after it", before, got)
			}
			if len(s.repairs.keys) != 0 {
				t.Errorf("queued repairs survived a reconcile: %v", s.repairs.keys)
			}
			s.repairs.add([]string{"1.1"})
			if _, ok := s.repairs.keys["1.1"]; !ok {
				t.Error("a key given up on before the reconcile still cannot be queued after it")
			}
		})
	}
}

// TestTooDeepRefusalIsNotQueued: a write refused for a value nested too deeply names a key that
// reads fine. Rewriting it from the log would drop the same value again, at the cost of a read of
// the whole log, so it is not queued.
func TestTooDeepRefusalIsNotQueued(t *testing.T) {
	s := &JobSync{}
	s.queueUnreadable(&db.UnappliedError{
		Keys:    []string{"1.0", "2.0"},
		Reasons: []string{"too-deep: Deep", "delta-no-base"},
		Errs:    []error{fmt.Errorf("attribute Deep: %w", db.ErrTooDeep), nil},
	})
	if _, ok := s.repairs.keys["1.0"]; ok {
		t.Error("a too-deep refusal was queued for repair")
	}
	if _, ok := s.repairs.keys["2.0"]; !ok {
		t.Error("an unreadable key was not queued for repair")
	}
}

// TestRepairWaitsForReplacedLog: when the log at the path is no longer the file the tailer read,
// its position means nothing there, so nothing is written; the keys stay queued for the reconcile
// that the replacement brings.
func TestRepairWaitsForReplacedLog(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	putAd(t, d, "1.0", map[string]int64{"Stale": 1})
	// A new file at the path, as a compaction leaves it.
	tmp := filepath.Join(dir, "new")
	writeFile(t, tmp, repairLog)
	if err := os.Rename(tmp, logPath); err != nil {
		t.Fatal(err)
	}
	s.repairs.add([]string{"1.0"})
	s.repairUnreadable(context.Background())
	if got := s.Status().Repaired; got != 0 {
		t.Errorf("Repaired = %d from a log the tailer did not read", got)
	}
	if n, queued := s.repairs.keys["1.0"]; !queued {
		t.Error("the key was dropped rather than left for the reconcile")
	} else if n != 0 {
		t.Errorf("the key was charged %d reads for a log that was not read", n)
	}
}

// TestRepairedClusterChainsProcsCreatedWithoutIt: a proc created while its cluster ad could not be
// read was not chained to it. Rewriting the cluster ad whole has to chain those procs too, or they
// keep missing the cluster's attributes (Owner here) until the next reconcile.
func TestRepairedClusterChainsProcsCreatedWithoutIt(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	// The cluster ad does not read back: a proc created now finds no parent to chain from.
	if _, err := s.clusters.Delete("01.-1"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, "105 \n101 1.2 Job Machine\n103 1.2 ClusterId 1\n103 1.2 ProcId 2\n106 \n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if ad, _ := d.LookupClassAd("1.2"); ad != nil {
		if _, has := ad.Lookup("Owner"); has {
			t.Fatal("precondition: 1.2 was chained to a cluster ad that could not be read")
		}
	}

	appendFile(t, logPath, "105 \n103 01.-1 Cmd \"/bin/x\"\n106 \n")
	unappliedOnce(t, "01.-1")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	want := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := want.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	assertMatches(t, s.clusters, want.clusters)
	assertMatches(t, d, want.target)
}

// TestRepairWaitsForOpenTransaction: the repair builds each ad from the log up to the tailer's
// position, which inside an open transaction includes ops not yet committed. It waits for the
// transaction to end, then repairs from the committed state.
func TestRepairWaitsForOpenTransaction(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	putAd(t, d, "1.0", map[string]int64{"Stale": 1})
	appendFile(t, logPath, "105 \n103 1.0 JobStatus 9\n")
	unappliedOnce(t, "1.0")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if !s.explicit {
		t.Fatal("precondition: the pass did not end inside the transaction")
	}
	if got := s.Status().Repaired; got != 0 {
		t.Errorf("Repaired = %d: the key was rewritten inside an open transaction", got)
	}
	if ad, _ := d.LookupClassAd("1.0"); ad != nil {
		if v, ok := ad.EvaluateAttrInt("JobStatus"); ok && v == 9 {
			t.Error("an op from a transaction not yet committed reached the table")
		}
	}

	appendFile(t, logPath, "106 \n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Repaired; got != 1 {
		t.Errorf("Repaired = %d once the transaction committed, want 1", got)
	}
	assertMatches(t, d, tailerMirror(t, logPath))
}
