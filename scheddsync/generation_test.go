package scheddsync

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// terminalCommit is a run's last shadow update: final counters and the exit status in one commit.
func terminalCommit() string {
	return fmt.Sprintf("105\n103 1.0 StatsLastUpdateTimeStarter %d\n103 1.0 RemoteUserCpu 1235.0\n"+
		"103 1.0 JobStatus 4\n103 1.0 ExitCode 0\n106\n", base+650)
}

// compactLog does what the schedd's TruncLog does: save the current log as <log>.<oldSeq> (a hard
// link) when keepCopy is set, then write the compacted state to <log>.tmp and rename it over.
func compactLog(t *testing.T, logPath string, oldSeq int64, keepCopy bool, state string) {
	t.Helper()
	if keepCopy {
		if err := os.Link(logPath, fmt.Sprintf("%s.%d", logPath, oldSeq)); err != nil {
			t.Fatal(err)
		}
	}
	tmp := logPath + ".tmp"
	writeFile(t, tmp, fmt.Sprintf("107 %d CreationTimestamp 1700000000\n", oldSeq+1)+state)
	if err := os.Rename(tmp, logPath); err != nil {
		t.Fatal(err)
	}
}

// compactedRunningJob is the state a compaction writes for the running job 1.0: every attribute
// as plain operations, outside any transaction, as WriteClassAdLogState writes them.
func compactedRunningJob(at int64, userCPU, sysCPU float64, memMB, blockRead int64) string {
	return fmt.Sprintf("101 1.0 Job Machine\n103 1.0 ClusterId 1\n103 1.0 ProcId 0\n103 1.0 Owner \"alice\"\n"+
		"103 1.0 JobStatus 2\n103 1.0 RequestMemory 2048\n103 1.0 RequestCpus 2\n103 1.0 RequestDisk 1048576\n"+
		"103 1.0 NumShadowStarts 1\n103 1.0 JobCurrentStartExecutingDate %d\n"+
		"103 1.0 StatsLastUpdateTimeStarter %d\n103 1.0 RemoteUserCpu %.1f\n103 1.0 RemoteSysCpu %.1f\n"+
		"103 1.0 MemoryUsage %d\n103 1.0 ResidentSetSize %d\n103 1.0 BlockReadBytes %d\n",
		base, at, userCPU, sysCPU, memMB, memMB*1024, blockRead)
}

func jobStatusOf(t *testing.T, s *JobSync) int64 {
	t.Helper()
	ad, ok := s.target.LookupClassAd("1.0")
	if !ok {
		t.Fatal("job 1.0 missing")
	}
	v, _ := ad.EvaluateAttrInt("JobStatus")
	return v
}

func hasTerminal(t *testing.T, s *JobSync) bool {
	t.Helper()
	for _, ad := range samples(t, s.metrics.archive) {
		if trig(t, ad) == "terminal" {
			return true
		}
	}
	return false
}

// An mtime that moved while the size did not is what the prober reads as a compaction. When the
// file holds the same bytes it is not one, and with sampling on (where a reconcile would cost
// samples) the tailer carries on without one.
func TestJobSyncMtimeOnlyChangeIsNotACompaction(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted)
	s, _ := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(logPath, later, later); err != nil {
		t.Fatal(err)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if n := s.Status().Reconciles; n != 0 {
		t.Fatalf("an mtime-only change caused %d reconciles, want 0", n)
	}
	// The tailer carries on appending from where it was.
	appendFile(t, logPath, "105\n103 1.0 JobStatus 2\n106\n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if v := jobStatusOf(t, s); v != 2 {
		t.Fatalf("JobStatus = %d after the append, want 2", v)
	}
	if n := s.Status().Reconciles; n != 0 {
		t.Fatalf("%d reconciles, want 0", n)
	}
}

// The content check must not hide a real in-place rewrite: same inode, same size, other bytes.
func TestJobSyncInPlaceRewriteStillReconciles(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 1\n106\n")
	s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(logPath, os.O_WRONLY, 0) // keeps the inode
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("105\n101 1.0 Job Machine\n103 1.0 JobStatus 5\n106\n"), 0); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(logPath, later, later); err != nil {
		t.Fatal(err)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if n := s.Status().Reconciles; n != 1 {
		t.Fatalf("an in-place rewrite caused %d reconciles, want 1", n)
	}
	if v := jobStatusOf(t, s); v != 5 {
		t.Fatalf("JobStatus = %d, want 5 from the rewritten log", v)
	}
}

// A compaction that lands before the tailer has read the last commits of the old log: the
// terminal commit is read from the schedd's saved copy, so it is sampled before the rebuild.
func TestJobSyncCompactionReadsTheSavedCopyFirst(t *testing.T) {
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	s, _ := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, starterUpdate(base+300, 570, 30, 1024, 1048576)+terminalCommit())
	compactLog(t, logPath, 1, true, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 4\n106\n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if !hasTerminal(t, s) {
		t.Fatal("the terminal commit the compaction replaced was not sampled")
	}
	if st := s.Status(); st.Reconciles != 1 || st.Metrics.UnsampledBytes != 0 || st.Metrics.UnsampledUnknown != 0 {
		t.Fatalf("reconciles=%d unsampled=%d unknown=%d, want 1/0/0",
			st.Reconciles, st.Metrics.UnsampledBytes, st.Metrics.UnsampledUnknown)
	}
	// The tailer follows the new log afterwards.
	appendFile(t, logPath, "105\n103 1.0 JobStatus 3\n106\n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if v := jobStatusOf(t, s); v != 3 {
		t.Fatalf("JobStatus = %d, want 3 from the new log", v)
	}
}

// With no saved copy, the commits the compaction replaced cannot be sampled; they are counted.
func TestJobSyncCompactionWithoutSavedCopyCountsUnsampled(t *testing.T) {
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	s, _ := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	tail := terminalCommit()
	appendFile(t, logPath, tail)
	compactLog(t, logPath, 1, false, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 4\n106\n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Metrics.UnsampledBytes; got != int64(len(tail)) {
		t.Fatalf("UnsampledBytes = %d, want %d (the unread terminal commit)", got, len(tail))
	}
}

// A reconcile of the same log (an operator resync here) applies the commits past the tailer's
// position without sampling them; they are counted.
func TestJobSyncReconcileCountsUnreadCommits(t *testing.T) {
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	s, _ := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	tail := terminalCommit()
	appendFile(t, logPath, tail)
	s.Resync()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.Status().Metrics.UnsampledBytes; got != int64(len(tail)) {
		t.Fatalf("UnsampledBytes = %d, want %d", got, len(tail))
	}
}

// Compacted while the daemon was down: the saved position points into the old log, and its
// remaining commits are read from the schedd's saved copy before the rebuild. (A terminal commit
// cannot be the example here: an endpoint needs the predecessor a restart loses.)
func TestJobSyncRestoreReadsTheSavedCopyFirst(t *testing.T) {
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	store := &FileStore{Path: filepath.Join(dir, "jobs.pos")}
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	ctx := context.Background()

	arch, cleanup := newMetricsArchive(t)
	t.Cleanup(cleanup)
	d := persistentDB(t)
	first := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
	// Two passes: the first read of a log saves its position before the generation is known.
	if err := first.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, starterUpdate(base+300, 570, 30, 1024, 1048576))
	if err := first.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	first.releaseGeneration()
	before := len(samples(t, arch))

	appendFile(t, logPath, starterUpdate(base+600, 1140, 60, 1536, 3145728))
	compactLog(t, logPath, 1, true, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 2\n106\n")

	second := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
	if err := second.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	got := samples(t, arch)
	if len(got) != before+1 {
		t.Fatalf("%d samples after the restart, want %d: the update written before the compaction was not sampled",
			len(got), before+1)
	}
	closeTo(t, num(t, got[len(got)-1], SampleTimeAttr), float64(base+600), "SampleTime")
	if n := second.Status().Metrics.UnsampledUnknown; n != 0 {
		t.Fatalf("UnsampledUnknown = %d, want 0", n)
	}
}

// Compacted while the daemon was down, with no saved copy: what went unread cannot be measured.
func TestJobSyncRestoreWithoutSavedCopyCountsUnknown(t *testing.T) {
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	store := &FileStore{Path: filepath.Join(dir, "jobs.pos")}
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	ctx := context.Background()
	arch, cleanup := newMetricsArchive(t)
	t.Cleanup(cleanup)
	d := persistentDB(t)
	first := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
	for _, extra := range []string{"", starterUpdate(base+300, 570, 30, 1024, 1048576)} {
		appendFile(t, logPath, extra)
		if err := first.Poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	first.releaseGeneration()
	compactLog(t, logPath, 1, false, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 2\n106\n")
	second := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
	if err := second.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if n := second.Status().Metrics.UnsampledUnknown; n != 1 {
		t.Fatalf("UnsampledUnknown = %d, want 1", n)
	}
}

// A reconcile that fails (here: the new log cannot be opened) is retried on the next poll. The
// replaced log was already read from its saved copy and sampled before the failed attempt; the
// retry must not read and sample it again.
func TestJobSyncFailedReconcileDoesNotResampleTheSavedCopy(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("mode 000 does not stop root reading the file")
	}
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	s, arch := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, starterUpdate(base+300, 570, 30, 1024, 1048576))
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, starterUpdate(base+600, 1140, 60, 1536, 3145728))
	compactLog(t, logPath, 1, true, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 2\n106\n")
	if err := os.Chmod(logPath, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Poll(ctx); err == nil {
		t.Fatal("the reconcile of an unreadable log succeeded")
	}
	drained := len(samples(t, arch))
	if err := os.Chmod(logPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(samples(t, arch)); got != drained {
		t.Fatalf("the retried reconcile wrote %d samples again from the replaced log", got-drained)
	}
	if s.Status().Reconciles < 1 {
		t.Fatal("no reconcile completed")
	}
}

// Down across two compactions: the generation between the saved position's and the current one
// is read from its saved copy too. With no copy of it, it is counted.
func TestJobSyncRestoreAcrossTwoCompactions(t *testing.T) {
	for _, keepMiddle := range []bool{true, false} {
		t.Run(fmt.Sprintf("middle copy kept=%v", keepMiddle), func(t *testing.T) {
			pinClock(t, base-1)
			dir := t.TempDir()
			logPath := filepath.Join(dir, "job_queue.log")
			store := &FileStore{Path: filepath.Join(dir, "jobs.pos")}
			writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
			ctx := context.Background()
			arch, cleanup := newMetricsArchive(t)
			t.Cleanup(cleanup)
			d := persistentDB(t)
			first := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
			for _, extra := range []string{"", starterUpdate(base+300, 570, 30, 1024, 1048576)} {
				appendFile(t, logPath, extra)
				if err := first.Poll(ctx); err != nil {
					t.Fatal(err)
				}
			}
			first.releaseGeneration()
			before := len(samples(t, arch))

			appendFile(t, logPath, starterUpdate(base+600, 1140, 60, 1536, 3145728))
			compactLog(t, logPath, 1, true, compactedRunningJob(base+600, 1140, 60, 1536, 3145728))
			appendFile(t, logPath, starterUpdate(base+900, 1710, 90, 2048, 4194304))
			compactLog(t, logPath, 2, keepMiddle, compactedRunningJob(base+900, 1710, 90, 2048, 4194304))

			second := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
			if err := second.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			got, st := len(samples(t, arch)), second.Status().Metrics
			if keepMiddle {
				if got != before+2 || st.UnsampledUnknown != 0 {
					t.Fatalf("samples %d -> %d, unknown %d; want both generations' updates sampled", before, got, st.UnsampledUnknown)
				}
				return
			}
			if got != before+1 || st.UnsampledUnknown != 1 {
				t.Fatalf("samples %d -> %d, unknown %d; want generation 1 sampled and generation 2 counted",
					before, got, st.UnsampledUnknown)
			}
		})
	}
}

// With sampling off the tailer behaves as before: a same-inode, same-size rewrite whose first and
// last bytes are unchanged is reconciled whenever the prober reports a compaction.
func TestJobSyncInPlaceRewriteWithSamplingOffReconciles(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	pad := "105\n103 1.0 Pad \"" + strings.Repeat("x", 80) + "\"\n106\n"
	mk := func(status string) string {
		return "105\n101 1.0 Job Machine\n103 1.0 Owner \"alice\"\n106\n" + pad +
			"105\n103 1.0 JobStatus " + status + "\n106\n" + pad
	}
	writeFile(t, logPath, mk("1"))
	s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(logPath, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte(mk("5")), 0); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(logPath, later, later); err != nil {
		t.Fatal(err)
	}
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if v := jobStatusOf(t, s); v != 5 {
		t.Fatalf("JobStatus = %d after the rewrite, want 5 (reconciles=%d)", v, s.Status().Reconciles)
	}
}

// The held descriptor is replaced, not accumulated, as the log is compacted again and again.
func TestJobSyncHeldFileDoesNotAccumulate(t *testing.T) {
	if _, err := os.ReadDir("/dev/fd"); err != nil {
		t.Skip(err)
	}
	openFDs := func() int { ents, _ := os.ReadDir("/dev/fd"); return len(ents) }
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	s, _ := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	start := openFDs()
	for i := int64(1); i <= 50; i++ {
		appendFile(t, logPath, starterUpdate(base+300*i, float64(570*i), 30, 1024, 1048576))
		compactLog(t, logPath, i, i%2 == 0, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 2\n106\n")
		_ = os.Remove(fmt.Sprintf("%s.%d", logPath, i-1))
		if err := s.Poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if end := openFDs(); end > start+1 {
		t.Fatalf("open descriptors grew from %d to %d over 50 compactions", start, end)
	}
}

// A job_queue.log.<seq> that is not a link to the file the tailer read, and belongs to another
// queue (a different creation timestamp, as a queue recreated from scratch has), is not read.
func TestJobSyncCopyFromAnotherQueueIsNotRead(t *testing.T) {
	pinClock(t, base-1)
	dir := t.TempDir()
	logPath := filepath.Join(dir, "job_queue.log")
	writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
	s, arch := newSampledSync(t, logPath, JobMetricsConfig{})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	tail := terminalCommit()
	appendFile(t, logPath, tail)
	compactLog(t, logPath, 1, false, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 4\n106\n")
	writeFile(t, logPath+".1", "107 1 CreationTimestamp 1600000000\n"+submitted+spawned(1)+tail)
	before := len(samples(t, arch))
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(samples(t, arch)); got != before {
		t.Fatalf("%d samples taken from another queue's log", got-before)
	}
	if got := s.Status().Metrics.UnsampledBytes; got != int64(len(tail)) {
		t.Fatalf("UnsampledBytes = %d, want %d", got, len(tail))
	}
}
