package scheddsync

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

// bigTail is a running job's last commits followed by enough padding to put the unread
// remainder of the log over the 1 MiB drain floor.
func bigTail(at int64) string {
	return starterUpdate(at, 570, 30, 1024, 1048576) + terminalCommit() +
		"105\n103 1.0 Pad \"" + strings.Repeat("x", 3<<19) + "\"\n106\n"
}

// A compaction that leaves more unread in the replaced log than the drain limit allows: the
// tailer reconciles from the new log without reading the saved copy, and counts what it skipped.
// With a limit high enough, the same remainder is read and sampled.
func TestJobSyncCompactionSkipsALargeDrain(t *testing.T) {
	for _, tc := range []struct {
		name    string
		percent int
		drained bool
	}{
		{"default", 0, false},
		{"raised", 1 << 30, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pinClock(t, base-1)
			dir := t.TempDir()
			logPath := filepath.Join(dir, "job_queue.log")
			writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
			arch, cleanup := newMetricsArchive(t)
			t.Cleanup(cleanup)
			s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath,
				DrainMaxPercent: tc.percent, Metrics: JobMetricsConfig{Archive: arch}})
			ctx := context.Background()
			if err := s.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			tail := bigTail(base + 300)
			appendFile(t, logPath, tail)
			compactLog(t, logPath, 1, true, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 4\n106\n")
			if err := s.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			st := s.Status()
			if got := hasTerminal(t, s); got != tc.drained {
				t.Fatalf("terminal commit sampled = %v, want %v", got, tc.drained)
			}
			wantUnsampled := int64(len(tail))
			if tc.drained {
				wantUnsampled = 0
			}
			if st.Metrics.UnsampledBytes != wantUnsampled || st.Metrics.UnsampledUnknown != 0 {
				t.Fatalf("UnsampledBytes=%d UnsampledUnknown=%d, want %d/0",
					st.Metrics.UnsampledBytes, st.Metrics.UnsampledUnknown, wantUnsampled)
			}
			if st.Reconciles != 1 || jobStatusOf(t, s) != 4 {
				t.Fatalf("reconciles=%d JobStatus=%d, want 1/4", st.Reconciles, jobStatusOf(t, s))
			}
			if !st.CaughtUp {
				t.Fatal("not caught up after the reconcile")
			}
		})
	}
}

// Compacted while the daemon was down, with more unread in the saved copy than the drain limit
// allows: the restart reconciles from the new log without reading the copy.
func TestJobSyncRestoreSkipsALargeDrain(t *testing.T) {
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

	tail := bigTail(base + 600)
	appendFile(t, logPath, tail)
	compactLog(t, logPath, 1, true, "105\n101 1.0 Job Machine\n103 1.0 JobStatus 2\n106\n")

	second := NewJobSync(d, JobSyncConfig{Filename: logPath, Store: store, Metrics: JobMetricsConfig{Archive: arch}})
	if err := second.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(samples(t, arch)); got != before {
		t.Fatalf("%d samples after the restart, want %d: the saved copy was read", got, before)
	}
	st := second.Status()
	if st.Metrics.UnsampledBytes != int64(len(tail)) || st.Metrics.UnsampledUnknown != 0 {
		t.Fatalf("UnsampledBytes=%d UnsampledUnknown=%d, want %d/0",
			st.Metrics.UnsampledBytes, st.Metrics.UnsampledUnknown, len(tail))
	}
	if st.Reconciles != 1 || jobStatusOf(t, second) != 2 {
		t.Fatalf("reconciles=%d JobStatus=%d, want 1/2", st.Reconciles, jobStatusOf(t, second))
	}
}
