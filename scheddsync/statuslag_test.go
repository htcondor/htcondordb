package scheddsync

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// After a compaction and before the tailer has reconciled, the published offset belongs to the
// replaced file. Measured against the new one it must not read as caught up, whether the new
// file is shorter than the offset or not.
func TestJobSyncStatusAfterCompactionIsNotCaughtUp(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state string
	}{
		{"shorter", "105\n101 1.0 Job Machine\n106\n"},
		{"longer", "105\n101 1.0 Job Machine\n103 1.0 Pad \"" + strings.Repeat("x", 4096) + "\"\n106\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logPath := filepath.Join(dir, "job_queue.log")
			writeFile(t, logPath, "107 1 CreationTimestamp 1700000000\n"+submitted+spawned(1))
			s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath})
			if err := s.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			compactLog(t, logPath, 1, true, tc.state)
			s.publishStatus(false) // as any publish before the reconcile finishes does
			st := s.Status()
			fi, err := os.Stat(logPath)
			if err != nil {
				t.Fatal(err)
			}
			if st.CaughtUp || !st.Replaced || st.LagBytes != fi.Size() {
				t.Fatalf("published CaughtUp=%v Replaced=%v LagBytes=%d, want false/true/%d",
					st.CaughtUp, st.Replaced, st.LagBytes, fi.Size())
			}
			// What the collector ad and /metrics recompute from the snapshot.
			st.MeasureLag(fi)
			if !st.Replaced || st.LagBytes != fi.Size() {
				t.Fatalf("live Replaced=%v LagBytes=%d, want true/%d", st.Replaced, st.LagBytes, fi.Size())
			}
		})
	}
}
