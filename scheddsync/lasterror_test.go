package scheddsync

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// TestFailingSourcePublishesLastError: a source whose every read pass fails -- here an epoch
// history path that names a directory, which opens but cannot be read -- never sets LastSync, so
// from its status alone it looked exactly like a source that has not caught up yet. The pass's
// error must be published, and cleared by the first pass that succeeds.
func TestFailingSourcePublishesLastError(t *testing.T) {
	arch, cleanup := newArchive(t)
	defer cleanup()
	path := filepath.Join(t.TempDir(), "epoch_history")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	s := NewJobEpochSync(arch, HistorySyncConfig{Filename: path, DisableNotify: true})
	ctx := context.Background()

	for range 2 {
		if err := s.Poll(ctx); err == nil {
			t.Fatal("polling a directory succeeded")
		}
	}
	st := s.Status()
	if st.LastError == "" {
		t.Fatal("LastError empty after failing passes")
	}
	if !st.LastSync.IsZero() {
		t.Errorf("LastSync = %v after only failing passes, want zero", st.LastSync)
	}

	// The path becomes a readable epoch file: the next pass succeeds and the error clears.
	s.close()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")
	if err := s.Poll(ctx); err != nil {
		t.Fatalf("poll of a readable file: %v", err)
	}
	if st := s.Status(); st.LastError != "" || st.LastSync.IsZero() {
		t.Errorf("after a good pass: LastError = %q, LastSync = %v; want cleared and set", st.LastError, st.LastSync)
	}
}

// TestFailingJobQueuePublishesLastError: the same for the job_queue.log source.
func TestFailingJobQueuePublishesLastError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job_queue.log")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	d, err := db.Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	s := NewJobSync(d, JobSyncConfig{Filename: path})
	if err := s.Poll(context.Background()); err == nil {
		t.Skip("this platform reads a directory as an empty job_queue.log")
	}
	if st := s.Status(); st.LastError == "" {
		t.Error("LastError empty after a failing pass")
	}
}
