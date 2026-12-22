package scheddsync

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
)

// refuseWholeWrites makes every whole write of key come back unapplied, as a write the store cannot
// seal does, and returns how many writes of it were attempted. Each attempt follows a read of the log.
func refuseWholeWrites(t *testing.T, key string) *int {
	t.Helper()
	attempts := 0
	writeWholeCommitHook = func(keys []string, err error) error {
		for _, k := range keys {
			if k == key {
				attempts++
				return &db.UnappliedError{Keys: []string{key}, Reasons: []string{"seal-failed"}, Errs: []error{nil}}
			}
		}
		return err
	}
	t.Cleanup(func() { writeWholeCommitHook = nil })
	return &attempts
}

// TestRepairGivesUpAfterTwoReads: a key that can never be written whole gets two reads of the log,
// is logged once, and is not queued again by later refusals until a reconcile has run. Otherwise it
// would cost a read of the whole log every pacing period for as long as the daemon runs.
func TestRepairGivesUpAfterTwoReads(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	var buf bytes.Buffer
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath,
		Logger: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	attempts := refuseWholeWrites(t, "1.0")

	step := func(n int, refuse bool) {
		t.Helper()
		s.repairs.nextAt = time.Time{}
		appendFile(t, logPath, "105 \n103 1.1 JobStatus "+strconv.Itoa(4+n)+"\n106 \n")
		if refuse {
			unappliedOnce(t, "1.0")
		}
		if err := s.Poll(ctx); err != nil {
			t.Fatal(err)
		}
	}
	step(0, true)
	if *attempts != 1 {
		t.Fatalf("%d write attempts after the first refusal, want 1", *attempts)
	}
	if _, queued := s.repairs.keys["1.0"]; !queued {
		t.Fatal("the key left the queue after one failed read")
	}
	step(1, false)
	if *attempts != 2 {
		t.Fatalf("%d write attempts after the second read, want 2", *attempts)
	}
	if _, queued := s.repairs.keys["1.0"]; queued {
		t.Error("the key is still queued after two failed reads")
	}
	if n := strings.Count(buf.String(), "giving up"); n != 1 {
		t.Errorf("%d give-up lines, want 1:\n%s", n, buf.String())
	}

	// Refused again: not queued, so no further read.
	step(2, true)
	step(3, false)
	if *attempts != 2 {
		t.Errorf("%d write attempts: an abandoned key was read for again", *attempts)
	}
	if got := s.Status().Repaired; got != 0 {
		t.Errorf("Repaired = %d, want 0", got)
	}
}

// TestRepairDoesNotResurrectDestroyedKey: a queued key the log destroys before the repair reads it
// is not written back, and a key the tailer has already deleted is not counted as repaired.
func TestRepairDoesNotResurrectDestroyedKey(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	s.repairs.add([]string{"1.1"})
	appendFile(t, logPath, "105 \n102 1.1\n106 \n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.LookupClassAd("1.1"); ok {
		t.Error("the repair wrote back a key the log destroyed")
	}
	if got := s.Status().Repaired; got != 0 {
		t.Errorf("Repaired = %d for a key the tailer had already deleted, want 0", got)
	}
	if len(s.repairs.keys) != 0 {
		t.Errorf("the destroyed key is still queued: %v", s.repairs.keys)
	}
}
