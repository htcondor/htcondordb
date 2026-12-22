package scheddsync

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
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

// failWholeWrites makes whole writes fail with the error mk returns while *on is true.
func failWholeWrites(t *testing.T, on *bool, mk func(keys []string) error) {
	t.Helper()
	writeWholeCommitHook = func(keys []string, err error) error {
		if *on {
			return mk(keys)
		}
		return err
	}
	t.Cleanup(func() { writeWholeCommitHook = nil })
}

// repairNow runs a repair read now, past the pacing.
func repairNow(s *JobSync) {
	s.repairs.nextAt = time.Time{}
	s.repairUnreadable(context.Background())
}

// TestRepairMissForPassingReasonIsNotCharged: only the store refusing a key's whole write counts
// toward giving up on it. A commit error and a conflict on every attempt may well not recur, and
// giving up on a key leaves it refusing every update until the next reconcile, which can be a day
// away. Such keys stay queued, uncharged, and are repaired once the writes land.
func TestRepairMissForPassingReasonIsNotCharged(t *testing.T) {
	for name, mk := range map[string]func([]string) error{
		"commit error": func([]string) error { return errors.New("write /store: no space left on device") },
		"conflict":     func(keys []string) error { return &db.ConflictError{Keys: keys} },
	} {
		t.Run(name, func(t *testing.T) {
			logPath := filepath.Join(t.TempDir(), "job_queue.log")
			writeFile(t, logPath, repairLog)
			d := persistentDB(t)
			s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
			if err := s.Poll(context.Background()); err != nil {
				t.Fatal(err)
			}
			putAd(t, d, "1.0", map[string]int64{"Stale": 1})
			putAd(t, d, "1.1", map[string]int64{"Stale": 1})
			failing := true
			failWholeWrites(t, &failing, mk)
			for range repairMaxReads + 1 {
				s.repairs.add([]string{"1.0", "1.1"})
				repairNow(s)
			}
			for _, k := range []string{"1.0", "1.1"} {
				if n, queued := s.repairs.keys[k]; !queued || n != 0 {
					t.Errorf("%s: queued=%v charged=%d, want queued and uncharged", k, queued, n)
				}
				if _, gone := s.repairs.abandoned[k]; gone {
					t.Errorf("%s was given up on for a %s", k, name)
				}
			}

			failing = false
			repairNow(s)
			if got := s.Status().Repaired; got != 2 {
				t.Errorf("Repaired = %d once writes landed, want 2", got)
			}
			assertMatches(t, d, tailerMirror(t, logPath))
		})
	}
}

// TestRepairChargesOnlyTheRefusedKey: a read that writes some keys and has one refused charges the
// refused key alone; the written ones leave the queue.
func TestRepairChargesOnlyTheRefusedKey(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	s := NewJobSync(persistentDB(t), JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	refuseWholeWrites(t, "1.0")
	s.repairs.add([]string{"1.0", "1.1", "01.-1"})
	repairNow(s)
	if n := s.repairs.keys["1.0"]; n != 1 {
		t.Errorf("1.0 charged %d reads, want 1", n)
	}
	for _, k := range []string{"1.1", "01.-1"} {
		if _, queued := s.repairs.keys[k]; queued {
			t.Errorf("%s is still queued after its write landed", k)
		}
	}
	if got := s.Status().Repaired; got != 2 {
		t.Errorf("Repaired = %d, want 2", got)
	}
}

// TestWriteWholeReportsEachKeyOnce: a batch that partly conflicts and then fails on the retry
// reports each key once -- the ones the first attempt landed as written, the retried ones as
// pending -- so a key is neither counted repaired nor left queued twice over.
func TestWriteWholeReportsEachKeyOnce(t *testing.T) {
	d := persistentDB(t)
	ads := map[string]*classad.ClassAd{"1.0": classad.New(), "1.1": classad.New()}
	calls := 0
	writeWholeCommitHook = func(keys []string, err error) error {
		calls++
		if calls == 1 {
			return &db.ConflictError{Keys: []string{"1.0"}}
		}
		return errors.New("write /store: no space left on device")
	}
	t.Cleanup(func() { writeWholeCommitHook = nil })

	res, err := writeWhole(d, ads, []string{"2.0"})
	if err == nil {
		t.Fatal("the commit error was not returned")
	}
	seen := map[string]string{}
	for outcome, keys := range map[string][]string{"written": res.written, "refused": res.refused, "pending": res.pending} {
		for _, k := range keys {
			if prev, dup := seen[k]; dup {
				t.Errorf("%s reported %s and %s", k, prev, outcome)
			}
			seen[k] = outcome
		}
	}
	// 2.0's delete rides in the same batch, which the first attempt landed but for 1.0.
	for k, want := range map[string]string{"1.1": "written", "1.0": "pending", "2.0": "written"} {
		if seen[k] != want {
			t.Errorf("%s reported %q, want %q", k, seen[k], want)
		}
	}
}
