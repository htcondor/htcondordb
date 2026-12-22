package scheddsync

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// job_queue.log is old ClassAd syntax, where a backslash in a string is an ordinary character. The
// tailer stores each SetAttribute through db.Txn.SetAttribute, which parses it that way. Every other
// path that builds an ad from the log -- a reconcile, and both repairs -- has to store the same
// value, or each reconcile silently rewrites such strings.

const backslashLine = "103 1.0 Rx \"host\\.example\\.org\"\n"

// tailerMirror loads logPath through the incremental path alone: what the tailer stores.
func tailerMirror(t *testing.T, logPath string) *db.DB {
	t.Helper()
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := s.Poll(context.Background()); err != nil {
		t.Fatal(err)
	}
	return d
}

func storedRx(t *testing.T, d *db.DB) string {
	t.Helper()
	ad, ok := d.LookupClassAd("1.0")
	if !ok {
		t.Fatal("1.0 does not read back")
	}
	e, ok := ad.Lookup("Rx")
	if !ok {
		t.Fatal("1.0 has no Rx")
	}
	return e.String()
}

func TestReconcileKeepsOldSyntaxStrings(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog+"105 \n"+backslashLine+"106 \n")
	want := storedRx(t, tailerMirror(t, logPath))

	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := s.reconcileReload(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	if got := storedRx(t, d); got != want {
		t.Errorf("reconcile stored Rx = %s, the tailer stores %s", got, want)
	}

	// And when the reconcile has to rewrite the key whole.
	putAd(t, d, "1.0", map[string]int64{"Stale": 1})
	unreadableHook = func(table *db.DB, key string) bool { return table == d && key == "1.0" }
	t.Cleanup(func() { unreadableHook = nil })
	if err := s.reconcileReload(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	if got := storedRx(t, d); got != want {
		t.Errorf("reconcile repair stored Rx = %s, the tailer stores %s", got, want)
	}
}

func TestIncrementalRepairKeepsOldSyntaxStrings(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, "105 \n"+backslashLine+"106 \n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	want := storedRx(t, d)

	appendFile(t, logPath, "105 \n103 1.0 JobStatus 4\n106 \n")
	unappliedOnce(t, "1.0")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Status().Repaired != 1 {
		t.Fatalf("Repaired = %d: the key was not rewritten, so this proves nothing", s.Status().Repaired)
	}
	if got := storedRx(t, d); got != want {
		t.Errorf("repair stored Rx = %s, the tailer stored %s", got, want)
	}
}
