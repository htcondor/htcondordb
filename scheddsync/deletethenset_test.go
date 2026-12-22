package scheddsync

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// A DeleteAttribute followed by a SetAttribute of the same attribute leaves it set: the tailer
// applies ops in log order. A reconcile reads a key's contiguous ops as one run, across
// transactions, and must end with the same row -- both when it merges onto the stored row and when
// it rewrites an unreadable key whole.
func TestReconcileDeleteThenSetKeepsAttribute(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog+"105 \n104 1.0 RemoteHost\n106 \n105 \n103 1.0 RemoteHost \"slot9@ep\"\n106 \n")
	want := tailerMirror(t, logPath)
	if ad, _ := want.LookupClassAd("1.0"); ad != nil {
		if v, _ := ad.EvaluateAttrString("RemoteHost"); v != "slot9@ep" {
			t.Fatalf("precondition: the tailer stores RemoteHost = %q", v)
		}
	}

	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	if err := s.reconcileReload(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	assertMatches(t, d, want)

	putAd(t, d, "1.0", map[string]int64{"Stale": 1})
	unreadableHook = func(table *db.DB, key string) bool { return table == d && key == "1.0" }
	t.Cleanup(func() { unreadableHook = nil })
	if err := s.reconcileReload(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	assertMatches(t, d, want)
}
