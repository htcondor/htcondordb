package scheddsync

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// The store refuses a SetAttribute whose value nests too deeply, so on the incremental path the
// attribute keeps the value an earlier op gave it. A rewrite of an unreadable key has to end the
// same way: dropping the deep value from the merged ad instead removes the earlier value with it.

func TestReconcileRepairTooDeepKeepsEarlierValue(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog+
		"105 \n103 1.0 Deep 1\n106 \n"+
		"105 \n103 1.1 JobStatus 3\n106 \n"+
		"105 \n103 1.0 Deep "+deepExpr()+"\n106 \n")
	want := tailerMirror(t, logPath)
	if ad, _ := want.LookupClassAd("1.0"); ad != nil {
		if v, ok := ad.EvaluateAttrInt("Deep"); !ok || v != 1 {
			t.Fatalf("precondition: the tailer stores Deep = %v (ok=%v)", v, ok)
		}
	}

	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	putAd(t, d, "1.0", map[string]int64{"Stale": 1})
	unreadableHook = func(table *db.DB, key string) bool { return table == d && key == "1.0" }
	t.Cleanup(func() { unreadableHook = nil })
	if err := s.reconcileReload(context.Background(), "test"); err != nil {
		t.Fatal(err)
	}
	assertMatches(t, d, want)
}

func TestIncrementalRepairTooDeepKeepsEarlierValue(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, repairLog)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, "105 \n103 1.0 Deep 1\n106 \n105 \n103 1.0 Deep "+deepExpr()+"\n106 \n")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	ad, _ := d.LookupClassAd("1.0")
	if v, ok := ad.EvaluateAttrInt("Deep"); !ok || v != 1 {
		t.Fatalf("precondition: the tailer stores Deep = %v (ok=%v)", v, ok)
	}

	appendFile(t, logPath, "105 \n103 1.0 JobStatus 4\n106 \n")
	unappliedOnce(t, "1.0")
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Status().Repaired != 1 {
		t.Fatalf("Repaired = %d: the key was not rewritten, so this proves nothing", s.Status().Repaired)
	}
	assertMatches(t, d, tailerMirror(t, logPath))
}
