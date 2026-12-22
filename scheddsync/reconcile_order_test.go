package scheddsync

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// Every way of building a key's ad from the log has to end with the row the tailer stores, which
// applies ops one at a time in log order. These are the orders of deletes, sets, too-deep sets,
// destroys and re-creations that the reconcile's grouping of a key's contiguous ops into runs (and
// its merging of a later run onto the row) could get wrong. "|" separates runs: another key's ops
// come between.

const orderHeader = "107 1 CreationTimestamp 1000\n"

const orderBase = "105 \n101 01.-1 Job Machine\n103 01.-1 Owner \"alice\"\n" +
	"101 1.0 Job Machine\n103 1.0 ClusterId 1\n103 1.0 ProcId 0\n103 1.0 A 0\n" +
	"101 1.1 Job Machine\n103 1.1 ClusterId 1\n103 1.1 ProcId 1\n106 \n"

// incrementalOnly applies body through the tailer's incremental path alone -- the first poll reads
// only the header -- and returns the table and the syncer.
func incrementalOnly(t *testing.T, body string) (*db.DB, *JobSync) {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "job_queue.log")
	writeFile(t, logPath, orderHeader)
	d := persistentDB(t)
	s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
	ctx := context.Background()
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	appendFile(t, logPath, body)
	if err := s.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	if n := s.Status().Reconciles; n != 0 {
		t.Fatalf("the incremental load reconciled %d times", n)
	}
	return d, s
}

func orderTails() map[string]string {
	deep := deepExpr()
	sep := "105 \n103 1.1 JobStatus 3\n106 \n" // another key's ops: ends 1.0's run
	return map[string]string{
		"D,S":             "105 \n104 1.0 A\n103 1.0 A 2\n106 \n",
		"S,D":             "105 \n103 1.0 A 2\n104 1.0 A\n106 \n",
		"D,S,D":           "105 \n104 1.0 A\n103 1.0 A 2\n104 1.0 A\n106 \n",
		"S,D,S":           "105 \n103 1.0 A 2\n104 1.0 A\n103 1.0 A 3\n106 \n",
		"D|S":             "105 \n104 1.0 A\n106 \n" + sep + "105 \n103 1.0 A 2\n106 \n",
		"S|D":             "105 \n103 1.0 A 2\n106 \n" + sep + "105 \n104 1.0 A\n106 \n",
		"D,S|D":           "105 \n104 1.0 A\n103 1.0 A 2\n106 \n" + sep + "105 \n104 1.0 A\n106 \n",
		"S,Sdeep":         "105 \n103 1.0 A 2\n103 1.0 A " + deep + "\n106 \n",
		"D,Sdeep":         "105 \n104 1.0 A\n103 1.0 A " + deep + "\n106 \n",
		"Sdeep,D":         "105 \n103 1.0 A " + deep + "\n104 1.0 A\n106 \n",
		"D,Sdeep,S":       "105 \n104 1.0 A\n103 1.0 A " + deep + "\n103 1.0 A 5\n106 \n",
		"S|Sdeep":         "105 \n103 1.0 A 2\n106 \n" + sep + "105 \n103 1.0 A " + deep + "\n106 \n",
		"D|Sdeep":         "105 \n104 1.0 A\n106 \n" + sep + "105 \n103 1.0 A " + deep + "\n106 \n",
		"Destroy,New":     "105 \n102 1.0\n101 1.0 Job Machine\n103 1.0 B 1\n106 \n",
		"Destroy|New":     "105 \n102 1.0\n106 \n" + sep + "105 \n101 1.0 Job Machine\n103 1.0 B 1\n106 \n",
		"D,Destroy,New,S": "105 \n104 1.0 A\n102 1.0\n101 1.0 Job Machine\n103 1.0 A 9\n106 \n",
		"S,Destroy,New,D": "105 \n103 1.0 B 1\n102 1.0\n101 1.0 Job Machine\n104 1.0 B\n106 \n",
		"S|New":           "105 \n103 1.0 B 1\n106 \n" + sep + "105 \n101 1.0 Job Machine\n103 1.0 C 1\n106 \n",
	}
}

func TestEveryPathMatchesTheTailerOnOpOrder(t *testing.T) {
	for name, tail := range orderTails() {
		t.Run(name, func(t *testing.T) {
			body := orderBase + tail
			want, _ := incrementalOnly(t, body)
			logPath := filepath.Join(t.TempDir(), "job_queue.log")
			writeFile(t, logPath, orderHeader+body)

			t.Run("reconcile", func(t *testing.T) {
				d := persistentDB(t)
				s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
				if err := s.reconcileReload(context.Background(), "test"); err != nil {
					t.Fatal(err)
				}
				assertMatches(t, d, want)
			})
			t.Run("reconcile onto the tailer's rows", func(t *testing.T) {
				d, s := incrementalOnly(t, body)
				if err := s.reconcileReload(context.Background(), "test"); err != nil {
					t.Fatal(err)
				}
				assertMatches(t, d, want)
			})
			t.Run("reconcile repair", func(t *testing.T) {
				d := persistentDB(t)
				s := NewJobSync(d, JobSyncConfig{Filename: logPath, Logger: quietLogger()})
				putAd(t, d, "1.0", map[string]int64{"Stale": 1})
				unreadableHook = func(table *db.DB, key string) bool { return table == d && key == "1.0" }
				t.Cleanup(func() { unreadableHook = nil })
				if err := s.reconcileReload(context.Background(), "test"); err != nil {
					t.Fatal(err)
				}
				assertMatches(t, d, want)
			})
			t.Run("incremental repair", func(t *testing.T) {
				d, s := incrementalOnly(t, body)
				putAd(t, d, "1.0", map[string]int64{"Stale": 1})
				s.repairs.add([]string{"1.0"})
				repairNow(s)
				if got := s.Status().Repaired; got != 1 {
					t.Fatalf("Repaired = %d, want 1", got)
				}
				assertMatches(t, d, want)
			})
		})
	}
}
