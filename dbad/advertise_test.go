package dbad

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/scheddsync"
)

type fakeSource struct{ st scheddsync.SyncStatus }

func (f fakeSource) Status() scheddsync.SyncStatus { return f.st }

func TestCatalogTablesAndCapabilities(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	jobs, err := cat.CreateTable("jobs")
	if err != nil {
		t.Fatal(err)
	}
	tx := jobs.Begin()
	ad := classad.New()
	ad.InsertAttr("ClusterId", 1)
	tx.NewClassAd("1.0", ad)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	hist, err := cat.CreateArchiveTable("history", db.ArchiveConfig{ValueAttrs: []string{"ClusterId"}})
	if err != nil {
		t.Fatal(err)
	}
	h := classad.New()
	h.InsertAttr("ClusterId", 2)
	if err := hist.Append(h); err != nil {
		t.Fatal(err)
	}

	tables := CatalogTables(cat)
	var sawJobs, sawHist bool
	for _, ts := range tables {
		switch ts.Name {
		case "jobs":
			sawJobs = true
			if ts.Archive || ts.Ads != 1 {
				t.Errorf("jobs table stat wrong: %+v", ts)
			}
		case "history":
			sawHist = true
			if !ts.Archive || ts.Ads != 1 {
				t.Errorf("history table stat wrong: %+v", ts)
			}
		}
	}
	if !sawJobs || !sawHist {
		t.Fatalf("missing tables in %+v", tables)
	}

	caps := CatalogCapabilities(cat)
	if !caps.WatchSupported {
		t.Error("WatchSupported should be true")
	}
	if caps.TimeTravelEnabled {
		t.Error("TimeTravelEnabled should be false (not configured)")
	}
}

// TestAugment: the Augment callback reads the live catalog + sources and writes the dbad
// attributes onto a base ad. (MyType/UpdateSequenceNumber/identity come from daemon.Advertise.)
func TestAugment(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if _, err := cat.CreateTable("jobs"); err != nil {
		t.Fatal(err)
	}

	sources := func() []StatusSource {
		return []StatusSource{
			fakeSource{st: scheddsync.SyncStatus{Kind: "job_queue.log", Offset: 10, FileSize: 10, CaughtUp: true, LastSync: time.Unix(1000, 0)}},
			fakeSource{st: scheddsync.SyncStatus{Kind: "history", Offset: 5, FileSize: 20, LagBytes: 15, Resyncs: 1, LastResync: time.Unix(900, 0)}},
		}
	}
	ad := classad.New()
	Augment(cat, sources, nil, nil, "")(ad)

	if v, _ := ad.EvaluateAttrInt("Table_jobs_Ads"); v != 0 {
		t.Errorf("Table_jobs_Ads = %d, want 0 (empty table)", v)
	}
	if v, _ := ad.EvaluateAttrBool("JobQueueCaughtUp"); !v {
		t.Error("JobQueueCaughtUp should be true")
	}
	if v, _ := ad.EvaluateAttrInt("HistoryLagBytes"); v != 15 {
		t.Errorf("HistoryLagBytes = %d, want 15", v)
	}
	if v, _ := ad.EvaluateAttrBool("HistoryGapDetected"); !v {
		t.Error("HistoryGapDetected should be true (Resyncs=1)")
	}
}

// TestAugmentLiveLag: LagBytes is recomputed against the CURRENT file size at ad-build time, so
// a syncer whose offset is frozen while the file keeps growing shows a real, growing lag.
func TestAugmentLiveLag(t *testing.T) {
	dir := t.TempDir()
	histPath := filepath.Join(dir, "history")
	if err := os.WriteFile(histPath, make([]byte, 1000), 0o644); err != nil {
		t.Fatal(err)
	}
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	// Offset frozen at 200 while the file is 1000 bytes -> live lag 800.
	sources := func() []StatusSource {
		return []StatusSource{
			fakeSource{st: scheddsync.SyncStatus{Kind: "history", Source: histPath, Offset: 200, FileSize: 200, CaughtUp: true}},
		}
	}
	ad := classad.New()
	Augment(cat, sources, nil, nil, "")(ad)

	if v, _ := ad.EvaluateAttrInt("HistoryFileSize"); v != 1000 {
		t.Errorf("HistoryFileSize = %d, want 1000 (live stat)", v)
	}
	if v, _ := ad.EvaluateAttrInt("HistoryLagBytes"); v != 800 {
		t.Errorf("HistoryLagBytes = %d, want 800 (live lag)", v)
	}
	if v, _ := ad.EvaluateAttrBool("HistoryCaughtUp"); v {
		t.Error("HistoryCaughtUp should be false with live lag")
	}
}

// TestLiveStatusesCaughtUpFreshness: a small residual lag on a busy source still counts as caught
// up while the syncer keeps making progress (fresh LastSync), but a stalled syncer (stale LastSync)
// with the same lag reads as behind. LagBytes reports the true tail in both cases.
func TestLiveStatusesCaughtUpFreshness(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "job_queue.log")
	const size = 5 << 20 // 5 MiB, well above caughtUpLagTolerance
	if err := os.WriteFile(path, make([]byte, size), 0o644); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	nearEOF := int64(size - 776) // a 776-byte churn tail (the busy-queue case)

	sources := func() []StatusSource {
		return []StatusSource{
			// Small tail + fresh: expected churn on a keeping-pace queue -> caught up.
			fakeSource{st: scheddsync.SyncStatus{Kind: "job_queue.log", Source: path, Offset: nearEOF, LastSync: now.Add(-time.Second)}},
			// Small tail + stale: a syncer that stalled near EOF -> behind.
			fakeSource{st: scheddsync.SyncStatus{Kind: "history", Source: path, Offset: nearEOF, LastSync: now.Add(-caughtUpSyncFreshness - time.Minute)}},
			// Large lag + fresh: actively catching up (fresh progress) but still MiB behind -> behind.
			// Freshness alone would mislabel this caught up; the lag tolerance is what keeps it false
			// (and preserves a real false->true edge for the early-advertise trigger).
			fakeSource{st: scheddsync.SyncStatus{Kind: "epoch", Source: path, Offset: 0, LastSync: now.Add(-time.Second)}},
		}
	}
	got := LiveStatuses(sources)
	if len(got) != 3 {
		t.Fatalf("got %d statuses, want 3", len(got))
	}
	if got[0].LagBytes != 776 || !got[0].CaughtUp {
		t.Errorf("small tail + fresh: lag=%d caughtUp=%v, want lag=776 caughtUp=true", got[0].LagBytes, got[0].CaughtUp)
	}
	if got[1].LagBytes != 776 || got[1].CaughtUp {
		t.Errorf("small tail + stale: lag=%d caughtUp=%v, want lag=776 caughtUp=false", got[1].LagBytes, got[1].CaughtUp)
	}
	if got[2].LagBytes != size || got[2].CaughtUp {
		t.Errorf("large lag + fresh: lag=%d caughtUp=%v, want lag=%d caughtUp=false", got[2].LagBytes, got[2].CaughtUp, size)
	}
}

// TestLiveStatusesOffsetFromAReplacedFile: after a compaction the published offset belongs to the
// replaced file. Against the new one it measures nothing, whether it is past the new file's end or
// within it, so the whole new file is the lag and the source is not caught up.
func TestLiveStatusesOffsetFromAReplacedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "job_queue.log")
	if err := os.WriteFile(path, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Skip("no inode numbers on this platform")
	}
	dev, ino := uint64(st.Dev), st.Ino //nolint:unconvert // Dev is int32 on darwin
	fresh := time.Now().Add(-time.Second)
	sources := func() []StatusSource {
		return []StatusSource{
			// Offset past the end of the file now at the path.
			fakeSource{st: scheddsync.SyncStatus{Kind: "job_queue.log", Source: path, Offset: 1 << 30, LastSync: fresh}},
			// Offset within it, but read in another file.
			fakeSource{st: scheddsync.SyncStatus{Kind: "job_queue.log", Source: path, Offset: 4096,
				Dev: dev, Ino: ino + 1, LastSync: fresh}},
			// The same file, read to its end.
			fakeSource{st: scheddsync.SyncStatus{Kind: "job_queue.log", Source: path, Offset: 4096,
				Dev: dev, Ino: ino, LastSync: fresh}},
		}
	}
	got := LiveStatuses(sources)
	for i, want := range []struct {
		lag      int64
		caughtUp bool
	}{{4096, false}, {4096, false}, {0, true}} {
		if got[i].LagBytes != want.lag || got[i].CaughtUp != want.caughtUp || got[i].Replaced == want.caughtUp {
			t.Errorf("source %d: lag=%d caughtUp=%v replaced=%v, want lag=%d caughtUp=%v",
				i, got[i].LagBytes, got[i].CaughtUp, got[i].Replaced, want.lag, want.caughtUp)
		}
	}
}
