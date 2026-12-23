package metrics

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/scheddsync"
)

// TestHandlerExposesStorageAndOpMetrics: the handler emits per-table storage gauges
// and the operational timing counter families (one series per op), plus a 200.
func TestHandlerExposesStorageAndOpMetrics(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if _, err := cat.CreateTable("Machine"); err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	Handler(t.Context(), cat, nil, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	want := []string{
		`htcondordb_ads{table="Machine"}`,
		`htcondordb_dead_bytes{table="Machine"}`,
		`htcondordb_segments{table="Machine"}`,
		`htcondordb_op_ops_total{op="shard_write_hold",table="Machine"}`,
		`htcondordb_op_seconds_total{op="sync",table="Machine"}`,
		`htcondordb_op_ops_total{op="snapshot_lock",table="Machine"}`,
		`htcondordb_op_seconds_total{op="snapshot_lock_wait",table="Machine"}`,
	}
	for _, w := range want {
		if !strings.Contains(body, w) {
			t.Errorf("metrics output missing %q", w)
		}
	}
}

type fakeSource struct{ st scheddsync.SyncStatus }

func (f fakeSource) Status() scheddsync.SyncStatus { return f.st }

// TestHandlerExposesSyncAndExporterMetrics: the handler emits schedd-sync tailer health and
// per-exporter health, the "is anything falling behind" signals an operator alerts on.
func TestHandlerExposesSyncExporterAndImporterMetrics(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	sources := func() []dbad.StatusSource {
		return []dbad.StatusSource{
			// No Source path -> live-lag recompute leaves the reported values as-is.
			fakeSource{st: scheddsync.SyncStatus{Kind: "history", Offset: 500, FileSize: 700, LagBytes: 200, CaughtUp: false, LastSync: time.Unix(1_700_000_400, 0), Resyncs: 2, TooDeep: 4, CommitConflicts: 9, ConflictReconciles: 1}},
		}
	}
	exporters := func() []dbad.ExporterStatus {
		return []dbad.ExporterStatus{
			{Name: "jobs-os", Kind: "opensearch", Running: true, Restarts: 1, DocsIndexed: 4200, DocsSkipped: 3, InFlight: 7, LastBeat: time.Unix(1_700_000_450, 0)},
			{Name: "jobs-kafka", Kind: "kafka", Running: false, Restarts: 4},
		}
	}
	importers := func() []dbad.ImporterStatus {
		return []dbad.ImporterStatus{
			{Name: "ospool", Running: true, Restarts: 2, ImportedTotal: 9123, SkippedTooDeepTotal: 6, Schedds: 8, Failures: 1,
				LastBeat: time.Unix(1_700_000_470, 0), LastCycle: time.Unix(1_700_000_400, 0)},
			{Name: "cm-east", Running: false, Restarts: 5},
		}
	}

	rec := httptest.NewRecorder()
	Handler(t.Context(), cat, sources, exporters, importers).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	want := []string{
		`htcondordb_sync_lag_bytes{kind="history",source=""} 200`,
		`htcondordb_sync_caught_up{kind="history",source=""} 0`,
		`htcondordb_sync_behind_seconds_total{kind="history",source=""} `, // present (value grows over time)
		`htcondordb_sync_resyncs_total{kind="history",source=""} 2`,
		`htcondordb_sync_too_deep_total{kind="history",source=""} 4`,
		`htcondordb_sync_commit_conflicts_total{kind="history",source=""} 9`,
		`htcondordb_sync_conflict_reconciles_total{kind="history",source=""} 1`,
		`htcondordb_sync_commit_seconds_total{kind="history",source=""} 0`,
		`htcondordb_sync_poll_seconds_total{kind="history",source=""} 0`,
		`htcondordb_sync_reconcile_seconds_total{kind="history",source=""} 0`,
		`htcondordb_exporter_up{exporter="jobs-os",kind="opensearch"} 1`,
		`htcondordb_exporter_restarts_total{exporter="jobs-os",kind="opensearch"} 1`,
		`htcondordb_exporter_docs_indexed_total{exporter="jobs-os",kind="opensearch"} 4200`,
		`htcondordb_exporter_in_flight{exporter="jobs-os",kind="opensearch"} 7`,
		`htcondordb_exporter_up{exporter="jobs-kafka",kind="kafka"} 0`,
		`htcondordb_exporter_restarts_total{exporter="jobs-kafka",kind="kafka"} 4`,
		`htcondordb_import_job_up{import_job="ospool"} 1`,
		`htcondordb_import_job_restarts_total{import_job="ospool"} 2`,
		`htcondordb_import_job_imported_total{import_job="ospool"} 9123`,
		`htcondordb_import_job_skipped_too_deep_total{import_job="ospool"} 6`,
		`htcondordb_import_job_last_cycle_schedds{import_job="ospool"} 8`,
		`htcondordb_import_job_last_cycle_failures{import_job="ospool"} 1`,
		`htcondordb_import_job_last_beat_timestamp_seconds{import_job="ospool"} `,
		`htcondordb_import_job_last_cycle_timestamp_seconds{import_job="ospool"} `,
		`htcondordb_import_job_up{import_job="cm-east"} 0`,
		`htcondordb_import_job_restarts_total{import_job="cm-east"} 5`,
	}
	for _, w := range want {
		if !strings.Contains(body, w) {
			t.Errorf("metrics output missing %q", w)
		}
	}
	// A running exporter with no beat yet still emits up/restarts but no last_beat sample.
	if strings.Contains(body, `htcondordb_exporter_last_beat_timestamp_seconds{exporter="jobs-kafka"`) {
		t.Error("exporter with zero LastBeat should emit no last_beat sample")
	}
	// Likewise an import job with no beat/cycle yet emits no timestamp samples.
	if strings.Contains(body, `htcondordb_import_job_last_beat_timestamp_seconds{import_job="cm-east"`) {
		t.Error("import job with zero LastBeat should emit no last_beat sample")
	}
}

// TestHandlerExposesArchiveMetrics is the regression for a silent blind spot: archive tables
// live in their own catalog namespace, so a collector that iterates only cat.Tables() omits
// them entirely -- and an archive is precisely where segment count matters, because an
// append-only table never compacts and every sealed segment costs a memory mapping at open.
// Without these series, running out of mappings (a fail-to-start) is invisible until it
// happens.
func TestHandlerExposesArchiveMetrics(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	hist, err := cat.CreateArchiveTable("history", db.ArchiveConfig{SegmentSize: 1 << 12})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 400; i++ {
		if err := hist.AppendOld(
			"ClusterId = 1\nOwner = \"u\"\nPad = \"" + strings.Repeat("p", 80) + "\""); err != nil {
			t.Fatal(err)
		}
	}

	rec := httptest.NewRecorder()
	Handler(t.Context(), cat, nil, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	for _, want := range []string{
		`htcondordb_segments{table="history"}`,
		`htcondordb_used_bytes{table="history"}`,
		`htcondordb_ads{table="history"}`,
		`htcondordb_stale_index_segments{table="history"}`,
		`htcondordb_estimated_mmaps{table="history"}`,
		`htcondordb_op_seconds_total{op=`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output is missing %s", want)
		}
	}

	// The segment gauge has to carry a real value: a zero here would report an archive
	// that cannot exhaust its mapping budget, which is the opposite of the truth.
	if strings.Contains(body, `htcondordb_segments{table="history"} 0`) {
		t.Error("archive segment count reported as 0 despite multiple segments")
	}
}

// TestBehindTrackerIntegratesTimeBehind checks the accumulator adds wall time only for sources
// that are NOT caught up, and reports 0 (present, not absent) for a caught-up source.
func TestBehindTrackerIntegratesTimeBehind(t *testing.T) {
	sources := func() []dbad.StatusSource {
		// No Source path, so LiveStatuses leaves CaughtUp as set here (no live stat).
		return []dbad.StatusSource{
			fakeSource{st: scheddsync.SyncStatus{Kind: "jobs", CaughtUp: false}},   // behind
			fakeSource{st: scheddsync.SyncStatus{Kind: "history", CaughtUp: true}}, // caught up
		}
	}
	b := newBehindTracker(sources)
	base := time.Unix(1_000_000, 0)
	b.sample(base)                      // seed: dt=0, both series created at 0
	b.sample(base.Add(3 * time.Second)) // dt=3: behind +3, caught-up +0
	b.sample(base.Add(5 * time.Second)) // dt=2: behind +2 -> 5 total

	behind := sourceKey{"jobs", ""}
	up := sourceKey{"history", ""}
	if got := b.total[behind]; got != 5 {
		t.Errorf("behind source accumulated %v s, want 5", got)
	}
	if _, ok := b.total[up]; !ok {
		t.Error("caught-up source should still have a (zero) series")
	}
	if got := b.total[up]; got != 0 {
		t.Errorf("caught-up source accumulated %v s, want 0", got)
	}
}

// TestHandlerExposesIndexBackfill: an index added to an archive reaches only its newest
// segments at once, and the rest are the maintenance backfill's work. The gauge must report
// that remainder, and the backfill's own timing must appear among the op stats.
func TestHandlerExposesIndexBackfill(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	hist, err := cat.CreateArchiveTable("history", db.ArchiveConfig{
		SegmentSize: 1 << 12, ValueAttrs: []string{"ClusterId"}, IndexBackfillBytes: 8 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 600; i++ {
		if err := hist.AppendOld(fmt.Sprintf("ClusterId = %d\nCompletionDate = %d\nPad = %q",
			i, 1000+i, strings.Repeat("p", 40))); err != nil {
			t.Fatal(err)
		}
	}
	hist.AddIndex(nil, []string{"CompletionDate"})
	pending, _ := hist.IndexBackfillPending()
	if pending == 0 {
		t.Fatal("fixture: nothing left beyond the horizon")
	}

	scrape := func() string {
		rec := httptest.NewRecorder()
		Handler(t.Context(), cat, nil, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		return rec.Body.String()
	}
	if want := fmt.Sprintf(`htcondordb_index_backfill_pending_segments{table="history"} %d`, pending); !strings.Contains(scrape(), want) {
		t.Errorf("metrics output is missing %s", want)
	}
	hist.BackfillIndexes(0)
	body := scrape()
	if want := `htcondordb_index_backfill_pending_segments{table="history"} 0`; !strings.Contains(body, want) {
		t.Errorf("metrics output is missing %s after the backfill", want)
	}
	if want := fmt.Sprintf(`htcondordb_op_ops_total{op="index_backfill",table="history"} %d`, pending); !strings.Contains(body, want) {
		t.Errorf("metrics output is missing %s", want)
	}
}
