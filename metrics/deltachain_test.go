package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/scheddsync"
)

// The delta-chain counters and the repair counter have to appear in a scrape, not just be
// registered: a family that never shows up cannot be alerted on.
func TestDeltaChainAndRepairMetricsAreScrapeable(t *testing.T) {
	cat, err := db.OpenCatalogConfig(db.CatalogConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()
	if _, err := cat.EnsureTable("jobs"); err != nil {
		t.Fatal(err)
	}
	sources := func() []dbad.StatusSource {
		return []dbad.StatusSource{
			fakeSource{st: scheddsync.SyncStatus{Kind: "job_queue.log", Repaired: 3}},
		}
	}

	rec := httptest.NewRecorder()
	Handler(t.Context(), cat, sources, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	for _, w := range []string{
		// Process-wide, and monotonic: a scraper's rate() and reset handling need the counter type.
		"# TYPE htcondordb_store_reclaim_kept_for_delta_chains_total counter",
		"# TYPE htcondordb_store_delta_chain_gaps_unclosed_total counter",
		// Zero on a store that has never lost a version from a chain.
		"htcondordb_store_delta_chain_gaps_unclosed_total 0",
		`htcondordb_sync_repaired_keys_total{kind="job_queue.log",source=""} 3`,
	} {
		if !strings.Contains(body, w) {
			t.Errorf("metrics output missing %q", w)
		}
	}
	if !strings.Contains(body, `htcondordb_store_unresolved_collapses{table="jobs"} 0`) {
		t.Error(`metrics output missing htcondordb_store_unresolved_collapses{table="jobs"}`)
	}
}
