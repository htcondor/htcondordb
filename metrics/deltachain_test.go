package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/db"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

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
		// Process-wide, and zero on a store that has never lost a chain's base.
		"htcondordb_store_reclaim_kept_for_delta_chains_total 0",
		"htcondordb_store_delta_chain_gaps_unclosed_total 0",
		`htcondordb_sync_repaired_keys_total{kind="job_queue.log",source=""} 3`,
	} {
		if !strings.Contains(body, w) {
			t.Errorf("metrics output missing %q", w)
		}
	}
	// The per-table count is emitted only when the table handle reports it.
	if _, ok := any((*db.DB)(nil)).(unresolvedCollapser); ok {
		if !strings.Contains(body, `htcondordb_store_unresolved_collapses{table="jobs"} 0`) {
			t.Error(`metrics output missing htcondordb_store_unresolved_collapses{table="jobs"}`)
		}
	}
}

type fakeCollapser struct{ n int }

func (f fakeCollapser) UnresolvedCollapses() int { return f.n }

// The per-table count goes out under the table's name with the handle's value, and a handle that
// does not report one produces no series rather than a misleading zero.
func TestUnresolvedCollapsesPerTable(t *testing.T) {
	c := newCatalogCollector(nil)
	ch := make(chan prometheus.Metric, 2)
	c.collectUnresolved(ch, "jobs", fakeCollapser{n: 5})
	c.collectUnresolved(ch, "users", struct{}{})
	close(ch)

	var got []prometheus.Metric
	for m := range ch {
		got = append(got, m)
	}
	if len(got) != 1 {
		t.Fatalf("got %d series, want 1 (none for a handle that does not report the count)", len(got))
	}
	if got[0].Desc() != c.unresolved {
		t.Fatalf("series has desc %v, want %v", got[0].Desc(), c.unresolved)
	}
	var m dto.Metric
	if err := got[0].Write(&m); err != nil {
		t.Fatal(err)
	}
	if v := m.GetGauge().GetValue(); v != 5 {
		t.Errorf("value = %v, want 5", v)
	}
	if l := m.GetLabel(); len(l) != 1 || l[0].GetName() != "table" || l[0].GetValue() != "jobs" {
		t.Errorf("labels = %v, want table=jobs", l)
	}

	// And the descriptor is registered with the rest of the catalog's, so a checked registry
	// accepts the series when it does appear.
	descs := make(chan *prometheus.Desc, 32)
	c.Describe(descs)
	close(descs)
	found := false
	for d := range descs {
		if d == c.unresolved {
			found = true
		}
	}
	if !found {
		t.Error("the unresolved-collapses descriptor is not described")
	}
}
