package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// Every collapse failure reason and every chain-link kind and site is scraped, zero or not, so an
// alert can name a series before it first moves.
func TestStoreDiagnosticsAreScrapeable(t *testing.T) {
	cat, err := db.OpenCatalogConfig(db.CatalogConfig{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer cat.Close()

	rec := httptest.NewRecorder()
	Handler(t.Context(), cat, nil, nil, nil).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()

	for _, f := range db.CollapseFailureCounts() {
		want := `htcondordb_store_collapse_failures_total{outcome="` + f.Outcome + `",reason="` + f.Reason + `"}`
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %s", want)
		}
	}
	for _, want := range []string{
		`htcondordb_store_collapse_failures_total{outcome="unresolved",reason="delta-no-base"}`,
		`htcondordb_store_collapse_failures_total{outcome="dropped",reason="not-visible"}`,
		`htcondordb_store_collapse_failures_total{outcome="retry",reason="commit-conflict"}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %s", want)
		}
	}
	for _, kind := range []string{"segment-out-of-range", "segment-reaped", "offset-outside-segment"} {
		for _, site := range []string{"find-current", "chain-versions", "dir-rebuild"} {
			want := `htcondordb_store_corrupt_chain_links_by_kind_total{kind="` + kind + `",site="` + site + `"}`
			if !strings.Contains(body, want) {
				t.Errorf("scrape lacks %s", want)
			}
		}
	}
}
