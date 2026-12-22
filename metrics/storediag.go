package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/PelicanPlatform/classad/db"
)

// storeDiagCollector exports classad's process-wide delta-chain collapse and chain-link counters,
// split by reason. They are counted at package level in classad, so they carry no table label.
type storeDiagCollector struct {
	collapseFailures *prometheus.Desc
	corruptLinks     *prometheus.Desc
}

func newStoreDiagCollector() *storeDiagCollector {
	return &storeDiagCollector{
		collapseFailures: prometheus.NewDesc(namespace+"_store_collapse_failures_total",
			"Times a delta-chain collapse could not finish a key, by reason and outcome. reason is the materialize failure, or \"commit-conflict\" for a collapse that kept losing its commit to a concurrent writer. outcome is what the collapse did with the key: \"unresolved\" (counted by htcondordb_store_unresolved_collapses), \"retry\" (tried again by the next pass), or \"dropped\" (no live version of the key, so nothing to collapse). A key that later passes retry counts once per pass.",
			[]string{"reason", "outcome"}, nil),
		corruptLinks: prometheus.NewDesc(namespace+"_store_corrupt_chain_links_by_kind_total",
			"htcondordb_store_corrupt_chain_links_total split by kind and by the walk that found the link. kind: \"segment-out-of-range\" (the link names a segment index past the shard's segments), \"segment-reaped\" (a reaped segment slot), \"offset-outside-segment\" (an offset that does not hold a whole record in the segment). site: \"find-current\", \"find-visible\", \"conflict-check\", \"chain-versions\", \"resolve\", \"newest-whole\", \"dir-rebuild\" or \"other\".",
			[]string{"kind", "site"}, nil),
	}
}

func (c *storeDiagCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.collapseFailures
	ch <- c.corruptLinks
}

func (c *storeDiagCollector) Collect(ch chan<- prometheus.Metric) {
	for _, f := range db.CollapseFailureCounts() {
		ch <- prometheus.MustNewConstMetric(c.collapseFailures, prometheus.CounterValue, float64(f.Count), f.Reason, f.Outcome)
	}
	for _, l := range db.CorruptChainLinkCounts() {
		ch <- prometheus.MustNewConstMetric(c.corruptLinks, prometheus.CounterValue, float64(l.Count), l.Kind, l.Site)
	}
}
