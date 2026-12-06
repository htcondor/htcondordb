package auditsync

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the audit collector's counters and gauges, mounted on the daemon's /metrics.
type Metrics struct {
	Records         *prometheus.CounterVec // labels: source
	ChainBreaks     *prometheus.CounterVec // labels: source
	Gaps            *prometheus.CounterVec // labels: source
	GapRecords      *prometheus.CounterVec // labels: source
	StreamChanges   *prometheus.CounterVec // labels: source
	RejectedSources *prometheus.CounterVec // labels: reason
	LagRecords      *prometheus.GaugeVec   // labels: source
	Connected       *prometheus.GaugeVec   // labels: source
	SourcesByState  *prometheus.GaugeVec   // labels: state
}

// NewMetrics builds an unregistered metric set.
func NewMetrics() *Metrics {
	const ns, sub = "htcondordb", "audit"
	cv := func(name, help string, labels ...string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: ns, Subsystem: sub, Name: name, Help: help}, labels)
	}
	gv := func(name, help string, labels ...string) *prometheus.GaugeVec {
		return prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: ns, Subsystem: sub, Name: name, Help: help}, labels)
	}
	return &Metrics{
		Records:         cv("records_total", "Audit records applied to the audit table (stored, or found already stored by an earlier session), by source.", "source"),
		ChainBreaks:     cv("chain_breaks_total", "Audit records that failed an ingest check (hash chain, Seq, RotationSeq, rotation range or file hash), by source. Each is an audit.chain_break row.", "source"),
		Gaps:            cv("gaps_total", "Ranges of Seq a source could not send (expired, or lost to a write error), by source. Each is an audit.gap row.", "source"),
		GapRecords:      cv("gap_records_total", "Records in those ranges, by source.", "source"),
		StreamChanges:   cv("stream_changes_total", "Times a source's journal started a new stream, by source.", "source"),
		RejectedSources: cv("rejected_sources_total", "Collector ads not followed, by reason (host_mismatch, no_address), counted per discovery pass.", "reason"),
		LagRecords:      gv("lag_records", "Records a source holds past the last one stored: its reported head Seq minus the applied Seq.", "source"),
		Connected:       gv("connected", "1 while an AUDIT_READ stream to the source is open.", "source"),
		SourcesByState:  gv("sources", "Audit sources by state (connecting, catching_up, following, error, absent).", "state"),
	}
}

func (m *Metrics) collectors() []prometheus.Collector {
	return []prometheus.Collector{m.Records, m.ChainBreaks, m.Gaps, m.GapRecords, m.StreamChanges,
		m.RejectedSources, m.LagRecords, m.Connected, m.SourcesByState}
}

// Describe implements prometheus.Collector.
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	for _, c := range m.collectors() {
		c.Describe(ch)
	}
}

// Collect implements prometheus.Collector.
func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	for _, c := range m.collectors() {
		c.Collect(ch)
	}
}

// forget drops a source's per-source series.
func (m *Metrics) forget(source string) {
	m.LagRecords.DeleteLabelValues(source)
	m.Connected.DeleteLabelValues(source)
}
