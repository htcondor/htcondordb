// Package metrics exposes an htcondordb catalog's per-table storage footprint and
// operational timing counters as Prometheus metrics, so an operator can watch the
// database's health -- and, crucially, see which part of the store is "blocking the
// world" -- without attaching a profiler. Metrics are computed live on each scrape
// from the catalog, so they never go stale.
package metrics

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/scheddsync"
)

const namespace = "htcondordb"

// Prometheus column-alias prefixes for materialized views: a group column aliased
// label_<x> becomes a Prometheus label <x>; a metric column aliased metric_<y> becomes a
// sample of the metric <view>_<y>. Columns without either prefix are not exported.
const (
	viewLabelPrefix  = "label_"
	viewMetricPrefix = "metric_"
)

// catalogCollector implements prometheus.Collector over a db.Catalog, emitting
// per-table storage gauges and operational timing counters. Reading on Collect
// (rather than caching) keeps the numbers exact and lock-scoped to the scrape.
type catalogCollector struct {
	cat *db.Catalog

	// storage gauges (label: table)
	ads      *prometheus.Desc
	arena    *prometheus.Desc
	used     *prometheus.Desc
	live     *prometheus.Desc
	dead     *prometheus.Desc
	segments *prometheus.Desc

	// operational timing counters (labels: table, op) -- a {seconds_total, ops_total}
	// pair per stall point, so a scraper derives rate() and mean latency (seconds/ops).
	opSeconds *prometheus.Desc
	opOps     *prometheus.Desc
	opMax     *prometheus.Desc

	// Archive-only backlog gauges. An append-only table never compacts, so its segment
	// count only grows, and every sealed segment costs an mmap at open (plus a second for
	// its sidecar). Running out of mappings is a fail-to-START, so segment count is the
	// signal worth alerting on -- and it is invisible without these, because an archive is
	// not one of cat.Tables().
	staleIndex *prometheus.Desc
	mappings   *prometheus.Desc
	// backfill is the archive segments whose index lacks an indexed attribute -- the work the
	// maintenance pass's index backfill has left. It falls as passes run and jumps when an
	// index is added; a value that never falls means the backfill is off or failing.
	backfill *prometheus.Desc
	// unresolved is the keys a table's delta-chain collapse could not materialize.
	unresolved *prometheus.Desc
}

func newCatalogCollector(cat *db.Catalog) *catalogCollector {
	tbl := []string{"table"}
	tblOp := []string{"table", "op"}
	return &catalogCollector{
		cat: cat,
		ads: prometheus.NewDesc(namespace+"_ads",
			"Number of live ads held, by table.", tbl, nil),
		arena: prometheus.NewDesc(namespace+"_arena_bytes",
			"Compressed arena bytes reserved for record storage (the dominant resident footprint), by table.", tbl, nil),
		used: prometheus.NewDesc(namespace+"_used_bytes",
			"Compressed bytes written into segments (live plus reclaimable dead), by table.", tbl, nil),
		live: prometheus.NewDesc(namespace+"_live_bytes",
			"Compressed bytes of live records, by table.", tbl, nil),
		dead: prometheus.NewDesc(namespace+"_dead_bytes",
			"Compressed bytes of superseded records reclaimable by compaction, by table.", tbl, nil),
		segments: prometheus.NewDesc(namespace+"_segments",
			"Number of arena segments, by table.", tbl, nil),
		opSeconds: prometheus.NewDesc(namespace+"_op_seconds_total",
			"Cumulative wall time spent in each store stall point (shard write lock wait/hold, segment allocation, durability sync, compaction/retrain/reindex/index backfill, snapshot lock hold and the wait behind it), by table and op.", tblOp, nil),
		opOps: prometheus.NewDesc(namespace+"_op_ops_total",
			"Cumulative number of times each store stall point ran, by table and op. Divide op_seconds_total by this for mean latency.", tblOp, nil),
		staleIndex: prometheus.NewDesc(namespace+"_stale_index_segments",
			"Sealed segments whose index was built under a superseded configuration and awaits rebuild, by table. Normally zero; a persistent non-zero value means a reindex is failing or never runs.", tbl, nil),
		mappings: prometheus.NewDesc(namespace+"_estimated_mmaps",
			"Estimated memory mappings a table holds: one per sealed segment plus one per sidecar. Compare against vm.max_map_count (65530 by default, shared process-wide across every table) -- exhausting it prevents the daemon from STARTING, not merely from querying.", tbl, nil),
		backfill: prometheus.NewDesc(namespace+"_index_backfill_pending_segments",
			"Sealed archive segments whose index lacks postings for an indexed attribute and so scan in full on it, by table. Rises when an index is added and falls as the maintenance backfill reaches older segments.", tbl, nil),
		opMax: prometheus.NewDesc(namespace+"_op_max_seconds",
			"Longest single occurrence of each store stall point (worst-case latency since start), by table and op. The mean (op_seconds_total/op_ops_total) hides tail stalls; this surfaces them.", tblOp, nil),
		unresolved: prometheus.NewDesc(namespace+"_store_unresolved_collapses",
			"Keys ending in a delta chain the store could not collapse for a reason a retry will not fix, by table -- usually a chain whose whole record is gone, so the key does not read. Each stays counted until the key is written whole or deleted. Zero on a healthy store.", tbl, nil),
	}
}

func (c *catalogCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.ads
	ch <- c.arena
	ch <- c.used
	ch <- c.live
	ch <- c.dead
	ch <- c.segments
	ch <- c.opSeconds
	ch <- c.opOps
	ch <- c.opMax
	ch <- c.staleIndex
	ch <- c.mappings
	ch <- c.backfill
	ch <- c.unresolved
}

func (c *catalogCollector) Collect(ch chan<- prometheus.Metric) {
	for _, name := range c.cat.Tables() {
		t, ok := c.cat.Table(name)
		if !ok {
			continue
		}
		st := t.Stats()
		gauge := func(d *prometheus.Desc, v float64) {
			ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, name)
		}
		gauge(c.ads, float64(st.Ads))
		gauge(c.arena, float64(st.ArenaBytes))
		gauge(c.used, float64(st.UsedBytes))
		gauge(c.live, float64(st.LiveBytes()))
		gauge(c.dead, float64(st.DeadBytes))
		gauge(c.segments, float64(st.Segments))
		gauge(c.unresolved, float64(t.UnresolvedCollapses()))

		c.collectOpStats(ch, name, t.OpStats())
	}

	// Archive (history) tables are a separate namespace in the catalog, so iterating
	// cat.Tables() alone silently omits them -- and they are exactly where segment count
	// matters, since an append-only table never compacts and its segments only accumulate.
	for _, name := range c.cat.ArchiveTables() {
		a, ok := c.cat.ArchiveTable(name)
		if !ok {
			continue
		}
		st := a.Stats()
		gauge := func(d *prometheus.Desc, v float64) {
			ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, name)
		}
		gauge(c.ads, float64(st.Ads))
		gauge(c.arena, float64(st.ArenaBytes))
		gauge(c.used, float64(st.UsedBytes))
		gauge(c.live, float64(st.LiveBytes()))
		gauge(c.dead, float64(st.DeadBytes))
		gauge(c.segments, float64(st.Segments))

		stale, sealed := a.StaleIndexSegments()
		gauge(c.staleIndex, float64(stale))
		// One mapping per sealed segment, plus one per sidecar once a query touches it.
		// Reported as the ceiling case, since that is the number that runs out.
		gauge(c.mappings, float64(sealed*2))
		pending, _ := a.IndexBackfillPending()
		gauge(c.backfill, float64(pending))

		c.collectOpStats(ch, name, a.OpStats())
	}
}

// collectOpStats emits the {seconds_total, ops_total, max_seconds} triple per stall point,
// shared by mutable and archive tables so both report timings on the same terms.
func (c *catalogCollector) collectOpStats(ch chan<- prometheus.Metric, name string, o db.OpStats) {
	for _, e := range opStatList(o) {
		ch <- prometheus.MustNewConstMetric(c.opOps, prometheus.CounterValue, float64(e.stat.Count), name, e.op)
		ch <- prometheus.MustNewConstMetric(c.opSeconds, prometheus.CounterValue, float64(e.stat.Nanos)/1e9, name, e.op)
		ch <- prometheus.MustNewConstMetric(c.opMax, prometheus.GaugeValue, float64(e.stat.MaxNanos)/1e9, name, e.op)
	}
}

// opStatList flattens a db.OpStats into (op-name, counter) pairs for the op= label.
func opStatList(o db.OpStats) []struct {
	op   string
	stat db.OpStat
} {
	return []struct {
		op   string
		stat db.OpStat
	}{
		{"shard_write_wait", o.ShardWriteWait},
		{"shard_write_hold", o.ShardWriteHold},
		{"segment_alloc", o.SegmentAlloc},
		{"sync", o.Sync},
		{"commit_sync", o.CommitSync},
		{"compact", o.Compact},
		{"retrain", o.Retrain},
		{"reindex", o.Reindex},
		{"index_backfill", o.IndexBackfill},
		{"snapshot_lock", o.SnapshotLock},
		{"snapshot_lock_wait", o.SnapshotLockWait},
	}
}

// viewCollector implements prometheus.Collector over a catalog's materialized views. Each
// view exports one sample per group: its label_* columns become Prometheus labels and its
// metric_* columns become gauges named <view>_<suffix>. Views (and their label sets) are
// dynamic, so Descs are built per scrape rather than up front, and this behaves as an
// unchecked collector (Describe emits nothing).
type viewCollector struct {
	cat *db.Catalog
}

func (c *viewCollector) Describe(chan<- *prometheus.Desc) {}

func (c *viewCollector) Collect(ch chan<- prometheus.Metric) {
	for _, name := range c.cat.Views() {
		backing, ok := c.cat.ViewBacking(name)
		if !ok {
			continue // a stale/failed view has no backing to scrape
		}
		v, ok := c.cat.View(name)
		if !ok {
			continue
		}
		spec := v.Spec()
		// A continuous aggregate is a time series recorded to an archive, not a
		// current-state gauge. Scraping its per-bucket rows would emit many samples of the
		// same metric with no distinguishing label (the time bucket is not a label_ column),
		// which the Prometheus registry rejects as duplicate series -- failing the whole
		// scrape. Skip it; it is read as a time series via SQL instead.
		if spec.IsContinuous() {
			continue
		}

		// Label columns: group columns whose alias carries the label_ prefix.
		type labelCol struct{ attr, key string }
		var labels []labelCol
		for _, g := range spec.Groups {
			if key, ok := strings.CutPrefix(g.Alias, viewLabelPrefix); ok {
				labels = append(labels, labelCol{attr: g.Alias, key: key})
			}
		}
		labelNames := make([]string, len(labels))
		for i, l := range labels {
			labelNames[i] = l.key
		}

		// Metric columns: aggregate columns whose alias carries the metric_ prefix.
		type metricCol struct {
			attr string
			desc *prometheus.Desc
		}
		var metricCols []metricCol
		for _, m := range spec.Metrics {
			if suffix, ok := strings.CutPrefix(m.Alias, viewMetricPrefix); ok {
				desc := prometheus.NewDesc(name+"_"+suffix,
					fmt.Sprintf("Materialized view %q metric %q.", name, suffix), labelNames, nil)
				metricCols = append(metricCols, metricCol{attr: m.Alias, desc: desc})
			}
		}
		if len(metricCols) == 0 {
			continue
		}

		backing.ForEach(func(ad *classad.ClassAd) bool {
			labelValues := make([]string, len(labels))
			for i, l := range labels {
				s, ok := ad.EvaluateAttrString(l.attr)
				if !ok {
					s = ad.EvaluateAttr(l.attr).String()
				}
				labelValues[i] = s
			}
			for _, mc := range metricCols {
				val, ok := ad.EvaluateAttrNumber(mc.attr)
				if !ok {
					continue
				}
				// NewConstMetric (not Must*) so an operator's invalid alias skips the
				// sample instead of aborting the whole scrape.
				if metric, err := prometheus.NewConstMetric(mc.desc, prometheus.GaugeValue, val, labelValues...); err == nil {
					ch <- metric
				}
			}
			return true
		})
	}
}

// sampleOutcomes accumulates the job resource-sampler's counters across sync sources so they are
// exported once per scrape rather than once per source (only the job source ever samples, and
// duplicate label sets are a gather error).
type sampleOutcomes scheddsync.MetricsStatus

func (o sampleOutcomes) add(m scheddsync.MetricsStatus) sampleOutcomes {
	o.Appended += m.Appended
	o.Throttled += m.Throttled
	o.Baseline += m.Baseline
	o.Resets += m.Resets
	o.InheritedCounters += m.InheritedCounters
	o.Deduped += m.Deduped
	o.AppendFailures += m.AppendFailures
	o.AfterEnd += m.AfterEnd
	o.ClockMix += m.ClockMix
	o.Stalled += m.Stalled
	o.Unchanged += m.Unchanged
	o.UnsampledBytes += m.UnsampledBytes
	o.UnsampledUnknown += m.UnsampledUnknown
	return o
}

func (o sampleOutcomes) byOutcome() map[string]int64 {
	return map[string]int64{
		"appended":      o.Appended,
		"throttled":     o.Throttled,
		"baseline":      o.Baseline,
		"reset":         o.Resets,
		"inherited":     o.InheritedCounters,
		"deduped":       o.Deduped,
		"append_failed": o.AppendFailures,
		"after_end":     o.AfterEnd,
		"clock_mix":     o.ClockMix,
		"stalled":       o.Stalled,
		"unchanged":     o.Unchanged,
	}
}

// syncCollector emits schedd-sync tailer health (label: kind, source) and the daemon-managed
// change-data exporter health (label: exporter, kind). Both are the "is anything falling behind"
// signals an operator alerts on -- lag_bytes climbing or an exporter's last_beat going stale.
// The source funcs are queried per scrape (an unchecked collector: Describe emits nothing) so a
// set that changes at runtime -- tailers restarted on reconfigure, exporters added via dbrpc --
// is always current.
type syncCollector struct {
	sources   func() []dbad.StatusSource
	exporters func() []dbad.ExporterStatus
	importers func() []dbad.ImporterStatus

	syncLag          *prometheus.Desc
	syncCaughtUp     *prometheus.Desc
	syncFileSize     *prometheus.Desc
	syncOffset       *prometheus.Desc
	syncLastTime     *prometheus.Desc
	syncResyncs      *prometheus.Desc
	syncAbsentKey    *prometheus.Desc
	syncTooDeep      *prometheus.Desc
	syncRepaired     *prometheus.Desc
	deltaFallback    *prometheus.Desc
	syncReconciles   *prometheus.Desc
	syncReconcileErr *prometheus.Desc
	syncConflicts    *prometheus.Desc
	syncConflictRec  *prometheus.Desc
	syncCommitSecs   *prometheus.Desc
	syncPollSecs     *prometheus.Desc
	syncReconcileSec *prometheus.Desc
	jobSamples       *prometheus.Desc
	jobUnsampled     *prometheus.Desc
	jobUnsampledUnk  *prometheus.Desc
	expUp            *prometheus.Desc
	expRestarts      *prometheus.Desc
	expIndexed       *prometheus.Desc
	expSkipped       *prometheus.Desc
	expInFlight      *prometheus.Desc
	expLastBeat      *prometheus.Desc
	impUp            *prometheus.Desc
	impRestarts      *prometheus.Desc
	impImported      *prometheus.Desc
	impTooDeep       *prometheus.Desc
	impNotExact      *prometheus.Desc
	impSchedds       *prometheus.Desc
	impFailures      *prometheus.Desc
	impLastBeat      *prometheus.Desc
	impLastCycle     *prometheus.Desc
}

func newSyncCollector(sources func() []dbad.StatusSource, exporters func() []dbad.ExporterStatus, importers func() []dbad.ImporterStatus) *syncCollector {
	sync := []string{"kind", "source"}
	exp := []string{"exporter", "kind"}
	imp := []string{"import_job"}
	return &syncCollector{
		sources:   sources,
		exporters: exporters,
		importers: importers,
		syncLag: prometheus.NewDesc(namespace+"_sync_lag_bytes",
			"Bytes the schedd-sync tailer is behind the source file (live: source size minus committed offset; the whole file when the offset was read in a file the path no longer names or is past its end), by kind and source. A climbing value means the sync is falling behind.", sync, nil),
		syncCaughtUp: prometheus.NewDesc(namespace+"_sync_caught_up",
			"1 if the schedd-sync tailer has consumed the source file to EOF, else 0, by kind and source. 0 while its offset was read in a file the path no longer names.", sync, nil),
		syncFileSize: prometheus.NewDesc(namespace+"_sync_file_bytes",
			"Current size of the source file the schedd-sync tailer is following, by kind and source.", sync, nil),
		syncOffset: prometheus.NewDesc(namespace+"_sync_offset_bytes",
			"Committed byte offset the schedd-sync tailer has durably consumed, by kind and source.", sync, nil),
		syncLastTime: prometheus.NewDesc(namespace+"_sync_last_timestamp_seconds",
			"Unix time of the schedd-sync tailer's last successful sync, by kind and source. Staleness (now minus this) flags a wedged tailer.", sync, nil),
		syncResyncs: prometheus.NewDesc(namespace+"_sync_resyncs_total",
			"Number of full resyncs the history tailer has performed (a gap/rotation was detected), by kind and source.", sync, nil),
		syncAbsentKey: prometheus.NewDesc(namespace+"_sync_setattr_absent_key_total",
			"Set/DeleteAttribute ops the schedd-sync tailer applied to a key not present in its view, by kind and source. Each fabricates an identity-less 'orphan' ad (only the update's attributes); a valid log writes a key's NewClassAd first, so this should be ~0. A climbing value localizes partial-ad churn to updates landing on unresolvable keys.", sync, nil),
		syncTooDeep: prometheus.NewDesc(namespace+"_sync_too_deep_total",
			"Values the schedd-sync tailer dropped because they nest deeper than the store can hold, by kind and source: attribute values on the job_queue.log source (the rest of the job is still mirrored), whole records on the history and epoch sources. The refusal is permanent, so the tailer skips the value instead of retrying; a non-zero value names data the mirror does not have.", sync, nil),
		syncRepaired: prometheus.NewDesc(namespace+"_sync_repaired_keys_total",
			"Keys the store held but could not read that the schedd-sync tailer wrote whole from the source log, by kind and source. Such a key refuses every update until it is written whole; a reconcile rewrites each one it finds, and the tailer rewrites one after an update to it is refused. Nonzero means the store lost the record behind those keys; the mirror has since been corrected.", sync, nil),
		deltaFallback: prometheus.NewDesc(namespace+"_delta_fallback_total",
			"Patch writes that did NOT store a delta record, by reason. \"removal\": the write deleted an attribute, which a delta cannot express. \"bound\": the key's chain reached DeltaMax. \"no_base\": no whole record to chain to (a create). \"ineligible\": delta records not in use for the write. \"unreadable_base\": REFUSED -- the key was present but its current record could not be read; before that refusal existed each of these stored the transaction's attributes as a whole record, producing an identity-less row (no ClusterId/JobStatus/Key). A climbing unreadable_base means the store is failing to resolve keys it holds.",
			[]string{"reason"}, nil),
		jobSamples: prometheus.NewDesc(namespace+"_job_metrics_samples_total",
			"Job resource-usage observations by outcome. \"appended\": written to the job_metrics archive. \"throttled\": dropped by HTCONDORDB_JOB_METRICS_MIN_INTERVAL (never a state change or a run endpoint). \"baseline\": written with no derived rates because there was no usable predecessor -- a run's first sample or the first after a restart. \"reset\": a rate was suppressed because its counter went backwards, which means HTCondor reset a counter in a way the sampler does not model; a climbing value is a bug signal, not a workload signal. \"inherited\": a new run was still carrying the previous run's counters when first observed. \"deduped\": skipped as already present while replaying the log after a restart. \"append_failed\": the archive rejected the write.",
			[]string{"outcome"}, nil),
		jobUnsampled: prometheus.NewDesc(namespace+"_job_metrics_unsampled_bytes_total",
			"Bytes of job_queue.log applied to the mirror without being sampled into job_metrics: commits past the tailer's position that a reconcile replayed, or that a compaction replaced before the tailer read them and that the schedd's saved copy could not supply. Non-zero means samples, possibly a run's terminal sample, are missing.", nil, nil),
		jobUnsampledUnk: prometheus.NewDesc(namespace+"_job_metrics_unsampled_unknown_total",
			"Compactions after which it is not known whether commits went unsampled: the replaced log could not be measured or read (the daemon was down across the compaction and the schedd kept no saved copy, MAX_JOB_QUEUE_LOG_ROTATIONS = 0).", nil, nil),
		syncReconciles: prometheus.NewDesc(namespace+"_sync_reconciles_total",
			"Full reconcile-reload runs the schedd-sync tailer has performed (replay + sweep), by kind and source. Expected to be rare (about one per source-file compaction).", sync, nil),
		syncReconcileErr: prometheus.NewDesc(namespace+"_sync_reconcile_failures_total",
			"Reconcile-reload runs that did not finish (an error, or shutdown), by kind and source. Each is run again, backing off from one second to five minutes while it keeps failing.", sync, nil),
		syncConflicts: prometheus.NewDesc(namespace+"_sync_commit_conflicts_total",
			"Incremental commits the schedd-sync tailer lost to another writer in the process (a write-write conflict), by kind and source. Each is re-applied from the last saved position: the first at once, then after a backoff from one second to thirty.", sync, nil),
		syncConflictRec: prometheus.NewDesc(namespace+"_sync_conflict_reconciles_total",
			"Full reconcile-reload runs started because incremental commits kept conflicting at one position (see sync_commit_conflicts_total), by kind and source. Also counted in sync_reconciles_total.", sync, nil),
		syncCommitSecs: prometheus.NewDesc(namespace+"_sync_commit_seconds_total",
			"Cumulative wall-clock seconds the schedd-sync tailer spent in incremental commits, by kind and source. rate() rising during a behind period (vs poll_seconds) means the tailer is commit-bound -- a DB-side stall (fsync spike, write-lock contention, a Truncate/Restore holding the DB lock); cross-check the op_seconds_total{op=\"commit_sync\"/\"snapshot_lock\"/...} series.", sync, nil),
		syncPollSecs: prometheus.NewDesc(namespace+"_sync_poll_seconds_total",
			"Cumulative wall-clock seconds the schedd-sync tailer spent in poll passes (read+apply+commit+probe), by kind and source. poll_seconds - commit_seconds - reconcile_seconds is the read/apply time.", sync, nil),
		syncReconcileSec: prometheus.NewDesc(namespace+"_sync_reconcile_seconds_total",
			"Cumulative wall-clock seconds the schedd-sync tailer spent in full reconcile reloads (a source rotation/compaction forces a non-incremental replay), by kind and source. A behind period that lines up with rate(reconcile_seconds) rising is the schedd compacting its log, not a DB stall.", sync, nil),
		expUp: prometheus.NewDesc(namespace+"_exporter_up",
			"1 if the daemon-managed change-data exporter process is running, else 0, by exporter and kind.", exp, nil),
		expRestarts: prometheus.NewDesc(namespace+"_exporter_restarts_total",
			"Number of times the daemon has restarted this exporter (crash or wedged-liveness), by exporter and kind.", exp, nil),
		expIndexed: prometheus.NewDesc(namespace+"_exporter_docs_indexed_total",
			"Cumulative documents/records the exporter has delivered downstream, by exporter and kind.", exp, nil),
		expSkipped: prometheus.NewDesc(namespace+"_exporter_docs_skipped_total",
			"Cumulative documents/records the exporter dropped (untransformable), by exporter and kind.", exp, nil),
		expInFlight: prometheus.NewDesc(namespace+"_exporter_in_flight",
			"Documents/records the exporter has sent but not yet had acknowledged downstream, by exporter and kind.", exp, nil),
		expLastBeat: prometheus.NewDesc(namespace+"_exporter_last_beat_timestamp_seconds",
			"Unix time of the exporter's last liveness/progress beat, by exporter and kind. Staleness (now minus this) is what the daemon's liveness monitor restarts on.", exp, nil),
		impUp: prometheus.NewDesc(namespace+"_import_job_up",
			"1 if the daemon-managed history-import runner process is running, else 0, by import_job.", imp, nil),
		impRestarts: prometheus.NewDesc(namespace+"_import_job_restarts_total",
			"Number of times the daemon has restarted this history-import runner (crash or wedged-liveness), by import_job.", imp, nil),
		impImported: prometheus.NewDesc(namespace+"_import_job_imported_total",
			"Cumulative history records this runner has imported since it started, by import_job.", imp, nil),
		impTooDeep: prometheus.NewDesc(namespace+"_import_job_skipped_too_deep_total",
			"Cumulative history records this runner passed over because a value in them nests deeper than the archive can hold, by import_job. The refusal is permanent, so the runner advances past the record rather than stopping on it; a non-zero value names records the archive does not have.", imp, nil),
		impNotExact: prometheus.NewDesc(namespace+"_import_job_skipped_not_exact_total",
			"Cumulative history records this runner passed over because a value in them -- a string holding a newline, for one -- cannot be carried exactly by the archive append it writes through, by import_job. The refusal is permanent, so the runner advances past the record rather than storing a changed value; a non-zero value names records the archive does not have.", imp, nil),
		impSchedds: prometheus.NewDesc(namespace+"_import_job_last_cycle_schedds",
			"Schedds imported in the runner's last cycle, by import_job.", imp, nil),
		impFailures: prometheus.NewDesc(namespace+"_import_job_last_cycle_failures",
			"Schedds that errored in the runner's last cycle, by import_job. A persistently non-zero value flags an unreachable schedd.", imp, nil),
		impLastBeat: prometheus.NewDesc(namespace+"_import_job_last_beat_timestamp_seconds",
			"Unix time of the runner's last liveness beat, by import_job. Staleness (now minus this) is what the daemon's liveness monitor restarts on.", imp, nil),
		impLastCycle: prometheus.NewDesc(namespace+"_import_job_last_cycle_timestamp_seconds",
			"Unix time of the runner's last completed import cycle, by import_job.", imp, nil),
	}
}

func (c *syncCollector) Describe(chan<- *prometheus.Desc) {}

func (c *syncCollector) Collect(ch chan<- prometheus.Metric) {
	// Process-wide (not per source): the delta counters live at package level in classad.
	d := dbad.CurrentDeltaStat()
	for reason, v := range map[string]int64{
		"removal":         d.Removal,
		"bound":           d.Bound,
		"no_base":         d.NoBase,
		"ineligible":      d.Ineligible,
		"unreadable_base": d.UnreadableBase,
	} {
		ch <- prometheus.MustNewConstMetric(c.deltaFallback, prometheus.CounterValue, float64(v), reason)
	}
	var samples sampleOutcomes
	if c.sources != nil {
		for _, s := range dbad.LiveStatuses(c.sources) {
			g := func(d *prometheus.Desc, v float64) {
				ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, s.Kind, s.Source)
			}
			g(c.syncLag, float64(s.LagBytes))
			g(c.syncCaughtUp, b2f(s.CaughtUp))
			g(c.syncFileSize, float64(s.FileSize))
			g(c.syncOffset, float64(s.Offset))
			if !s.LastSync.IsZero() {
				g(c.syncLastTime, float64(s.LastSync.Unix()))
			}
			ch <- prometheus.MustNewConstMetric(c.syncResyncs, prometheus.CounterValue, float64(s.Resyncs), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncAbsentKey, prometheus.CounterValue, float64(s.SetAttrAbsentKey), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncTooDeep, prometheus.CounterValue, float64(s.TooDeep), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncRepaired, prometheus.CounterValue, float64(s.Repaired), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncReconciles, prometheus.CounterValue, float64(s.Reconciles), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncReconcileErr, prometheus.CounterValue, float64(s.ReconcileFailures), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncConflicts, prometheus.CounterValue, float64(s.CommitConflicts), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncConflictRec, prometheus.CounterValue, float64(s.ConflictReconciles), s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncCommitSecs, prometheus.CounterValue, s.CommitSeconds, s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncPollSecs, prometheus.CounterValue, s.PollSeconds, s.Kind, s.Source)
			ch <- prometheus.MustNewConstMetric(c.syncReconcileSec, prometheus.CounterValue, s.ReconcileSeconds, s.Kind, s.Source)
			// Sampler counters are labelled by OUTCOME only, not by (kind, source): only the job
			// source samples, so a per-source series would carry no extra information -- and one
			// per source would mean several series with identical label values, which the
			// registry rejects at gather time. Summed here, emitted once below.
			samples = samples.add(s.Metrics)
		}
		for outcome, v := range samples.byOutcome() {
			ch <- prometheus.MustNewConstMetric(c.jobSamples, prometheus.CounterValue, float64(v), outcome)
		}
		ch <- prometheus.MustNewConstMetric(c.jobUnsampled, prometheus.CounterValue, float64(samples.UnsampledBytes))
		ch <- prometheus.MustNewConstMetric(c.jobUnsampledUnk, prometheus.CounterValue, float64(samples.UnsampledUnknown))
	}
	if c.exporters != nil {
		for _, e := range c.exporters() {
			g := func(d *prometheus.Desc, v float64) {
				ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, e.Name, e.Kind)
			}
			g(c.expUp, b2f(e.Running))
			ch <- prometheus.MustNewConstMetric(c.expRestarts, prometheus.CounterValue, float64(e.Restarts), e.Name, e.Kind)
			ch <- prometheus.MustNewConstMetric(c.expIndexed, prometheus.CounterValue, float64(e.DocsIndexed), e.Name, e.Kind)
			ch <- prometheus.MustNewConstMetric(c.expSkipped, prometheus.CounterValue, float64(e.DocsSkipped), e.Name, e.Kind)
			g(c.expInFlight, float64(e.InFlight))
			if !e.LastBeat.IsZero() {
				g(c.expLastBeat, float64(e.LastBeat.Unix()))
			}
		}
	}
	if c.importers != nil {
		for _, im := range c.importers() {
			g := func(d *prometheus.Desc, v float64) {
				ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, im.Name)
			}
			g(c.impUp, b2f(im.Running))
			ch <- prometheus.MustNewConstMetric(c.impRestarts, prometheus.CounterValue, float64(im.Restarts), im.Name)
			ch <- prometheus.MustNewConstMetric(c.impImported, prometheus.CounterValue, float64(im.ImportedTotal), im.Name)
			ch <- prometheus.MustNewConstMetric(c.impTooDeep, prometheus.CounterValue, float64(im.SkippedTooDeepTotal), im.Name)
			ch <- prometheus.MustNewConstMetric(c.impNotExact, prometheus.CounterValue, float64(im.SkippedNotExactTotal), im.Name)
			g(c.impSchedds, float64(im.Schedds))
			g(c.impFailures, float64(im.Failures))
			if !im.LastBeat.IsZero() {
				g(c.impLastBeat, float64(im.LastBeat.Unix()))
			}
			if !im.LastCycle.IsZero() {
				g(c.impLastCycle, float64(im.LastCycle.Unix()))
			}
		}
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// behindSampleInterval is how often the behindTracker samples source state to integrate
// time-behind. Short so a brief behind episode between Prometheus scrapes is still counted;
// cheap (in-memory status snapshots plus one stat per source).
const behindSampleInterval = time.Second

// sourceKey identifies a sync source for the time-behind accumulator.
type sourceKey struct{ kind, source string }

// behindTracker integrates, per sync source, the wall-clock time the source is NOT caught up
// (the caught-up definition is dbad.LiveStatuses': a small residual lag AND a fresh sync). It
// answers "how much time has the mirror spent behind" -- a question a point-in-time lag gauge
// cannot: rate() of the counter is the fraction of time behind, and its delta over a range is the
// seconds behind in that range.
//
// Prometheus pulls, so nothing runs between scrapes; a background sampler (Run) accumulates the
// integral at behindSampleInterval, and Collect folds in the sliver since the last sample so a
// scrape is never stale. Sampling on a fixed cadence (not only per scrape) is what lets it count a
// behind episode that starts and ends entirely between two scrapes.
type behindTracker struct {
	sources func() []dbad.StatusSource
	desc    *prometheus.Desc

	mu       sync.Mutex
	total    map[sourceKey]float64 // cumulative seconds behind
	lastTick time.Time
}

func newBehindTracker(sources func() []dbad.StatusSource) *behindTracker {
	return &behindTracker{
		sources: sources,
		total:   map[sourceKey]float64{},
		desc: prometheus.NewDesc(namespace+"_sync_behind_seconds_total",
			"Cumulative wall-clock seconds the schedd-sync tailer has spent NOT caught up (a real lag or a stalled sync), by kind and source. rate() gives the fraction of time behind; the counter's delta over a range gives the seconds behind in that range.",
			[]string{"kind", "source"}, nil),
	}
}

// sample adds the time since the previous sample to every source currently behind, and ensures a
// series exists (at its current total) for every source seen -- so a caught-up source still
// reports 0 rather than being absent.
func (b *behindTracker) sample(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var dt float64
	if !b.lastTick.IsZero() {
		dt = now.Sub(b.lastTick).Seconds()
	}
	b.lastTick = now
	if b.sources == nil {
		return
	}
	for _, s := range dbad.LiveStatuses(b.sources) {
		if s.Kind == "" {
			continue // not yet reporting
		}
		k := sourceKey{s.Kind, s.Source}
		cur := b.total[k] // 0 if unseen; also registers the series
		if dt > 0 && !s.CaughtUp {
			cur += dt
		}
		b.total[k] = cur
	}
}

// Run samples on a fixed cadence until ctx is cancelled.
func (b *behindTracker) Run(ctx context.Context) {
	b.sample(time.Now()) // seed lastTick so the first interval is measured, not counted
	t := time.NewTicker(behindSampleInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			b.sample(now)
		}
	}
}

func (b *behindTracker) Describe(chan<- *prometheus.Desc) {}

func (b *behindTracker) Collect(ch chan<- prometheus.Metric) {
	b.sample(time.Now()) // fold the sliver since the last tick so the scrape is current
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, v := range b.total {
		ch <- prometheus.MustNewConstMetric(b.desc, prometheus.CounterValue, v, k.kind, k.source)
	}
}

// requestPanics reads dbrpc's process-wide count of reads failed by a contained panic. A variable so a
// test can stand in a nonzero count: nothing outside dbrpc can make a read panic.
var requestPanics = dbrpc.RequestPanics

// Handler returns an http.Handler serving Prometheus metrics for the catalog: the
// per-table storage gauges and operational timing counters above, the materialized-view
// gauges, the schedd-sync + exporter health gauges, plus the standard Go runtime and process
// (RSS, open FDs, ...) collectors. sources, exporters, and importers may be nil (their metric
// families are then simply absent). It uses a private registry so it can be mounted without
// global-registry collisions.
//
// extra collectors (a federation hub's metrics, say) are registered alongside.
func Handler(ctx context.Context, cat *db.Catalog, sources func() []dbad.StatusSource, exporters func() []dbad.ExporterStatus, importers func() []dbad.ImporterStatus, extra ...prometheus.Collector) http.Handler {
	// Integrate per-source time-behind in the background (Prometheus runs nothing between scrapes),
	// stopped when ctx is cancelled. Registered as its own collector so the counter carries the
	// same kind/source labels as the sync gauges.
	behind := newBehindTracker(sources)
	go behind.Run(ctx)

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		behind,
		// Store integrity, deliberately process-wide rather than per table: it counts bucket-chain links that
		// named a segment the shard does not have, which is a segment-LIFETIME bug -- a reader walking a
		// mapping it did not hold alive -- and not a property of any one table's data.
		//
		// Zero on a healthy store. Nonzero means a chain walk terminated early instead of panicking, so a
		// lookup may have missed a key that exists: a wrong answer rather than a crash. Alert on any increase,
		// not on a threshold.
		//
		// A counter by nature, exported as a gauge because the value is read from the library on scrape rather
		// than accumulated here; _total keeps the name honest about its monotonicity.
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "htcondordb_store_corrupt_chain_links_total",
			Help: "Bucket-chain links naming a segment the shard does not have. Nonzero indicates a segment-lifetime bug; a lookup may have missed an existing key.",
		}, func() float64 { return float64(collections.CorruptChainLinks()) }),
		// Reads failed because serving them panicked. The server contains a panicking read to that
		// one request -- the client gets an internal error and every other connection keeps being
		// served -- so the daemon staying up is no longer the signal that nothing went wrong. Each
		// one is a bug, logged at error level with its stack; alert on any increase.
		//
		// Process-wide, like the counter it reads: dbrpc counts across every server in the process.
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "htcondordb_dbrpc_request_panics_total",
			Help: "Read requests failed because serving them panicked. Each is a server bug; the daemon log holds the panic and its stack.",
		}, func() float64 { return float64(requestPanics()) }),
		// Delta-chain upkeep, process-wide because classad counts it at package level. Both only
		// ever rise, so they are counters, read from classad on each scrape.
		//
		// A reclaim keeps a dead segment when a key ending in a delta still has a version in it, and
		// frees it once that chain is collapsed. A healthy store counts some: a delta written after
		// the collapse that runs before the reclaim keeps its segment. A count that climbs while the
		// store is quiet means chains are not being collapsed.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "htcondordb_store_reclaim_kept_for_delta_chains_total",
			Help: "Times a reclaim left a dead segment in place because a key ending in a delta chain still had a version in it. Each is reclaimed once that chain is collapsed. A healthy store counts some, from deltas written between the collapse and the reclaim; a value that climbs while the store is quiet means chains are not being collapsed.",
		}, func() float64 { return float64(collections.ReclaimKeptForDeltaChains()) }),
		// A delta read refused because a version between the chain's whole record and its newest
		// record could not be found. Such a key reads as absent until it is written whole, which for
		// the jobs mirror is what htcondordb_sync_repaired_keys_total counts.
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "htcondordb_store_delta_chain_gaps_unclosed_total",
			Help: "Delta reads refused because a version between the chain's whole record and its newest record could not be found. The key reads as absent until it is written whole. Zero on a healthy store.",
		}, func() float64 { return float64(db.DeltaChainGapsUnclosed()) }),
		newCatalogCollector(cat),
		&viewCollector{cat: cat},
		newSyncCollector(sources, exporters, importers),
		newStoreDiagCollector(),
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	reg.MustRegister(extra...)
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}
