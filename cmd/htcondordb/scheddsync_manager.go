package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/dustin/go-humanize"

	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/scheddsync"
	"github.com/htcondor/htcondordb/server"
	"github.com/htcondor/htcondordb/syncstatus"
)

// scheddSyncManager owns the schedd-sync tailers so their configuration
// (HTCONDORDB_SYNC_SCHEDD, JOB_QUEUE_LOG/HTCONDORDB_JOB_QUEUE_LOG,
// HISTORY/HTCONDORDB_HISTORY) can be applied on condor_reconfig without a daemon
// restart -- mirroring how the authorization policy already reloads. The tailers
// read their paths once when they start, so a path change means stopping the old
// tailers and starting new ones.
type scheddSyncManager struct {
	parent context.Context
	svc    *server.Service
	logger *slog.Logger

	mu        sync.Mutex
	cancel    context.CancelFunc  // cancels the running tailers; nil when stopped
	done      chan struct{}       // closed once the running tailers have exited
	current   scheddSyncSettings  // settings the running tailers were started with
	sources   []dbad.StatusSource // live sources for the collector ad
	resyncers map[string]resyncer // "jobs"/"history" -> the running tailer, for on-demand resync
	// histSyncs maps an archive table ("history", "epoch_history") to the tailer that fills it,
	// for an operator truncate routed through the owner (Truncate).
	histSyncs map[string]*scheddsync.HistorySync
}

// jobQueueTables are the mutable tables the job_queue.log tailer maintains.
var jobQueueTables = []string{"jobs", "users", "jobsets", "clusters", "header", "clusterprivate", "logmeta"}

// ownedTables lists every table the tailers configured by s write, for the ownership registry.
// It must match what launch creates: a table missing here is writable by remote peers while the
// tailer mirrors into it.
func (s scheddSyncSettings) ownedTables() []string {
	if !s.enabled {
		return nil
	}
	// The heartbeat table is written whenever schedd sync runs (launch creates it first): a remote
	// write would forge the freshness a hub computes from it, and a drop would pull it out from
	// under the writer.
	out := []string{syncstatus.Table}
	if s.jobLog != "" {
		out = append(out, jobQueueTables...)
		if s.metricsEnabled {
			out = append(out, scheddsync.DefaultJobMetricsTable)
		}
	}
	if s.histFile != "" {
		out = append(out, "history")
	}
	if s.epochFile != "" {
		out = append(out, "epoch_history")
	}
	return out
}

// owners is the server's ownership registry (nil in tests that build a bare manager).
func (m *scheddSyncManager) owners() *server.TableOwners {
	if m.svc == nil {
		return nil
	}
	return m.svc.Owners()
}

// Truncate empties an owned table on the operator's behalf (DBSyncControl "truncate"), coherently
// with the tailer that fills it: a history/epoch archive is wiped and re-read from its file by
// its own tailer (scheddsync.HistorySync.Truncate); the job_metrics archive is wiped (its samples
// cannot be re-derived, and the sampler appends on). The job_queue.log tables are refused: they
// are a projection of the log, and emptying them would only hide jobs until the next update --
// .resync jobs rebuilds them from the current log instead, and the syncstatus heartbeat has nothing
// to empty. Returns a note for the operator.
func (m *scheddSyncManager) Truncate(ctx context.Context, table string) (string, error) {
	m.mu.Lock()
	hs := m.histSyncs[strings.ToLower(table)]
	metrics := m.current.jobLog != "" && m.current.metricsEnabled
	m.mu.Unlock()

	switch t := strings.ToLower(table); {
	case hs != nil:
		if err := hs.Truncate(ctx); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s truncated; schedd sync is re-reading its file from the start", t), nil
	case t == scheddsync.DefaultJobMetricsTable && metrics:
		arch, ok := m.svc.Catalog().ArchiveTable(scheddsync.DefaultJobMetricsTable)
		if !ok {
			return "", fmt.Errorf("the %s archive does not exist", t)
		}
		arch.Truncate()
		m.logger.Warn("schedd-sync: job_metrics archive truncated by operator")
		return fmt.Sprintf("%s truncated; sampling continues from now (past samples are not re-derived)", t), nil
	case t == syncstatus.Table:
		return "", fmt.Errorf("table %q holds the one heartbeat row schedd sync rewrites every %s for a federation hub; "+
			"there is nothing to empty, and it would be rewritten at the next heartbeat", t, m.heartbeatInterval())
	case slices.Contains(jobQueueTables, t):
		return "", fmt.Errorf("table %q is mirrored from job_queue.log by schedd sync and cannot be emptied on its own "+
			"(it would only hide jobs until the schedd next touched them); run `.resync jobs` to rebuild it from the current log", t)
	}
	return "", fmt.Errorf("table %q is not maintained by schedd sync", table)
}

// heartbeatInterval is the running syncstatus cadence, for operator messages.
func (m *scheddSyncManager) heartbeatInterval() time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.syncStatusInterval > 0 {
		return m.current.syncStatusInterval
	}
	return syncstatus.DefaultInterval
}

// resyncer is a running sync a caller can ask to re-read its source from scratch.
type resyncer interface{ Resync() }

// archiveBackfillHook, when non-nil, is invoked at the start of the index-backfill goroutine. A
// test-only seam to make an in-flight backfill observable/controllable (e.g. to prove Stop joins
// it). Nil in production.
var archiveBackfillHook func()

// Resync asks the named tailer ("jobs" or "history") to re-read its source non-destructively on
// its next poll. It errors if schedd-sync is disabled or the target is unknown.
func (m *scheddSyncManager) Resync(target string) error {
	m.mu.Lock()
	r, ok := m.resyncers[target]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("no such schedd-sync target %q (want jobs, history, or epoch, and it must be enabled)", target)
	}
	r.Resync()
	return nil
}

// ResyncTargets returns the currently-resyncable schedd-sync targets (for validation/help).
func (m *scheddSyncManager) ResyncTargets() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.resyncers))
	for name := range m.resyncers {
		out = append(out, name)
	}
	return out
}

// runGuardedTailer runs a tailer's Run with panic recovery, so a bug in one syncer degrades
// that syncer instead of crashing the whole daemon. Crashing is doubly costly here: it also
// skips the DB's clean-shutdown checkpoint, so the next start pays the full archive-open scan.
// A tailer that panics stays down until the next daemon restart -- deliberately not
// auto-restarted, since a persistently panicking tailer would otherwise spin in a tight loop.
func (m *scheddSyncManager) runGuardedTailer(ctx context.Context, name string, run func(context.Context) error) {
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error("schedd-sync tailer panicked; stopping it, daemon stays up",
				"tailer", name, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
		}
	}()
	if err := run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		m.logger.Warn("schedd-sync tailer exited with error", "tailer", name, "err", err.Error())
	}
}

// defaultArchiveCategoricalAttrs is the federation hub's job_metrics categorical index list when
// HTCONDORDB_JOB_METRICS_CATEGORICAL_ATTRS is unset (see federate_manager.go). The schedd-sync
// tables take their built-in sets from scheddsync_indexes.go instead, and read that knob as
// additions to them.
const defaultArchiveCategoricalAttrs = "Owner"

// defaultHistorySchemaRequireAttrs are required in the history archive's columnar schema on top
// of defaultSchemaRequireAttrs when HTCONDORDB_SCHEMA_REQUIRE_ATTRS is unset.
//
// CompletionDate is what history is most often bounded and aggregated by -- the recent list, the
// goodput panel, MIN/COUNT over a window -- and without a columnar slot every one of those reads
// rebuilds each record to find it: on a production history of 5.26M jobs, MIN(CompletionDate)
// took 2m22s and a COUNT bounded by it 35s. It is not in the shared list because the other tables
// it applies to would pay a slot for nothing: an epoch record has no CompletionDate, and in the
// live queue only the few completed-but-not-yet-removed jobs do.
//
// The other attributes history is filtered on are set on every record (QDate, ClusterId, ProcId,
// JobStatus, Owner at submit; EnteredHistoryTime at ingest), so presence alone admits them.
const defaultHistorySchemaRequireAttrs = "CompletionDate"

// defaultEpochSchemaRequireAttrs are required in the epoch archive's columnar schema on top of
// defaultSchemaRequireAttrs when HTCONDORDB_SCHEMA_REQUIRE_ATTRS is unset.
//
// VacateReasonCode is how the epoch archive is searched for runs that were stopped: "why were
// jobs evicted or held in the last day" filters on `VacateReasonCode isnt undefined` and groups by
// it. Only the runs that were stopped carry it -- about one epoch in ten on a production access
// point -- so the presence floor never admits it, and the filter can then be decided for no
// record without decompressing it: a 24h window of 140k epochs took 3.3s to return 15k. With a
// slot, the nine in ten without it are rejected from the column.
const defaultEpochSchemaRequireAttrs = "VacateReasonCode"

// defaultSchemaRequireAttrs are the attributes required in the columnar schema when
// HTCONDORDB_SCHEMA_REQUIRE_ATTRS is unset.
//
// A columnar field is otherwise admitted on PRESENCE: an attribute has to appear in ~90% of
// sampled ads. That is the right rule for a population of like records and the wrong one for a
// job table, because a job ad's shape is a function of how far the job got. Everything below is
// written by the shadow or the starter, so it exists only once a job has RUN -- and the same
// table holds every job that was idle, held or removed before it ever ran. DiskUsage and
// ImageSize clear the floor on their own (they are set at submit), so requiring them changes
// nothing and is listed anyway, because the set is meant to read as "the resource-usage
// attributes", not as a list of the ones that happened to need help this year.
//
// These are the attributes dashboards and `condor_history` summaries read: without a slot they
// sit in the cold tail, where every read of one decompresses the record.
//
// MemoryUsage is here although its value is usually an EXPRESSION: the starter writes
// `((ResidentSetSize + 1023) / 1024)` (its MEMORY_USAGE_METRIC default) and the shadow passes it
// through, so the attribute has no dominant literal. An expression cannot move into a column -- it
// stays in the record and its cell is escaped -- but when it reads nothing except the record itself
// (every attribute it names is present; no TARGET, clock or randomness), its value is computed once,
// when the segment is columnarized, and kept beside the column. COUNT/MIN/MAX/SUM, a bucketed GROUP
// BY and TopK read that value instead of the record, and the schema derivation counts such a cell as
// the kind it computes to, so the field is an int column like the rest of this list. A cell that does
// not qualify (no ResidentSetSize to compute from) is evaluated from its record, which is how every
// read of MemoryUsage went before.
//
// It has to be required to get that: on a production history it is present in about three records
// in four, under the presence floor, and a secondary (group) schema that picks it up instead carries
// no computed values. It is in the shared list, the live jobs table included, because the slot costs
// next to nothing where the attribute is absent: on a jobs table built from 12k real ads with 10% to
// 60% of the jobs having run, requiring it grew the store by under 1%, and took COUNT(*) WHERE
// MemoryUsage > 4095, MAX(MemoryUsage) and a GROUP BY on it from 200-490 ms of per-record evaluation
// to 7-12 ms read from the columns.
const defaultSchemaRequireAttrs = "ResidentSetSize, ProportionalSetSize, CurrentResidentSetSize, " +
	"MemoryUsage, ImageSize, DiskUsage, RemoteWallClockTime, CommittedTime, RemoteUserCpu, " +
	"RemoteSysCpu, BytesSent, BytesRecvd"

// scheddSyncSettings is the resolved, comparable configuration of the tailers. Every field
// must stay comparable -- apply() reconciles by struct equality -- so attribute lists are
// carried as their canonical config strings and split at the point of use.
type scheddSyncSettings struct {
	enabled   bool
	jobLog    string
	histFile  string
	epochFile string
	posDir    string
	// saveInterval throttles how often the job syncer rewrites its resume position file on the
	// steady append path (0 = every batch). A crash re-applies at most this much of the log,
	// idempotently; rotation and clean shutdown always checkpoint.
	saveInterval time.Duration
	// pollInterval is how often each tailer checks its source, and idleMaxInterval caps the
	// backoff applied while that source is quiet. Both were fixed constants; a deployment that
	// wants a less chatty mirror (or a more responsive one) had no way to say so.
	pollInterval    time.Duration
	idleMaxInterval time.Duration
	// disableNotify turns off the filesystem watch that wakes a tailer before its next
	// scheduled poll. The watch never changes what gets noticed, only how soon, so this is
	// an escape hatch for a host where inotify misbehaves -- not a tuning knob.
	disableNotify bool
	// passMaxBytes, passMaxDuration and drainMaxPercent are passed to the job syncer as is: 0
	// takes its default, negative turns the bound off.
	passMaxBytes    int64
	passMaxDuration time.Duration
	drainMaxPercent int

	// History-archive tuning. archiveSegSize applies only when the archive is first
	// created (archiveconfig.json is authoritative on reopen); the index attributes and the
	// row-group budget are applied to an existing archive at startup. See launch.
	archiveSegSize int
	// archiveRowGroupBytes is the uncompressed record-bytes budget for one columnar row group.
	// 0 leaves the archive's own default (or whatever it was last set to) alone.
	archiveRowGroupBytes int
	archiveCatAttrs      string
	archiveValAttrs      string
	// schemaRequireAttrs names the attributes the columnar schema must carry whatever their
	// presence rate (HTCONDORDB_SCHEMA_REQUIRE_ATTRS). Applied to the jobs table;
	// historySchemaRequireAttrs and epochSchemaRequireAttrs are the archives', which by default
	// add defaultHistorySchemaRequireAttrs and defaultEpochSchemaRequireAttrs. Carried as
	// canonical config strings so the settings struct stays comparable for apply()'s
	// reconcile-by-equality.
	schemaRequireAttrs        string
	historySchemaRequireAttrs string
	epochSchemaRequireAttrs   string
	// historyMaxBytes / epochMaxBytes cap the on-disk size (sealed-segment bytes) of the history
	// and epoch_history archive tables. The periodic archive-maintenance pass drops the oldest
	// whole segments until the table is under its cap. 0 = no limit. Configured from HTCondor
	// config so a fleet manages it via puppet, not per-database commands. Unlike the segment size
	// these apply to an existing archive at every start/reconfig (retention is set at runtime,
	// not persisted), so a puppet change takes effect on condor_reconfig.
	historyMaxBytes int64
	epochMaxBytes   int64

	// mirrored names the schedd these files belong to, for the collector ad and the heartbeat row.
	mirrored mirroredSchedd
	// syncStatusInterval is the heartbeat row's cadence (HTCONDORDB_SYNCSTATUS_INTERVAL).
	syncStatusInterval time.Duration

	// Job resource-metrics sampling (the job_metrics archive). metricsEnabled turns the sampler
	// on; the rest tune what it records and how much of it is kept. metricsAttrs names ADDITIONAL
	// job attributes to copy into each sample -- an AccountingGroup, a ProjectName, or a metric
	// the job publishes with condor_chirp, all of which already flow through job_queue.log.
	metricsEnabled     bool
	metricsAttrs       string
	metricsCatAttrs    string
	metricsSegSize     int
	metricsMinInterval time.Duration
	metricsMaxBytes    int64
	// metricsMaxAge bounds the series by age (seconds against SampleTime) rather than by size.
	// Both caps apply; whichever binds first drops the oldest whole segments.
	metricsMaxAge float64
	// metricsGroupSchemas allows the secondary (group) columnar schemas that capture attributes
	// the base schema cannot carry -- the ones only SOME jobs have, such as the GPU metrics or a
	// container universe's NetworkIn/NetworkOut, which sit far below the 90% presence a field
	// needs to enter the base schema and otherwise fall to row form.
	//
	// Default ON, matching the library, but exposed because it is NOT free: measured on a
	// heterogeneous population (a fifth in containers, a seventh on GPUs) it cost 60% more per
	// record than leaving that tail in row form. The tail fragments into one small group per
	// exact co-occurrence pattern -- and our own derived rates split it further, since a rate is
	// absent on a run's rate-less samples and so has a different presence pattern from the
	// counter it comes from. What the cost buys is the columnar fast path on those attributes,
	// which row form does not give at all. A pool with no GPUs and no containers pays nothing
	// either way, because the attributes are absent rather than rare.
	metricsGroupSchemas bool
	// metricsDerived is the configured computed columns, carried as a canonical string so the
	// settings struct stays comparable for the reconcile-by-equality in apply().
	metricsDerived string
}

// resolveScheddSyncSettings reads the configuration, returning the settings plus the names of any
// knobs whose value could not be parsed.
//
// Reporting them matters because silently substituting a value is how a typo becomes data loss.
// HTCONDORDB_JOB_METRICS_MAX_AGE = 30d used to parse as 30 SECONDS -- fmt.Sscanf("%d") stops at
// the first non-digit and reports no error -- so the hourly retention sweep erased job_metrics on
// every pass, with one INFO line as the only trace. Every parse failure now resolves in the SAFE
// direction (no cap, no throttle, the library default) and is named here so the caller logs it.
func resolveScheddSyncSettings(cfg *config.Config) (scheddSyncSettings, []string) {
	if !configBool(cfg, "HTCONDORDB_SYNC_SCHEDD") {
		return scheddSyncSettings{}, nil
	}
	var bad []string
	note := func(key string) { bad = append(bad, key+"="+strconv.Quote(getStr(cfg, key))) }
	// Unset leaves SegmentSize zero, i.e. the library default (8 MiB). Deliberately not
	// overridden: a small sealed segment is what keeps the tail of the archive queryable,
	// since the active segment carries no sidecar index and is scanned linearly until it
	// seals -- and recent history is the hot query path. The cure for segment count at
	// scale is merging cold segments in the background, not sealing large ones up front,
	// which would trade the hot path for the cold one.
	//
	// Raising it is still useful for a deployment that knows its ingest rate. The
	// structural ceiling is 4 GiB (segment offsets are uint32 throughout the record and
	// sidecar formats); going near it is untested.
	segSize := configInt(cfg, "HTCONDORDB_ARCHIVE_SEGMENT_SIZE")
	if segSize < 0 {
		segSize = 0
	}
	// Shared default size cap for both archives; per-table knobs override it below.
	defArchiveMaxBytes := configBytes(cfg, "HTCONDORDB_ARCHIVE_MAX_BYTES")

	segSizeMetrics, okSeg := configSegmentBytes(cfg, "HTCONDORDB_JOB_METRICS_SEGMENT_SIZE")
	if !okSeg {
		note("HTCONDORDB_JOB_METRICS_SEGMENT_SIZE")
	}
	maxAgeMetrics, okAge := configSeconds(cfg, "HTCONDORDB_JOB_METRICS_MAX_AGE")
	if !okAge {
		note("HTCONDORDB_JOB_METRICS_MAX_AGE")
	}
	minIntervalMetrics, okMin := configSeconds(cfg, "HTCONDORDB_JOB_METRICS_MIN_INTERVAL")
	if !okMin {
		note("HTCONDORDB_JOB_METRICS_MIN_INTERVAL")
	}
	// Whole seconds: a sub-second value ("500ms") would truncate to 0 and silently become the
	// default, so it is reported like an unparseable one.
	syncStatusSecs, okHB := configSeconds(cfg, "HTCONDORDB_SYNCSTATUS_INTERVAL")
	if !okHB || syncStatusSecs < 0 || (syncStatusSecs == 0 && strings.TrimSpace(getStr(cfg, "HTCONDORDB_SYNCSTATUS_INTERVAL")) != "") {
		note("HTCONDORDB_SYNCSTATUS_INTERVAL")
		syncStatusSecs = 0
	}
	syncStatusInterval := time.Duration(syncStatusSecs) * time.Second
	if syncStatusInterval <= 0 {
		syncStatusInterval = syncstatus.DefaultInterval
	}
	passMaxBytes, passMaxDuration, drainMaxPercent, badPass := scheddSyncPassBounds(cfg)
	bad = append(bad, badPass...)
	derivedCols, missingDerived := resolveDerivedColumns(cfg)
	for _, name := range missingDerived {
		bad = append(bad, "HTCONDORDB_JOB_METRICS_DERIVED_"+strings.ToUpper(name)+"=<unset>")
	}
	return scheddSyncSettings{
		enabled:   true,
		jobLog:    firstNonEmpty(getStr(cfg, "HTCONDORDB_JOB_QUEUE_LOG"), getStr(cfg, "JOB_QUEUE_LOG")),
		histFile:  firstNonEmpty(getStr(cfg, "HTCONDORDB_HISTORY"), getStr(cfg, "HISTORY")),
		epochFile: firstNonEmpty(getStr(cfg, "HTCONDORDB_JOB_EPOCH_HISTORY"), getStr(cfg, "JOB_EPOCH_HISTORY")),
		// The position store lives under the database dir, resolved the same way the DB is
		// (HTCONDORDB_DIR or $(SPOOL)/htcondordb) -- not HTCONDORDB_DIR alone, which left
		// SPOOL-configured deployments with no persisted resume position.
		posDir: resolveDBDir(cfg),
		// Throttle position-file rewrites on a busy log. Default 5s; a negative value disables
		// the throttle (save every batch, the pre-throttle behavior).
		saveInterval: scheddSyncSaveInterval(cfg),
		// Tailer cadence. Unset leaves the package defaults (200ms base, 2s idle cap).
		pollInterval:    scheddSyncMillis(cfg, "HTCONDORDB_SCHEDDSYNC_POLL_MS"),
		idleMaxInterval: scheddSyncMillis(cfg, "HTCONDORDB_SCHEDDSYNC_IDLE_MAX_MS"),
		// Default on: a watch that cannot be established degrades to polling by itself, so
		// the only reason to set this is a host where it establishes and then misleads.
		disableNotify: configBool(cfg, "HTCONDORDB_SCHEDDSYNC_DISABLE_NOTIFY"),

		passMaxBytes:    passMaxBytes,
		passMaxDuration: passMaxDuration,
		drainMaxPercent: drainMaxPercent,

		archiveSegSize: segSize,
		// Unlike the segment size this can be changed on an existing archive -- see
		// applyArchiveRowGroupBytes -- so it is worth reading on every start rather than only at
		// creation.
		archiveRowGroupBytes: configInt(cfg, "HTCONDORDB_ARCHIVE_ROW_GROUP_BYTES"),
		// Additions to each archive's built-in index set (see tableIndexSet.with); unset adds
		// nothing.
		archiveCatAttrs:           canonicalAttrList(getStr(cfg, "HTCONDORDB_ARCHIVE_CATEGORICAL_ATTRS")),
		archiveValAttrs:           canonicalAttrList(getStr(cfg, "HTCONDORDB_ARCHIVE_VALUE_ATTRS")),
		schemaRequireAttrs:        resolveSchemaRequireAttrs(cfg, ""),
		historySchemaRequireAttrs: resolveSchemaRequireAttrs(cfg, defaultHistorySchemaRequireAttrs),
		epochSchemaRequireAttrs:   resolveSchemaRequireAttrs(cfg, defaultEpochSchemaRequireAttrs),
		// Space limits: a shared default (HTCONDORDB_ARCHIVE_MAX_BYTES) applied to both archives,
		// with per-table overrides. An explicit per-table value wins even when it is 0 (that table
		// is uncapped while the default caps the other); an unset per-table knob inherits the
		// default. Values accept a unit suffix ("10 GB", "500MiB") or plain bytes.
		historyMaxBytes: configBytesOr(cfg, "HTCONDORDB_HISTORY_MAX_BYTES", defArchiveMaxBytes),
		epochMaxBytes:   configBytesOr(cfg, "HTCONDORDB_EPOCH_HISTORY_MAX_BYTES", defArchiveMaxBytes),

		mirrored:           resolveMirroredSchedd(cfg),
		syncStatusInterval: syncStatusInterval,

		// Off by default: sampling adds a record per running job per shadow update, which is a
		// real volume decision an admin should make rather than inherit.
		metricsEnabled:  configBool(cfg, "HTCONDORDB_JOB_METRICS"),
		metricsAttrs:    canonicalAttrList(getStr(cfg, "HTCONDORDB_JOB_METRICS_ATTRS")),
		metricsCatAttrs: canonicalAttrList(getStr(cfg, "HTCONDORDB_JOB_METRICS_CATEGORICAL_ATTRS")),
		metricsSegSize:  segSizeMetrics,
		// A throttle, not a filter: it only ever drops a sample carrying no transition (see
		// jobMetrics.build). A bare number is seconds; a duration suffix is accepted.
		metricsMinInterval: time.Duration(minIntervalMetrics) * time.Second,
		metricsMaxBytes:    configBytesOr(cfg, "HTCONDORDB_JOB_METRICS_MAX_BYTES", defArchiveMaxBytes),
		metricsMaxAge:      float64(maxAgeMetrics),
		metricsDerived:     canonicalDerived(derivedCols),
		// Unset means on, so the knob is an opt-OUT for a site that has measured its own mix.
		metricsGroupSchemas: !configBoolDefaultTrueIsFalse(cfg, "HTCONDORDB_JOB_METRICS_GROUP_SCHEMAS"),
	}, bad
}

// metricsConfigFor builds the sampler's configuration from the resolved settings. Split out so the
// wiring is testable on its own: the defects this file has had were missing or mistyped CALLS, not
// wrong logic inside them, and a test that constructs JobMetricsConfig itself cannot see those.
func metricsConfigFor(s scheddSyncSettings, logger *slog.Logger, store scheddsync.PositionStore) scheddsync.JobMetricsConfig {
	return scheddsync.JobMetricsConfig{
		Attrs:       splitAttrList(s.metricsAttrs),
		MinInterval: s.metricsMinInterval,
		Derived:     parseDerived(s.metricsDerived),
		Logger:      logger,
		// Its own position file: the sampler's flush mark can run ahead of the tailer's resume
		// offset (it advances per commit, the tailer's on a throttle), and the gap between them is
		// exactly the window a restart re-reads and must not re-append.
		Store: store,
	}
}

// derivedListKnob names the computed columns; each one's expression lives in its own knob, the
// same shape HTCONDORDB_HISTORY_IMPORT uses for its per-job settings. HTCondor config is flat, so
// a list plus a knob per entry is how a map is spelled here.
//
//	HTCONDORDB_JOB_METRICS_DERIVED = CpuEff, MemHeadroom
//	HTCONDORDB_JOB_METRICS_DERIVED_CPUEFF      = CpuUtil / RequestCpus
//	HTCONDORDB_JOB_METRICS_DERIVED_MEMHEADROOM = RequestMemory - MemoryUsage
const derivedListKnob = "HTCONDORDB_JOB_METRICS_DERIVED"

// resolveDerivedColumns reads the computed-column configuration, returning the columns and the
// names whose expression knob is missing. A named column with no expression is a typo worth
// reporting rather than a column silently absent from every sample.
func resolveDerivedColumns(cfg *config.Config) ([]scheddsync.DerivedColumn, []string) {
	var out []scheddsync.DerivedColumn
	var missing []string
	for _, name := range splitAttrList(getStr(cfg, derivedListKnob)) {
		expr := strings.TrimSpace(getStr(cfg, derivedListKnob+"_"+strings.ToUpper(name)))
		if expr == "" {
			missing = append(missing, name)
			continue
		}
		out = append(out, scheddsync.DerivedColumn{Name: name, Expr: expr})
	}
	return out, missing
}

// canonicalDerived renders the columns as one comparable string. scheddSyncSettings is compared by
// struct equality to decide whether a reconfigure restarts the tailers, so a slice cannot live
// there -- and two spellings of the same configuration must not look like a change.
func canonicalDerived(cols []scheddsync.DerivedColumn) string {
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		parts = append(parts, c.Name+"="+c.Expr)
	}
	return strings.Join(parts, "\n")
}

// parseDerived turns the canonical string back into columns, for handing to the sampler.
func parseDerived(canon string) []scheddsync.DerivedColumn {
	if canon == "" {
		return nil
	}
	var out []scheddsync.DerivedColumn
	for _, line := range strings.Split(canon, "\n") {
		name, expr, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		out = append(out, scheddsync.DerivedColumn{Name: name, Expr: expr})
	}
	return out
}

// configSeconds reads a knob naming a DURATION. A bare integer is seconds; a suffix is accepted
// via time.ParseDuration, plus "d" for days, which Go does not handle.
//
// ok=false means the value was set and is unparseable, and the caller must treat it as unset
// rather than guess. Contrast configInt, which is fmt.Sscanf("%d"): it stops at the first
// non-digit and reports no error, so "30d" became 30 and "5m" became 5.
func configSeconds(cfg *config.Config, key string) (int64, bool) {
	s := strings.TrimSpace(getStr(cfg, key))
	if s == "" {
		return 0, true
	}
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return n, true
	}
	if rest, found := strings.CutSuffix(s, "d"); found {
		if n, err := strconv.ParseFloat(strings.TrimSpace(rest), 64); err == nil {
			return int64(n * 86400), true
		}
	}
	if d, err := time.ParseDuration(s); err == nil {
		return int64(d.Seconds()), true
	}
	return 0, false
}

// minSegmentSize is the floor a configured segment size must clear, and maxSegmentSize the
// storage layer's structural ceiling (segment offsets are uint32 throughout the record and
// sidecar formats).
//
// The floor exists because the storage layer has none: a segment size of 8 is accepted without
// error and produces roughly two files per record. That is reachable by typo -- "8 MiB" through
// the old integer parser was 8 -- so the floor is deliberately far below any sane setting. Its
// job is to reject a unit-parse accident, not to second-guess tuning.
const (
	minSegmentSize = 64 << 10
	maxSegmentSize = 1 << 32
)

// configSegmentBytes reads a segment size, accepting a unit suffix ("8 MiB"). Empty or an explicit
// 0 means the library default; ok=false means the value was set and is not usable.
func configSegmentBytes(cfg *config.Config, key string) (int, bool) {
	s := strings.TrimSpace(getStr(cfg, key))
	if s == "" {
		return 0, true
	}
	n, err := humanize.ParseBytes(s)
	if err != nil {
		return 0, false
	}
	switch {
	case n == 0:
		return 0, true // explicitly "use the library default"
	case n < minSegmentSize, n >= maxSegmentSize:
		return 0, false
	}
	return int(n), true
}

// configBoolDefaultTrueIsFalse reports whether a knob that defaults to TRUE has been explicitly
// turned off. Spelled this way because configBool defaults to false, and a knob whose absence
// must mean "on" needs the set-ness checked rather than the value.
func configBoolDefaultTrueIsFalse(cfg *config.Config, key string) bool {
	if _, set := cfg.Get(key); !set {
		return false
	}
	return !configBool(cfg, key)
}

// configBytes reads a byte-size knob, accepting a unit suffix ("10 GB", "500MiB", "2t") or plain
// bytes ("1073741824"). Returns 0 when unset/blank, and logs nothing here (callers that care log).
// A malformed value returns 0 rather than an error, so a typo caps nothing rather than wedging
// startup -- the safe direction for a size ceiling.
func configBytes(cfg *config.Config, key string) int64 {
	s := strings.TrimSpace(getStr(cfg, key))
	if s == "" {
		return 0
	}
	n, err := humanize.ParseBytes(s)
	if err != nil {
		return 0
	}
	return int64(n)
}

// configBytesOr returns the parsed byte-size for key when it is set in the config (even to 0, which
// means "explicitly uncapped"), otherwise fallback. This lets a per-table knob override a shared
// default in either direction.
func configBytesOr(cfg *config.Config, key string, fallback int64) int64 {
	if _, set := cfg.Get(key); !set {
		return fallback
	}
	return configBytes(cfg, key)
}

// scheddSyncMillis reads an optional millisecond-valued knob, returning 0 when unset or
// non-positive so the syncer falls back to its own default.
func scheddSyncMillis(cfg *config.Config, key string) time.Duration {
	if strings.TrimSpace(getStr(cfg, key)) == "" {
		return 0
	}
	if n := configInt(cfg, key); n > 0 {
		return time.Duration(n) * time.Millisecond
	}
	return 0
}

// scheddSyncSaveInterval resolves the job syncer's position-checkpoint throttle from
// HTCONDORDB_SCHEDDSYNC_SAVE_SECONDS. Unset defaults to 5s; a value <= 0 disables the throttle
// (checkpoint after every batch, the pre-throttle behavior).
func scheddSyncSaveInterval(cfg *config.Config) time.Duration {
	if strings.TrimSpace(getStr(cfg, "HTCONDORDB_SCHEDDSYNC_SAVE_SECONDS")) == "" {
		return 5 * time.Second
	}
	if n := configInt(cfg, "HTCONDORDB_SCHEDDSYNC_SAVE_SECONDS"); n > 0 {
		return time.Duration(n) * time.Second
	}
	return 0
}

// scheddSyncPassBounds reads HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES, _PASS_MAX_SECONDS and
// _DRAIN_MAX_PERCENT into JobSyncConfig form: unset is 0 (the syncer's default), a configured 0
// is -1 (no bound). An unparseable value is returned in bad and treated as unset.
func scheddSyncPassBounds(cfg *config.Config) (passBytes int64, passDur time.Duration, drainPercent int, bad []string) {
	note := func(key string) { bad = append(bad, key+"="+strconv.Quote(getStr(cfg, key))) }
	off := func(n int64) int64 {
		if n <= 0 {
			return -1
		}
		return n
	}
	if raw := strings.TrimSpace(getStr(cfg, "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES")); raw != "" {
		if n, err := humanize.ParseBytes(raw); err == nil {
			passBytes = off(int64(n)) //nolint:gosec // a configured size, far below 2^63
		} else {
			note("HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES")
		}
	}
	if raw := strings.TrimSpace(getStr(cfg, "HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS")); raw != "" {
		if n, ok := configSeconds(cfg, "HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS"); ok {
			passDur = time.Duration(off(n)) * time.Second
		} else {
			note("HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS")
		}
	}
	if raw := strings.TrimSpace(getStr(cfg, "HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			drainPercent = int(off(int64(n)))
		} else {
			note("HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT")
		}
	}
	return passBytes, passDur, drainPercent, bad
}

// canonicalAttrList normalizes a comma- and/or space-separated attribute list to a stable
// comma-joined form, so two spellings of the same list compare equal in scheddSyncSettings
// and a reconfig that only reformats the list does not restart the tailers.
func canonicalAttrList(s string) string {
	return strings.Join(splitAttrList(s), ",")
}

// resolveSchemaRequireAttrs reads HTCONDORDB_SCHEMA_REQUIRE_ATTRS. Unset takes the defaults plus
// tableDefaults (a table's own additions to the shared list); the literal "none" requires nothing.
// A configured list REPLACES both -- unlike the index knobs, which add -- because a required field
// costs bytes in every record and a site must be able to say exactly what it pays for.
//
// "none" exists because this list is not free in the way an index list is. An index costs its own
// storage; a required field costs bytes in EVERY record, including the ones that do not have the
// attribute, which on a table full of never-ran jobs is most of them. A site that has measured
// its own mix and prefers the presence floor absolute needs a way to say so, and leaving the knob
// empty cannot mean that -- every other attribute knob here reads empty as "unset, take the
// default", and one of them meaning the opposite is how a config change becomes a surprise.
func resolveSchemaRequireAttrs(cfg *config.Config, tableDefaults string) string {
	raw := strings.TrimSpace(getStr(cfg, "HTCONDORDB_SCHEMA_REQUIRE_ATTRS"))
	switch {
	case raw == "":
		return canonicalAttrList(defaultSchemaRequireAttrs + "," + tableDefaults)
	case strings.EqualFold(raw, "none"):
		return ""
	}
	return canonicalAttrList(raw)
}

// reconcileArchiveIndexes brings an existing history archive's index set up to the
// configured one, in the background. It only ever ADDS: an attribute that was indexed but
// is no longer configured is left alone, so a index added by hand (via the repl) is not
// silently discarded by a config that predates it.
//
// The rebuild is not interruptible once started -- AddIndex reindexes synchronously -- so
// ctx is only consulted before beginning. That is acceptable because the work is
// idempotent: an interrupted rebuild leaves segments stale, StaleIndexSegments reports
// them, and the next startup (or a Reindex) retries just those.
//
// REQUIRES a classad release in which ArchiveTable.AddIndex folds its result back into
// archiveconfig.json. Without that, the reopen path restores the creation-time index set,
// this reconciliation finds the attribute missing again on every restart, and the backfill
// re-runs each time -- growing from minutes to hours as the archive matures.
// applyArchiveRowGroupBytes puts the configured row-group budget onto an archive that already exists.
//
// The ArchiveConfig passed at creation is ignored on reopen (archiveconfig.json is authoritative), so
// a knob that only travelled that way would apply to a brand new archive and never to the one an
// operator actually wants to tune. Unlike the index attributes this needs no backfill: every columnar
// block records the layout it was written with, so the new budget governs segments sealed from now on
// and everything already on disk keeps reading as before.
//
// Zero means "not configured" and leaves whatever the archive last persisted alone, so removing the
// setting does not silently reset a deliberately tuned archive back to the default.
func (m *scheddSyncManager) applyArchiveRowGroupBytes(t *db.ArchiveTable, name string, s scheddSyncSettings) {
	if s.archiveRowGroupBytes == 0 || t.RowGroupBytes() == s.archiveRowGroupBytes {
		return
	}
	was := t.RowGroupBytes()
	if err := t.SetRowGroupBytes(s.archiveRowGroupBytes); err != nil {
		m.logger.Error("schedd-sync: setting archive row-group budget", "archive", name,
			"bytes", s.archiveRowGroupBytes, "err", err)
		return
	}
	m.logger.Info("schedd-sync: archive row-group budget set", "archive", name,
		"bytes", s.archiveRowGroupBytes, "was", was,
		"note", "applies to segments sealed from now on; existing segments keep their layout")
}

// applySchemaRequire puts the configured required-attribute set onto a table: the attributes the
// columnar schema must carry whatever their presence rate.
//
// Setting the set rewrites nothing itself. The next maintenance pass re-derives the table's schema
// and adopts it -- a required attribute that is not yet a field is reason enough -- and from then
// on each pass rewrites up to the library's columnar segment budget (64) of sealed segments onto it.
// Passes run every 15 minutes, or further apart when one is long: maintenance is held under 1% of
// wall time, so a pass that took P waits at least 100*P. Rewriting a sealed 8 MiB history segment
// measured about 0.4s, so a pass converging history and epoch_history together takes about a
// minute and the next follows some 90 minutes later; a 5M-job history (~2400 segments) converges in
// about 40 passes, two to three days, paid in the background rather than by the condor_reconfig
// that changed the list. Until a table converges its segments carry two schemas, each read under
// its own: answers stay exact, and an aggregate over the newly required attribute stays on the
// record path until the last segment is rewritten. `.schema rebuild` adopts the new schema now
// instead of at the next pass; the segments still converge at the same budgeted rate.
//
// Re-asserted on every start and reconfig, which is how a puppet-managed fleet drives it. The
// re-assert replaces only the configured tier: an attribute someone added by hand with
// `.schema require add` is kept.
func (m *scheddSyncManager) applySchemaRequire(name string, want []string, set func([]string) (bool, error)) {
	changed, err := set(want)
	if err != nil {
		m.logger.Error("schedd-sync: setting required schema attributes", "table", name,
			"attrs", want, "err", err)
		return
	}
	if !changed {
		return
	}
	m.logger.Info("schedd-sync: required schema attributes set", "table", name, "attrs", want,
		"note", "the next maintenance pass adopts the re-derived schema; sealed segments are then "+
			"rewritten onto it a budgeted number per pass")
}

// applyArchiveMaxBytes puts the configured on-disk size cap onto an archive's retention, along with
// the low mark a size pass frees down to and the axis it evicts along. The periodic
// archive-maintenance pass (RunPeriodicArchiveMaintenanceEvery -> Rotate) then drops segments
// whenever the table exceeds the cap. Retention is a runtime setting (not persisted), so this is
// re-asserted on every start and reconfig, which is exactly how a puppet-managed fleet drives it --
// change the HTCondor config, condor_reconfig, done.
//
// evictBy is what makes the pass drop the oldest DATA rather than the oldest segment. The two
// differ as soon as records do not arrive in the order their timestamps imply -- a replayed
// backlog, or anything imported from another store -- and when they differ, evicting by
// position takes the recent history and leaves the backfill.
//
// maxBytes 0 means "no limit"; it is still applied (clearing a previously-set cap), so removing the
// knob and reconfiguring lifts the ceiling rather than leaving a stale one in force. A no-op when the
// archive already carries this configuration, so a steady reconfigure does no work.
func (m *scheddSyncManager) applyArchiveMaxBytes(t *db.ArchiveTable, name string, maxBytes int64, evictBy string) {
	r := t.Retention()
	target := int64(0)
	if maxBytes > 0 {
		target = maxBytes - maxBytes/4 // a quarter of headroom, as the merge policy takes
	}
	if r.MaxBytes == maxBytes && r.TargetBytes == target && r.EvictByAttr == evictBy {
		return
	}
	was := r.MaxBytes
	r.MaxBytes, r.TargetBytes, r.EvictByAttr = maxBytes, target, evictBy
	if err := t.SetRetention(r); err != nil {
		m.logger.Error("schedd-sync: setting archive size limit", "archive", name,
			"max_bytes", maxBytes, "err", err)
		return
	}
	m.logger.Info("schedd-sync: archive size limit set", "archive", name,
		"max_bytes", maxBytes, "target_bytes", target, "evict_by", evictBy, "was", was,
		"note", "segments holding the oldest "+evictBy+" are dropped past the cap, at a seal and on the maintenance pass")
}

// groupSchemaCount maps the boolean knob onto the library's tri-state: 0 is "use the default"
// and a negative value is "build none". There is no "count" to configure here on purpose -- an
// admin deciding how many secondary schemas to derive is a tuning exercise that wants the
// measurement in scheddsync.TestJobMetricsGroupSchemas, not a number in a config file.
func groupSchemaCount(enabled bool) int {
	if enabled {
		return 0
	}
	return -1
}

// applyArchiveMaxAge puts an age ceiling on an archive's retention, measured against SampleTime.
// Like the size cap it is a runtime setting, so it is re-asserted on every start and reconfigure.
// The attribute it measures against must be zone-mapped (the archive keeps a per-segment maximum
// of it), which is why SampleTime is in JobMetricsZoneAttrs.
func (m *scheddSyncManager) applyArchiveMaxAge(t *db.ArchiveTable, name string, maxAge float64) {
	r := t.Retention()
	if r.MaxAge == maxAge && (maxAge == 0 || r.MaxAgeAttr == scheddsync.SampleTimeAttr) {
		return
	}
	was := r.MaxAge
	r.MaxAge = maxAge
	if maxAge > 0 {
		r.MaxAgeAttr = scheddsync.SampleTimeAttr
	}
	if err := t.SetRetention(r); err != nil {
		m.logger.Error("schedd-sync: setting archive age limit", "archive", name,
			"max_age_seconds", maxAge, "err", err)
		return
	}
	m.logger.Info("schedd-sync: archive age limit set", "archive", name,
		"max_age_seconds", maxAge, "was", was, "attr", r.MaxAgeAttr)
}

// reconcileArchiveIndexes registers the backfill goroutine on wg so it is joined on
// stop/reconfigure BEFORE the catalog is closed. AddIndex writes the archive's segments and is
// not interruptible once started; if a shutdown munmapped them mid-backfill (Catalog.Close) it
// would fault, the same use-after-munmap the tailers' join prevents. Joining means a shutdown that
// lands during a (possibly long) backfill waits it out -- bounded in practice by condor_master's
// SIGKILL, which is crash-free (the OS reclaims the mapping; the backfill is idempotent and
// retried next start). ctx is checked before the goroutine starts, so a stop before the backfill
// begins skips it; once AddIndex is running only the join can end it cleanly.
//
// An attribute the auto-tuner already indexed is re-added as configured (see indexAdditions), so
// the trimmer can no longer drop it.
//
// After the additions it reports how much of the archive each wanted index actually covers. An
// index added to an existing archive is backfilled only as far as the archive's backfill horizon
// (1 GiB by default), and the same is true of one the auto-tuner added long ago: older segments
// keep the sidecar they were sealed with and are scanned in full for that attribute, while the
// index set lists it either way. The warning is how that shows up anywhere but `.explain`.
func (m *scheddSyncManager) reconcileArchiveIndexes(ctx context.Context, arch *db.ArchiveTable, name string, wantCat, wantVal []string, wg *sync.WaitGroup) {
	haveCat, haveVal := arch.IndexedAttrs()
	addCat, addVal := indexAdditions(haveCat, haveVal, arch.AutoIndexNames(), wantCat, wantVal)
	if ctx.Err() != nil {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if archiveBackfillHook != nil {
			archiveBackfillHook()
		}
		if len(addCat) > 0 || len(addVal) > 0 {
			stale, sealed := arch.StaleIndexSegments()
			m.logger.Info("schedd-sync: backfilling archive indexes", "archive", name,
				"categorical", addCat, "value", addVal, "segments", sealed, "stale_before", stale)
			if arch.AddIndex(addCat, addVal) {
				stale, sealed = arch.StaleIndexSegments()
				m.logger.Info("schedd-sync: archive index backfill finished", "archive", name,
					"categorical", addCat, "value", addVal, "segments", sealed, "stale_after", stale,
					"left_by_horizon", arch.StaleIndexSegmentsByPolicy())
			}
		}
		m.reportArchiveIndexCoverage(arch, name, append(slices.Clone(wantCat), wantVal...))
	}()
}

// reportArchiveIndexCoverage warns when a wanted index leaves segments unindexed. Silent when
// every segment is covered, which is the steady state of an archive created with the index.
func (m *scheddSyncManager) reportArchiveIndexCoverage(arch *db.ArchiveTable, name string, attrs []string) {
	cov := archiveIndexCoverage(arch, attrs)
	var gaps []string
	for _, a := range attrs {
		if n := cov[a]; n > 0 {
			gaps = append(gaps, fmt.Sprintf("%s=%d", a, n))
		}
	}
	if len(gaps) == 0 {
		return
	}
	_, sealed := arch.StaleIndexSegments()
	m.logger.Warn("schedd-sync: archive indexes do not cover every segment", "archive", name,
		"unindexed_segments", strings.Join(gaps, ","), "sealed_segments", sealed,
		"note", "segments sealed before an index was added and outside the backfill horizon are "+
			"scanned in full for that attribute; `.explain` shows the per-query breakdown")
}

// splitAttrList splits a comma- and/or space-separated attribute list, dropping empties.
func splitAttrList(s string) []string {
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	})
	out := make([]string, 0, len(fields))
	for _, f := range fields {
		if f != "" {
			out = append(out, f)
		}
	}
	return out
}

// Sources returns the tailers currently running, for the collector ad's live
// health snapshot. Safe for concurrent use with apply.
func (m *scheddSyncManager) Sources() []dbad.StatusSource {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sources
}

// Mirrored returns the schedd this daemon mirrors, for the collector ad, or nil while schedd-sync is
// off. The address is read from the schedd's address file on each call.
func (m *scheddSyncManager) Mirrored() *dbad.Mirrored {
	m.mu.Lock()
	cur := m.current
	m.mu.Unlock()
	if !cur.enabled {
		return nil
	}
	name, addr := cur.mirrored.current()
	if name == "" {
		return nil
	}
	return &dbad.Mirrored{Name: name, Address: addr}
}

// apply reconciles the running tailers with cfg: a no-op when the resolved
// settings are unchanged, otherwise it stops the current tailers and (if still
// enabled) starts fresh ones. Called once at startup and again on each reconfig.
func (m *scheddSyncManager) apply(cfg *config.Config) error {
	next, badKnobs := resolveScheddSyncSettings(cfg)
	for _, k := range badKnobs {
		// ERROR, not WARN: the value an operator wrote is NOT in effect, and the one that is came
		// from this code rather than from them.
		m.logger.Error("schedd-sync: unparseable configuration value, ignoring it", "knob", k)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if next == m.current {
		return nil // nothing changed
	}
	if next.enabled {
		// A federation hub writes the same tables (see checkFederationExclusive).
		if fs, _, ferr := resolveFederationSettings(cfg); ferr == nil {
			if err := checkFederationExclusive(cfg, fs); err != nil {
				return err
			}
		}
		// Never read a schedd's job_queue.log/history as root (symlink risk).
		if err := scheddSyncGuardEUID(os.Geteuid()); err != nil {
			return err
		}
		if next.jobLog == "" && next.histFile == "" && next.epochFile == "" {
			return fmt.Errorf("HTCONDORDB_SYNC_SCHEDD is set but none of JOB_QUEUE_LOG, HISTORY, or JOB_EPOCH_HISTORY is configured")
		}
		// Claim what the new tailers will write while the old ones still hold theirs. Refused when
		// another in-process writer (a federation hub, a replication target) holds one of them,
		// and then nothing here changes.
		if err := m.owners().Claim(ownerScheddSync, unionTables(m.owners().Held(ownerScheddSync), next.ownedTables())); err != nil {
			return fmt.Errorf("schedd-sync: %w", err)
		}
	}

	// Stop the currently-running tailers (if any) and wait for them to exit before
	// starting new ones, so two tailers never write the same table concurrently.
	if m.cancel != nil {
		m.cancel()
		<-m.done
		m.cancel = nil
		m.done = nil
	}
	m.sources = nil
	m.resyncers = nil
	m.histSyncs = nil
	m.current = scheddSyncSettings{}

	// Ownership follows the tailers: the new set (claimed above, with the old) replaces the old
	// in one step (a table kept across the restart is never briefly writable), BEFORE the new
	// tailers create or write anything, so no remote write can land in a table they are about to
	// mirror. Disabled -> released.
	m.owners().Set(ownerScheddSync, next.ownedTables())
	if !next.enabled {
		return nil
	}

	// Say which schedd this daemon claims to mirror and why: a hub pairs on this name, and a wrong
	// one is a wrong pairing rather than an error anywhere.
	name, addr := next.mirrored.current()
	rule := next.mirrored.rule
	if name != next.mirrored.name {
		rule = "the Name in the schedd's address file"
	}
	m.logger.Info("schedd-sync: mirrored schedd", "name", name, "rule", rule,
		"address", addr, "address_file", next.mirrored.addrFile, "address_found", addr != "")

	ctx, cancel := context.WithCancel(m.parent)
	sources, resyncers, histSyncs, done, err := m.launch(ctx, next)
	if err != nil {
		cancel()
		m.owners().Set(ownerScheddSync, nil)
		return err
	}
	m.cancel = cancel
	m.done = done
	m.sources = sources
	m.resyncers = resyncers
	m.histSyncs = histSyncs
	m.current = next
	return nil
}

// Stop cancels the running tailers and WAITS for them to exit. It must be called,
// and must return, before the service/catalog is closed on shutdown: a tailer
// mid-commit writes into the collections' mmap'd segments, and Catalog.Close
// munmaps them -- a concurrent write then faults (a SIGSEGV in segment.append
// when shutdown races an in-flight reconcile). Cancelling the daemon's context
// alone does not prevent this; only joining the goroutines does. Idempotent and
// safe to call when already stopped.
func (m *scheddSyncManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cancel != nil {
		m.cancel()
		<-m.done
		m.cancel = nil
		m.done = nil
	}
	m.sources = nil
	m.resyncers = nil
	m.histSyncs = nil
	m.current = scheddSyncSettings{}
	m.owners().Set(ownerScheddSync, nil)
}

// launch starts the tailers for settings s under ctx and returns their live
// status sources plus a channel closed when all of them have exited.
func (m *scheddSyncManager) launch(ctx context.Context, s scheddSyncSettings) ([]dbad.StatusSource, map[string]resyncer, map[string]*scheddsync.HistorySync, chan struct{}, error) {
	syncStore := func(name string) scheddsync.PositionStore {
		if s.posDir == "" {
			return nil
		}
		return &scheddsync.FileStore{Path: filepath.Join(s.posDir, "scheddsync", name)}
	}
	var sources []dbad.StatusSource
	resyncers := map[string]resyncer{}
	histSyncs := map[string]*scheddsync.HistorySync{}
	var wg sync.WaitGroup

	// Created before any tailer starts, so a failure here leaves nothing running.
	hb, err := m.svc.Catalog().CreateTable(syncstatus.Table)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating %s table: %w", syncstatus.Table, err)
	}

	if s.jobLog != "" {
		// job_queue.log flattens into five tables by key namespace: proc ads -> jobs, cluster ads
		// -> clusters (their own durable table so late procs still chain), jobset ads -> jobsets,
		// user/owner records -> users, and the schedd header ad ("0.0") -> header (queue counters,
		// so a reconstruction can restore them). CreateTable is idempotent (returns the existing
		// table).
		jobs, err := m.svc.Catalog().CreateTable("jobs")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating jobs table: %w", err)
		}
		// Only the jobs table: the required attributes are a job's resource usage, and the other
		// tables this log flattens into (users, clusters, jobsets, the header) do not carry them.
		m.applySchemaRequire("jobs", splitAttrList(s.schemaRequireAttrs), jobs.SetSchemaRequireAttrs)
		// A mutable table takes no index configuration at creation, so the built-in set goes on
		// through the same add-only reconciliation whether the table is new or not.
		jobsCat, jobsVal := s.jobsIndexSet()
		m.reconcileTableIndexes(ctx, jobs, "jobs", jobsCat, jobsVal, &wg)
		users, err := m.svc.Catalog().CreateTable("users")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating users table: %w", err)
		}
		jobsets, err := m.svc.Catalog().CreateTable("jobsets")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating jobsets table: %w", err)
		}
		clusters, err := m.svc.Catalog().CreateTable("clusters")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating clusters table: %w", err)
		}
		header, err := m.svc.Catalog().CreateTable("header")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating header table: %w", err)
		}
		clusterprivate, err := m.svc.Catalog().CreateTable("clusterprivate")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating clusterprivate table: %w", err)
		}
		logmeta, err := m.svc.Catalog().CreateTable("logmeta")
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating logmeta table: %w", err)
		}
		// Resource sampling rides on the same parsed stream, so it is configured here rather than
		// as a tailer of its own: there is nothing extra to poll, and a second tailer would both
		// double the parse cost and reintroduce an ordering problem between the queue state and
		// the sample taken from it.
		metricsCfg := metricsConfigFor(s, m.logger, syncStore("jobmetrics.pos"))
		if s.metricsEnabled {
			jmCat, jmVal := s.jobMetricsIndexSet()
			jm, merr := m.svc.Catalog().CreateArchiveTable(scheddsync.DefaultJobMetricsTable, db.ArchiveConfig{
				SegmentSize:      s.metricsSegSize,
				RowGroupBytes:    s.archiveRowGroupBytes,
				CategoricalAttrs: jmCat,
				ValueAttrs:       jmVal,
				// SampleTime carries the whole read pattern: every dashboard query filters on it,
				// so zone-mapping it prunes whole segments instead of scanning, and age-based
				// retention measures against a zone-mapped attribute.
				ZoneAttrs: scheddsync.JobMetricsZoneAttrs,
				// Negative builds none; 0 takes the library default.
				GroupSchemaCount: groupSchemaCount(s.metricsGroupSchemas),
			})
			if merr != nil {
				return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating job_metrics archive: %w", merr)
			}
			// archiveconfig.json is authoritative on reopen, so the index set above only takes
			// effect when the table is CREATED. Without this an operator who adds a grouping
			// dimension to HTCONDORDB_JOB_METRICS_CATEGORICAL_ATTRS on an existing archive got a
			// silent no-op -- and the docs told them it would cost a backfill, implying it worked.
			// It now costs a backfill, in the background, exactly as for history.
			m.reconcileArchiveIndexes(ctx, jm, scheddsync.DefaultJobMetricsTable, jmCat, jmVal, &wg)
			m.applyArchiveRowGroupBytes(jm, scheddsync.DefaultJobMetricsTable, s)
			m.applyArchiveMaxBytes(jm, scheddsync.DefaultJobMetricsTable, s.metricsMaxBytes, "SampleTime")
			m.applyArchiveMaxAge(jm, scheddsync.DefaultJobMetricsTable, s.metricsMaxAge)
			metricsCfg.Archive = jm
			m.logger.Info("schedd-sync: sampling job resource usage",
				"archive", scheddsync.DefaultJobMetricsTable, "extra_attrs", s.metricsAttrs,
				"min_interval_seconds", s.metricsMinInterval.Seconds())
		}
		js := scheddsync.NewJobSync(jobs, scheddsync.JobSyncConfig{
			Filename: s.jobLog, Logger: m.logger, Store: syncStore("jobs.pos"),
			PollInterval: s.pollInterval, IdleMaxInterval: s.idleMaxInterval,
			DisableNotify: s.disableNotify,
			Users:         users, Jobsets: jobsets, Clusters: clusters, Header: header,
			ClusterPrivate: clusterprivate, LogMeta: logmeta,
			SaveInterval:    s.saveInterval,
			PassMaxBytes:    s.passMaxBytes,
			PassMaxDuration: s.passMaxDuration,
			DrainMaxPercent: s.drainMaxPercent,
			Metrics:         metricsCfg,
		})
		wg.Add(1)
		go func() { defer wg.Done(); m.runGuardedTailer(ctx, "jobs", js.Run) }()
		sources = append(sources, js)
		resyncers["jobs"] = js
		m.logger.Info("schedd-sync: mirroring job_queue.log", "file", s.jobLog,
			"tables", "jobs,users,jobsets,clusters,header,clusterprivate,logmeta")
	}
	if s.histFile != "" {
		histCat, histVal := s.historyIndexSet()
		hist, err := m.svc.Catalog().CreateArchiveTable("history", db.ArchiveConfig{
			SegmentSize:      s.archiveSegSize,
			RowGroupBytes:    s.archiveRowGroupBytes,
			CategoricalAttrs: histCat,
			ValueAttrs:       histVal,
			// Zone-map both the job's completion time and its entry into history
			// (EnteredHistoryTime, stamped per record from the record's OWN terminal-status
			// transition -- not when htcondordb read it), so range queries on either prune
			// whole segments instead of scanning -- e.g. "jobs that entered history in the
			// last 24h". EnteredHistoryTime is the one to measure age against: CompletionDate
			// is 0 on a job removed rather than completed.
			ZoneAttrs:          []string{"CompletionDate", scheddsync.EnteredHistoryAttr},
			SchemaRequireAttrs: splitAttrList(s.historySchemaRequireAttrs),
		})
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating history archive: %w", err)
		}
		// The config above only takes effect when the archive is created: archiveconfig.json
		// is authoritative on reopen, so an existing archive keeps the index set it was made
		// with. Reconcile the configured attributes onto it explicitly, in the background --
		// the backfill decompresses every record once, which is minutes on a young archive
		// and hours on a mature one, and must not hold up daemon startup. AddIndex is correct
		// immediately (segments full-scan for the new attribute until their sidecars are
		// rebuilt), so serving during the backfill is safe.
		m.reconcileArchiveIndexes(ctx, hist, "history", histCat, histVal, &wg)
		m.applyArchiveRowGroupBytes(hist, "history", s)
		m.applySchemaRequire("history", splitAttrList(s.historySchemaRequireAttrs), hist.SetSchemaRequireAttrs)
		m.applyArchiveMaxBytes(hist, "history", s.historyMaxBytes, scheddsync.EnteredHistoryAttr)
		hs := scheddsync.NewHistorySync(hist, scheddsync.HistorySyncConfig{
			Filename:        s.histFile,
			PollInterval:    s.pollInterval,
			IdleMaxInterval: s.idleMaxInterval,
			DisableNotify:   s.disableNotify,
			Logger:          m.logger,
			Store:           syncStore("history.pos"),
			OnResync: func(ev scheddsync.ResyncEvent) {
				m.logger.Error("schedd-sync: history durability gap; completed jobs lost to rotation",
					"reason", ev.Reason, "oldest_available_completion", ev.OldestAvailableCompletion)
			},
		})
		wg.Add(1)
		go func() { defer wg.Done(); m.runGuardedTailer(ctx, "history", hs.Run) }()
		sources = append(sources, hs)
		resyncers["history"] = hs
		histSyncs["history"] = hs
		m.logger.Info("schedd-sync: tailing history file", "file", s.histFile, "archive", "history")
	}
	if s.epochFile != "" {
		epCat, epVal := s.epochHistoryIndexSet()
		ep, err := m.svc.Catalog().CreateArchiveTable("epoch_history", db.ArchiveConfig{
			SegmentSize:      s.archiveSegSize,
			RowGroupBytes:    s.archiveRowGroupBytes,
			CategoricalAttrs: epCat,
			ValueAttrs:       epVal,
			// Zone-map the epoch write time and the record's entry into history
			// (EnteredHistoryTime, derived from EpochWriteDate -- not when htcondordb read
			// it) so range queries on either prune whole segments. Epoch records carry no
			// CompletionDate (a run instance is not a completed job).
			ZoneAttrs:          []string{scheddsync.EpochWriteDateAttr, scheddsync.EnteredHistoryAttr},
			SchemaRequireAttrs: splitAttrList(s.epochSchemaRequireAttrs),
		})
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("schedd-sync: creating epoch archive: %w", err)
		}
		m.reconcileArchiveIndexes(ctx, ep, "epoch_history", epCat, epVal, &wg)
		m.applyArchiveRowGroupBytes(ep, "epoch_history", s)
		m.applySchemaRequire("epoch_history", splitAttrList(s.epochSchemaRequireAttrs), ep.SetSchemaRequireAttrs)
		m.applyArchiveMaxBytes(ep, "epoch_history", s.epochMaxBytes, scheddsync.EpochWriteDateAttr)
		es := scheddsync.NewJobEpochSync(ep, scheddsync.HistorySyncConfig{
			Filename:        s.epochFile,
			PollInterval:    s.pollInterval,
			IdleMaxInterval: s.idleMaxInterval,
			DisableNotify:   s.disableNotify,
			Logger:          m.logger,
			Store:           syncStore("epoch.pos"),
			OnResync: func(ev scheddsync.ResyncEvent) {
				m.logger.Error("schedd-sync: epoch durability gap; run-instance records lost to rotation",
					"reason", ev.Reason)
			},
		})
		wg.Add(1)
		go func() { defer wg.Done(); m.runGuardedTailer(ctx, "epoch", es.Run) }()
		sources = append(sources, es)
		resyncers["epoch"] = es
		histSyncs["epoch_history"] = es
		m.logger.Info("schedd-sync: tailing epoch history file", "file", s.epochFile, "archive", "epoch_history")
	}

	// The heartbeat row a federation hub reads freshness from. Written by this process only, from
	// the same live status the collector ad reports.
	statusSources := append([]dbad.StatusSource(nil), sources...)
	self, classadVer := buildIdentity()
	w := &syncstatus.Writer{
		Table:          hb,
		Sources:        func() []dbad.StatusSource { return statusSources },
		Mirrored:       s.mirrored.current,
		Interval:       s.syncStatusInterval,
		Logger:         m.logger,
		Version:        self,
		ClassAdVersion: classadVer,
	}
	wg.Add(1)
	go func() { defer wg.Done(); w.Run(ctx) }()

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	return sources, resyncers, histSyncs, done, nil
}
