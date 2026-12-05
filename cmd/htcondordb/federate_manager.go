package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/cedarsync"
	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/federate"
	"github.com/htcondor/htcondordb/server"
)

// federationManager runs this daemon as a federation hub (see the federate package and
// docs/federation.md): it fans in the spokes of an AP set -- schedds matching
// HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT, plus static HTCONDORDB_FEDERATE_SPOKES -- into this
// catalog. Reapplied on condor_reconfig: a changed configuration restarts the hub, which resumes
// every source from its persisted cursor and federation_sources row, so a restart costs a resume,
// not a replay.
type federationManager struct {
	parent  context.Context
	cat     *db.Catalog
	owners  *server.TableOwners // the hub's tables are registered here; nil owns nothing
	logger  *slog.Logger
	metrics *federate.Metrics // one set for the daemon's lifetime, across hub restarts
	// cfg is the latest applied configuration. Spoke dials read it when they connect, so a
	// reconfigure that changes only security settings reaches the next session without a hub
	// restart.
	cfg atomic.Pointer[config.Config]

	mu     sync.Mutex
	hub    *federate.Hub
	cancel context.CancelFunc
	done   chan struct{}
	sig    string
}

func newFederationManager(parent context.Context, cat *db.Catalog, owners *server.TableOwners, logger *slog.Logger) *federationManager {
	return &federationManager{parent: parent, cat: cat, owners: owners, logger: logger, metrics: federate.NewMetrics()}
}

// federationSettings is the resolved hub configuration.
type federationSettings struct {
	enabled          bool
	constraint       string
	pool             string
	static           []federate.Spoke
	tables           []string
	retireAfter      time.Duration
	fresh            time.Duration
	discoverInterval time.Duration
	stateInterval    time.Duration
	posDir           string
	archive          federate.ArchiveOptions
	sig              string
}

// resolveFederationSettings reads the hub configuration. bad names knobs whose values could not be
// parsed (the default is used for each); err is a configuration that cannot run at all.
func resolveFederationSettings(cfg *config.Config) (s federationSettings, bad []string, err error) {
	s.constraint = strings.TrimSpace(getStr(cfg, "HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT"))
	for _, name := range strings.Fields(strings.ReplaceAll(getStr(cfg, "HTCONDORDB_FEDERATE_SPOKES"), ",", " ")) {
		p := "HTCONDORDB_FEDERATE_SPOKE_" + strings.ToUpper(name) + "_"
		addr := strings.TrimSpace(getStr(cfg, p+"ADDRESS"))
		if addr == "" {
			return s, nil, fmt.Errorf("%sADDRESS is required for static spoke %q", p, name)
		}
		s.static = append(s.static, federate.Spoke{
			Schedd:  firstNonEmpty(strings.TrimSpace(getStr(cfg, p+"SCHEDD")), name),
			Address: addr,
			Static:  true,
		})
	}
	if s.constraint == "" && len(s.static) == 0 {
		return federationSettings{}, nil, nil
	}
	s.enabled = true
	s.pool = strings.TrimSpace(getStr(cfg, "COLLECTOR_HOST"))
	if s.constraint != "" && s.pool == "" {
		return s, nil, errors.New("HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT needs a collector to query (COLLECTOR_HOST is unset)")
	}
	s.tables = splitAttrList(getStr(cfg, "HTCONDORDB_FEDERATE_TABLES"))
	if len(s.tables) == 0 {
		s.tables = federate.DefaultTables
	}
	dur := func(key string, def time.Duration) time.Duration {
		secs, ok := configSeconds(cfg, key)
		if !ok || secs < 0 {
			bad = append(bad, key+"="+getStr(cfg, key))
			return def
		}
		if secs == 0 {
			return def
		}
		return time.Duration(secs) * time.Second
	}
	s.retireAfter = dur("HTCONDORDB_FEDERATE_RETIRE_AFTER", federate.DefaultRetireAfter)
	s.fresh = dur("HTCONDORDB_FEDERATE_FRESH_SECONDS", federate.DefaultFreshThreshold)
	s.discoverInterval = dur("HTCONDORDB_FEDERATE_DISCOVER_INTERVAL", federate.DefaultDiscoverInterval)
	s.stateInterval = dur("HTCONDORDB_FEDERATE_STATE_INTERVAL", federate.DefaultStateInterval)
	s.posDir = resolveDBDir(cfg)

	// The hub's archives take the same tuning knobs as schedd sync's.
	defMax := configBytes(cfg, "HTCONDORDB_ARCHIVE_MAX_BYTES")
	segSize := configInt(cfg, "HTCONDORDB_ARCHIVE_SEGMENT_SIZE")
	if segSize < 0 {
		segSize = 0
	}
	// job_metrics' age cap, as on a spoke: seconds against SampleTime, unset or unparseable = none
	// (the safe direction: an unparseable value never becomes a cap that erases the series).
	segSizeMetrics, ok := configSegmentBytes(cfg, "HTCONDORDB_JOB_METRICS_SEGMENT_SIZE")
	if !ok {
		bad = append(bad, "HTCONDORDB_JOB_METRICS_SEGMENT_SIZE="+getStr(cfg, "HTCONDORDB_JOB_METRICS_SEGMENT_SIZE"))
	}
	maxAgeMetrics, ok := configSeconds(cfg, "HTCONDORDB_JOB_METRICS_MAX_AGE")
	if !ok || maxAgeMetrics < 0 {
		bad = append(bad, "HTCONDORDB_JOB_METRICS_MAX_AGE="+getStr(cfg, "HTCONDORDB_JOB_METRICS_MAX_AGE"))
		maxAgeMetrics = 0
	}
	s.archive = federate.ArchiveOptions{
		ExtraCategorical:   splitAttrList(getStr(cfg, "HTCONDORDB_ARCHIVE_CATEGORICAL_ATTRS")),
		ExtraValue:         splitAttrList(getStr(cfg, "HTCONDORDB_ARCHIVE_VALUE_ATTRS")),
		SchemaRequireAttrs: splitAttrList(resolveSchemaRequireAttrs(cfg, "")),
		SegmentSize:        segSize,
		MaxBytes: map[string]int64{
			federate.TableHistory:      configBytesOr(cfg, "HTCONDORDB_HISTORY_MAX_BYTES", defMax),
			federate.TableEpochHistory: configBytesOr(cfg, "HTCONDORDB_EPOCH_HISTORY_MAX_BYTES", defMax),
			federate.TableJobMetrics:   configBytesOr(cfg, "HTCONDORDB_JOB_METRICS_MAX_BYTES", defMax),
		},
		MaxAge: map[string]float64{federate.TableJobMetrics: float64(maxAgeMetrics)},
		// Stored as a spoke stores it (scheddSyncSettings: the HTCONDORDB_JOB_METRICS_* knobs, same
		// defaults), not with the history knobs: its segment size and group schemas were measured
		// for its records (docs/design/job-metrics.md §3.5).
		Storage: map[string]federate.TableStorage{federate.TableJobMetrics: {
			ExtraCategorical: splitAttrList(firstNonEmpty(getStr(cfg, "HTCONDORDB_JOB_METRICS_CATEGORICAL_ATTRS"), defaultArchiveCategoricalAttrs)),
			SegmentSize:      segSizeMetrics,
			GroupSchemaCount: groupSchemaCount(!configBoolDefaultTrueIsFalse(cfg, "HTCONDORDB_JOB_METRICS_GROUP_SCHEMAS")),
		}},
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "%s|%s|%v|%v|%v|%v|%v|%s|%v|", s.constraint, s.pool, s.tables, s.retireAfter, s.fresh,
		s.discoverInterval, s.stateInterval, s.posDir, s.archive)
	for _, sp := range s.static {
		fmt.Fprintf(&sb, "%s=%s;", sp.Schedd, sp.Address)
	}
	s.sig = sb.String()
	return s, bad, nil
}

// checkFederationExclusive refuses a hub and schedd sync in one daemon: both write the jobs,
// history and syncstatus tables, the hub keyed by (schedd, job) and schedd sync by job, and either
// would corrupt the other's rows.
func checkFederationExclusive(cfg *config.Config, s federationSettings) error {
	if s.enabled && configBool(cfg, "HTCONDORDB_SYNC_SCHEDD") {
		return errors.New("HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT / HTCONDORDB_FEDERATE_SPOKES and HTCONDORDB_SYNC_SCHEDD " +
			"cannot both be set: a federation hub and schedd sync both write the jobs, history and syncstatus tables. " +
			"Run the hub as a separate htcondordb (its own HTCONDORDB_DIR and local name)")
	}
	return nil
}

// apply reconciles the running hub with cfg.
func (m *federationManager) apply(cfg *config.Config) error {
	next, bad, err := resolveFederationSettings(cfg)
	if err != nil {
		return err
	}
	for _, k := range bad {
		m.logger.Error("federate: unparseable configuration value, using the default", "knob", k)
	}
	if err := checkFederationExclusive(cfg, next); err != nil {
		return err
	}

	m.cfg.Store(cfg)

	m.mu.Lock()
	defer m.mu.Unlock()
	if next.sig == m.sig && (m.hub != nil) == next.enabled {
		return nil
	}
	var owned []string
	if next.enabled {
		owned = federate.HubTables(next.tables)
		// Claim the new hub's tables while the running hub still holds its own, so a table kept
		// across the restart is never writable in between. Refused -- leaving the running hub
		// alone -- when another in-process writer (schedd sync, a replication target) holds one.
		if err := m.owners.Claim(ownerFederation, unionTables(m.owners.Held(ownerFederation), owned)); err != nil {
			return fmt.Errorf("federate: %w", err)
		}
	}
	m.stopLocked()
	if !next.enabled {
		m.releaseLocked()
		return nil
	}
	if next.posDir == "" {
		m.releaseLocked()
		return errors.New("a federation hub needs a persistent database (set HTCONDORDB_DIR or SPOOL): its archives and cursors live on disk")
	}

	disc := &federate.Discovery{ScheddConstraint: next.constraint, Static: next.static}
	if next.constraint != "" {
		disc.Collector = federate.PoolCollector{Address: next.pool}
	}
	hub, err := federate.New(federate.Config{
		Catalog:          m.cat,
		Tables:           next.tables,
		Archive:          next.archive,
		Discovery:        disc,
		Dial:             m.dial,
		CursorDir:        filepath.Join(next.posDir, "federate"),
		DiscoverInterval: next.discoverInterval,
		StateInterval:    next.stateInterval,
		FreshThreshold:   next.fresh,
		RetireAfter:      next.retireAfter,
		Metrics:          m.metrics,
		Logger:           m.logger,
	})
	if err != nil {
		m.releaseLocked()
		return err
	}
	// The hub's tables are owned from before it creates or writes them: exactly the new set.
	m.owners.Set(ownerFederation, owned)
	ctx, cancel := context.WithCancel(m.parent)
	done := make(chan struct{})
	go func() {
		err := hub.Run(ctx)
		close(done)
		if err != nil && ctx.Err() == nil {
			m.logger.Error("federate: hub stopped; the next reconfigure restarts it", "err", err.Error())
			m.forget(hub)
		}
	}()
	m.hub, m.cancel, m.done, m.sig = hub, cancel, done, next.sig
	m.logger.Info("federate: running as a federation hub", "constraint", next.constraint,
		"static_spokes", len(next.static), "tables", strings.Join(next.tables, ","),
		"retire_after", next.retireAfter.String(), "fresh_seconds", int(next.fresh.Seconds()))
	return nil
}

// dial is the hub's spoke dial: a fresh authenticated DBSession per call, with the security
// configuration current at the time of the call. HTCONDORDB_FEDERATE_TOKEN_FILE gives the hub an
// identity for its spokes apart from the one it advertises to the collector with.
func (m *federationManager) dial(addr string) cedarsync.Dial {
	return func(ctx context.Context) (*dbrpc.Client, func(), error) {
		cfg := m.cfg.Load()
		return dbSessionDial(m.parent, cfg, addr, "federate", federateTokenFile(cfg))(ctx)
	}
}

// federateTokenFile is HTCONDORDB_FEDERATE_TOKEN_FILE, trimmed; "" when unset.
func federateTokenFile(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.TrimSpace(getStr(cfg, "HTCONDORDB_FEDERATE_TOKEN_FILE"))
}

// forget clears a hub whose Run returned on its own (it could not open its tables), so the next
// apply starts a new one instead of finding the configuration unchanged, and `.retire` reports
// that no hub is running rather than waiting on one that is gone. Its tables stay claimed until
// that apply: nothing may write them in between.
func (m *federationManager) forget(hub *federate.Hub) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.hub == hub {
		m.hub, m.sig = nil, ""
	}
}

// hubStopNag is how long the hub may take to wind down before the wait says so. Short, because the
// point is not to flag a problem -- a hub with several spokes legitimately takes a moment -- but to
// stop the wait being invisible: it runs on the shutdown path, inside the termination grace period,
// and anything there that cannot be seen cannot be budgeted for.
const hubStopNag = 2 * time.Second

// stopLocked stops the running hub and waits for it: the hub writes this catalog in process, so it
// must be gone before the catalog closes. Ownership is left to the caller.
//
// The wait has no deadline, and must not get one that gives up and proceeds. What follows a stop on
// the shutdown path is the catalog close, which unmaps the segments the hub's sinks write through;
// returning early would hand those sinks a freed mapping. A bounded wait here would convert a slow
// shutdown -- which costs time and nothing else -- into a use-after-unmap, which costs the database.
// What it gets instead is a voice: how long it waited, and a line while it waits.
func (m *federationManager) stopLocked() {
	if m.cancel != nil {
		start := time.Now()
		m.cancel()
		select {
		case <-m.done:
		case <-time.After(hubStopNag):
			m.logger.Info("federate: waiting for the hub to wind down before the store closes",
				"waited", time.Since(start).Round(time.Millisecond).String())
			<-m.done
		}
		if waited := time.Since(start); waited > hubStopNag {
			m.logger.Info("federate: hub stopped",
				"seconds", waited.Round(time.Millisecond).Seconds())
		}
	}
	m.hub, m.cancel, m.done, m.sig = nil, nil, nil, ""
}

// releaseLocked gives up the hub's tables.
func (m *federationManager) releaseLocked() {
	m.owners.Set(ownerFederation, nil)
}

// Stop stops the hub, waits for it and releases its tables. Idempotent.
func (m *federationManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopLocked()
	m.releaseLocked()
}

// Summary is the hub's collector-ad summary, nil when this daemon is not a hub.
func (m *federationManager) Summary() *dbad.Federation {
	m.mu.Lock()
	hub := m.hub
	m.mu.Unlock()
	if hub == nil {
		return nil
	}
	return hub.Summary()
}

// Retire retires a source now (the `.retire` admin command).
func (m *federationManager) Retire(ctx context.Context, schedd string) error {
	m.mu.Lock()
	hub := m.hub
	m.mu.Unlock()
	if hub == nil {
		return errors.New("this daemon is not a federation hub")
	}
	return hub.Retire(ctx, schedd)
}

// Metrics is the hub's Prometheus collector.
func (m *federationManager) Metrics() *federate.Metrics { return m.metrics }
