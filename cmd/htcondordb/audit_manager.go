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
	"github.com/htcondor/cedar/commands"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/audit"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/auditsync"
	"github.com/htcondor/htcondordb/federate"
	"github.com/htcondor/htcondordb/server"
)

// auditManager collects daemons' audit journals over AUDIT_READ into the audit and
// audit_sources tables (see the auditsync package and docs/audit.md). Reapplied on
// condor_reconfig: a changed configuration restarts the collector, which resumes every source
// from its cursor.
type auditManager struct {
	parent  context.Context
	cat     *db.Catalog
	owners  *server.TableOwners
	logger  *slog.Logger
	metrics *auditsync.Metrics // one set for the daemon's lifetime
	// cfg is the latest applied configuration; reads take their security settings from it.
	cfg atomic.Pointer[config.Config]

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
	sig    string
}

func newAuditManager(parent context.Context, cat *db.Catalog, owners *server.TableOwners, logger *slog.Logger) *auditManager {
	return &auditManager{parent: parent, cat: cat, owners: owners, logger: logger, metrics: auditsync.NewMetrics()}
}

// auditSettings is the resolved collector configuration.
type auditSettings struct {
	enabled          bool
	constraint       string // "" when discovery is off
	pool             string
	static           []auditsync.Source
	discoverInterval time.Duration
	stateInterval    time.Duration
	posDir           string
	archive          auditsync.ArchiveOptions
	sig              string
}

// resolveAuditSettings reads the collector configuration. bad names knobs whose values could not
// be parsed (the default is used for each); err is a configuration that cannot run.
func resolveAuditSettings(cfg *config.Config) (s auditSettings, bad []string, err error) {
	if !configBool(cfg, "HTCONDORDB_AUDIT_COLLECT") {
		return auditSettings{}, nil, nil
	}
	s.enabled = true
	s.pool = strings.TrimSpace(getStr(cfg, "COLLECTOR_HOST"))
	c, set := cfg.Get("HTCONDORDB_AUDIT_SOURCES_CONSTRAINT")
	c = strings.TrimSpace(c)
	switch {
	case !set || c == "":
		c = auditsync.DefaultConstraint
		if s.pool == "" {
			c = "" // no collector to ask: static sources only
		}
	case strings.EqualFold(c, "false"):
		c = ""
	case s.pool == "":
		return s, nil, errors.New("HTCONDORDB_AUDIT_SOURCES_CONSTRAINT needs a collector to query (COLLECTOR_HOST is unset)")
	}
	s.constraint = c
	for _, name := range strings.Fields(strings.ReplaceAll(getStr(cfg, "HTCONDORDB_AUDIT_SOURCES"), ",", " ")) {
		p := "HTCONDORDB_AUDIT_SOURCE_" + strings.ToUpper(name) + "_"
		addr := strings.TrimSpace(getStr(cfg, p+"ADDRESS"))
		if addr == "" {
			return s, nil, fmt.Errorf("%sADDRESS is required for static audit source %q", p, name)
		}
		s.static = append(s.static, auditsync.Source{
			Name:       name,
			Address:    addr,
			Host:       firstNonEmpty(strings.TrimSpace(getStr(cfg, p+"HOST")), federate.PrimaryHost(addr)),
			Subsys:     strings.ToUpper(strings.TrimSpace(getStr(cfg, p+"SUBSYS"))),
			DaemonName: firstNonEmpty(strings.TrimSpace(getStr(cfg, p+"DAEMON_NAME")), name),
			Static:     true,
		})
	}
	if s.constraint == "" && len(s.static) == 0 {
		return s, nil, errors.New("HTCONDORDB_AUDIT_COLLECT is on but there is nothing to collect: set COLLECTOR_HOST " +
			"(sources are discovered by HTCONDORDB_AUDIT_SOURCES_CONSTRAINT) or list HTCONDORDB_AUDIT_SOURCES")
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
	s.discoverInterval = dur("HTCONDORDB_AUDIT_DISCOVER_INTERVAL", auditsync.DefaultDiscoverInterval)
	s.stateInterval = dur("HTCONDORDB_AUDIT_STATE_INTERVAL", auditsync.DefaultStateInterval)
	s.posDir = resolveDBDir(cfg)
	maxAge, ok := configSeconds(cfg, "HTCONDORDB_AUDIT_MAX_AGE")
	if !ok || maxAge < 0 {
		// The safe direction: an unparseable age never becomes a cap that erases the trail.
		bad = append(bad, "HTCONDORDB_AUDIT_MAX_AGE="+getStr(cfg, "HTCONDORDB_AUDIT_MAX_AGE"))
		maxAge = 0
	}
	s.archive = auditsync.ArchiveOptions{
		MaxBytes: configBytesOr(cfg, "HTCONDORDB_AUDIT_MAX_BYTES", configBytes(cfg, "HTCONDORDB_ARCHIVE_MAX_BYTES")),
		MaxAge:   float64(maxAge),
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "%s|%s|%v|%v|%s|%v|", s.constraint, s.pool, s.discoverInterval, s.stateInterval, s.posDir, s.archive)
	for _, src := range s.static {
		fmt.Fprintf(&sb, "%s=%s,%s,%s,%s;", src.Name, src.Address, src.Host, src.Subsys, src.DaemonName)
	}
	s.sig = sb.String()
	return s, bad, nil
}

// apply reconciles the running collector with cfg.
func (m *auditManager) apply(cfg *config.Config) error {
	next, bad, err := resolveAuditSettings(cfg)
	if err != nil {
		return err
	}
	for _, k := range bad {
		m.logger.Error("audit: unparseable configuration value, using the default", "knob", k)
	}
	m.cfg.Store(cfg)

	m.mu.Lock()
	defer m.mu.Unlock()
	if next.sig == m.sig && (m.cancel != nil) == next.enabled {
		return nil
	}
	if next.enabled {
		// Claim before stopping anything, so a refused apply changes nothing.
		if err := m.owners.Claim(ownerAudit, auditsync.Tables()); err != nil {
			return fmt.Errorf("audit: %w", err)
		}
	}
	m.stopLocked()
	if !next.enabled {
		m.owners.Set(ownerAudit, nil)
		return nil
	}
	if next.posDir == "" {
		m.owners.Set(ownerAudit, nil)
		return errors.New("collecting audit journals needs a persistent database (set HTCONDORDB_DIR or SPOOL): the audit archive and the cursors live on disk")
	}
	disc := &auditsync.Discovery{Constraint: next.constraint, Static: next.static}
	if next.constraint != "" {
		disc.Collector = federate.PoolCollector{Address: next.pool}
	}
	svc, err := auditsync.New(auditsync.Config{
		Catalog:          m.cat,
		Discovery:        disc,
		Read:             m.read,
		CursorDir:        filepath.Join(next.posDir, "audit"),
		Archive:          next.archive,
		DiscoverInterval: next.discoverInterval,
		StateInterval:    next.stateInterval,
		Metrics:          m.metrics,
		Logger:           m.logger,
	})
	if err != nil {
		m.owners.Set(ownerAudit, nil)
		return err
	}
	m.owners.Set(ownerAudit, auditsync.Tables())
	ctx, cancel := context.WithCancel(m.parent)
	done := make(chan struct{})
	go func() {
		err := svc.Run(ctx)
		close(done)
		if err != nil && ctx.Err() == nil {
			m.logger.Error("audit: collector stopped; the next reconfigure restarts it", "err", err.Error())
			m.forget(done)
		}
	}()
	m.cancel, m.done, m.sig = cancel, done, next.sig
	m.logger.Info("audit: collecting audit journals", "constraint", next.constraint, "static_sources", len(next.static))
	return nil
}

// read is the collector's AUDIT_READ: the client security configuration current at the time of
// the call, with HTCONDORDB_AUDIT_TOKEN_FILE as its only token when set.
func (m *auditManager) read(ctx context.Context, addr string, req audit.ReadRequest, cb audit.ReadCallbacks) error {
	cfg := m.cfg.Load()
	sec, err := htcondor.GetSecurityConfig(cfg, commands.AUDIT_READ, "CLIENT")
	if err != nil {
		return fmt.Errorf("audit: security config: %w", err)
	}
	onlyToken(sec, strings.TrimSpace(getStr(cfg, "HTCONDORDB_AUDIT_TOKEN_FILE")))
	return audit.ReadRemote(ctx, addr, sec, req, cb)
}

// forget clears a collector whose Run returned on its own, so the next apply starts a new one.
func (m *auditManager) forget(done chan struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done == done {
		m.cancel, m.done, m.sig = nil, nil, ""
	}
}

// stopLocked stops the collector and waits for it: it writes this catalog in process, so it must
// be gone before the catalog closes.
func (m *auditManager) stopLocked() {
	if m.cancel != nil {
		m.cancel()
		<-m.done
	}
	m.cancel, m.done, m.sig = nil, nil, ""
}

// Stop stops the collector, waits for it and releases its tables. Idempotent.
func (m *auditManager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stopLocked()
	m.owners.Set(ownerAudit, nil)
}

// Metrics is the collector's Prometheus collector.
func (m *auditManager) Metrics() *auditsync.Metrics { return m.metrics }
