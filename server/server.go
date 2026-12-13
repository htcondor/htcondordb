// Package server is the htcondordb service: it wraps the embedded ClassAd-log
// database (package db) and its RPC server (package dbrpc) behind an HTCondor
// CEDAR command, enforcing HTCondor's READ / WRITE / ADMINISTRATOR / DAEMON
// authorization on every connection.
//
// One authenticated CEDAR connection carries an entire dbrpc multiplex. The
// access level is decided once, at connection time: the highest level the
// ALLOW_/DENY_ tables grant the authenticated identity, bounded by the
// credential's authorization limits (a token's "condor:/<LEVEL>" scopes), so a
// READ-scoped token gets READ whatever ALLOW_DAEMON says (see effectiveLevel):
//
//   - READ  -> read-only, and every ad returned has its private (secret)
//     attributes stripped (claim ids, capabilities, transfer keys); a
//     constraint that references one is refused.
//   - WRITE -> read/write of ads in tables no in-process writer owns; private
//     attributes are still stripped, and administrative actions are refused.
//   - ADMINISTRATOR -> WRITE plus operator maintenance (indexes, compaction,
//     schema, truncate, retention, snapshot of an encrypted table, restore, ...);
//     private attributes are still stripped, and the DAEMON-only requests
//     (encryption, backup key, exporters) are refused.
//   - DAEMON -> WRITE plus private attributes, every administrative table
//     action (operator maintenance and the DAEMON-only ones), and the
//     HA/replication surface (separate commands).
//
// The level is recomputed per connection, so a reconfigure that changes the
// ALLOW_/DENY_ tables takes effect on the next connection without a restart.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/authz"

	"github.com/htcondor/htcondordb/command"
)

// Authorizer reports whether an authenticated peer is allowed at an HTCondor
// authorization level. It has the same shape as cedarserver.Server.Authorizer
// (and authz.Policy.Authorize): perm is a DCpermission name ("READ", "WRITE",
// "ADMINISTRATOR", "DAEMON"), peerAddr is the peer's "host:port", user is the mapped FQU.
type Authorizer func(perm, peerAddr, user string) bool

// Level is the effective access a connection was authorized at.
type Level int

const (
	// LevelRead is read-only access with private attributes stripped.
	LevelRead Level = iota
	// LevelWrite is full read/write access.
	LevelWrite
	// LevelAdministrator is WRITE plus operator maintenance, with private attributes still
	// stripped. In HTCondor neither ADMINISTRATOR nor DAEMON implies the other; it is ordered
	// below DAEMON because DAEMON is served everything ADMINISTRATOR is.
	LevelAdministrator
	// LevelDaemon is WRITE plus private attributes, every admin action, and the daemon/HA
	// control surface.
	LevelDaemon
)

func (l Level) String() string {
	switch l {
	case LevelDaemon:
		return "DAEMON"
	case LevelAdministrator:
		return "ADMINISTRATOR"
	case LevelWrite:
		return "WRITE"
	default:
		return "READ"
	}
}

// Config configures a Service.
type Config struct {
	// Dir is the database directory (the ClassAd log lives here). Empty means
	// an ephemeral in-memory database.
	Dir string

	// Authorize escalates an authenticated connection's level: after the CEDAR
	// server has gated the command at READ, the handler probes DAEMON, ADMINISTRATOR, then WRITE
	// on the peer's identity. Pass authz.Policy.Authorize. Required.
	Authorize Authorizer

	// ForceReadOnly makes every client connection read-only regardless of its
	// authorization level. A leader-follower replica sets this: writes must go
	// to the leader, and the replica applies them from the commit stream, not
	// from clients. Private-attribute visibility still follows the level.
	ForceReadOnly bool

	// LogQueries turns on a per-query log: every streamed query is logged (op,
	// table, constraint, LIMIT, rows returned, duration). It is opt-in and off by
	// default. Useful for spotting an expensive query pattern -- e.g. a client
	// that fetches every attribute of every ad (a full scan with a large row
	// count) instead of pushing a projection/limit down.
	LogQueries bool

	// DisableQueryStats turns off the server's query aggregation, which is otherwise on:
	// every served query is bucketed by its shape (op, table, constraint fingerprint,
	// whether a LIMIT was sent) with the slowest instances of each kept as exemplars, and
	// the REPL's `.slow` reads the result. Unlike LogQueries it writes nothing to the log
	// and costs a bounded amount of memory, so it is on by default -- "what are my
	// slowest queries?" should be answerable without having first turned something on.
	// Disable it on a daemon where the per-query constraint parse is not wanted.
	DisableQueryStats bool

	// TraceRequest, when set, is the dbrpc.ServeOptions.TraceRequest of each connection from
	// a peer in TraceTrustedPeers: it records the requests that peer traced (see package
	// tracing). Nil, the default, records nothing and costs nothing per request.
	TraceRequest func(ctx context.Context, req dbrpc.TracedRequest) func(dbrpc.TraceResult)
	// TraceTrustedPeers are the authenticated identities whose trace context is honoured.
	// Any other peer's sampled requests are served untraced, so a user cannot make the daemon
	// record and export spans for requests of their own choosing. Empty honours no peer.
	TraceTrustedPeers []string

	// QueryStats overrides the aggregation's bounds (shape cap, exemplars kept, the
	// minimum duration recorded). Ignored when DisableQueryStats is set; the zero value
	// takes the library defaults.
	QueryStats dbrpc.QueryStatsOptions

	// DefaultTable is the table ensured to exist at startup and targeted by
	// clients that do not name a table. Defaults to "ads".
	DefaultTable string

	// MemoryTables are tables ensured to exist at startup as RAM-only even when
	// the catalog is persistent (Dir set): their data is never written to disk and
	// is gone after a restart (the table reappears empty). Intended for high-churn,
	// reconstructible data -- e.g. frequently-replaced ads that are re-advertised
	// every cycle -- where persistence is pure write amplification. Names already
	// present (e.g. the default table) keep their existing on-disk backing.
	MemoryTables []string

	// DeltaMax bounds the delta-record chain length for every table in this catalog: a write
	// that changes a few attributes of a wide ad stores only those attributes, and a read walks
	// back along the chain to the last whole record. Zero takes the classad default (16, i.e.
	// enabled); negative disables it (db.DeltaMaxOff).
	//
	// Worth an explicit knob rather than leaving it to the library default, because enabling it
	// is a ONE-WAY DOOR per store: the first delta write sets an on-disk marker, and a store that
	// holds delta records replays them for the rest of its life. Turning DeltaMax off afterwards
	// stops new deltas but does not remove the ones already written. So the way back from a
	// problem is a resync, not a config change -- and an operator who needs to stop the bleeding
	// first wants this to exist.
	DeltaMax int

	// QueryParallelism is db.CatalogConfig.QueryParallelism: 0 auto, 1 serial, N>=2 a
	// per-query worker cap. Exposed because the fan-out is not unconditionally a win --
	// when the per-record work is small, the scheduling of it can cost more than the scan.
	QueryParallelism int

	// PoolKeys enables encryption at rest: every table's master key is wrapped under
	// these HTCondor pool/signing keys (any one opens the DB; a rotated-in key is added
	// on the next start). Built from htcondor.LoadSigningKeys. Empty disables encryption.
	// Each replica holds its OWN keys -- encryption is node-local and never replicated
	// (the commit stream ships decrypted, privilege-stripped ads), so a follower's keys
	// need not match the leader's.
	PoolKeys []db.KEK
	// OnPhase, when set, is called with the duration of each internal step of New: opening the
	// catalog, ensuring the default table, creating memory tables, building the RPC server,
	// starting maintenance and starting the transaction reaper.
	//
	// New is a single call from the daemon's point of view, so a startup-timing phase around it
	// attributes everything it does to one name. When that name was "open-database" and the number
	// was seconds, it pointed at the catalog open -- which can be a small fraction of it. This lets
	// the caller report where the time actually went.
	OnPhase func(name string, d time.Duration)
	// OnTableOpen, when set, is called once per table and archive the catalog open touched, with how
	// long that one took. It is the level below OnPhase: "catalog-open" is itself a loop over every
	// directory under Dir, so a catalog open that owns a startup stays one opaque number with nothing
	// inside it until each table reports for itself.
	//
	// kind is "table" or "archive". MAY BE CALLED CONCURRENTLY -- tables open in parallel -- so unlike
	// OnPhase the handler must be safe for concurrent use and must not block. Every open is reported, so
	// per-table attribution holds under parallelism; only the SUM stops matching the wall clock.
	OnTableOpen func(kind, name string, d time.Duration)
	// OnClosePhase, when set, is called with the duration of each step of Close: stopping the
	// transaction reaper, draining the RPC server, and closing the catalog.
	//
	// Close is the mirror of New and had the opposite problem: it was one opaque call that logs
	// "closing store" and then nothing. The steps inside it are not comparable in cost -- draining
	// the RPC server waits for an in-flight maintenance pass to reach a safe boundary, measured in
	// minutes on a large archive, while closing the catalog of an append-only table is a few
	// hundred kilobytes of snapshot -- so attributing a slow shutdown needs the split. Without it
	// an operator sizing a termination grace period has to infer it from the OPEN timings, which
	// measure different work.
	//
	// OnClosePhaseStart, when set, is called with each step's name as it BEGINS. A completion-only
	// hook cannot report an in-flight step, and the in-flight step is the whole question during a
	// shutdown that is taking too long: "drain-rpc finished in 190s" arrives 190 seconds after the
	// moment someone wanted to know what was happening.
	//
	// Called from the goroutine that calls Close, in order, never concurrently, and always paired
	// with the OnClosePhase for the same name unless the process dies in between -- which is the
	// case it exists to make visible.
	OnClosePhaseStart func(name string)
	// Called from the goroutine that calls Close, in order, never concurrently.
	OnClosePhase func(name string, d time.Duration)
	// OnSealMigration, when set, is called for each table whose open rewrote segments to encrypt
	// private attributes written before they were always encrypted, with how many it rewrote.
	//
	// This is a one-off cost on the FIRST start after the upgrade, and it is proportional to how much
	// history the table holds -- so on a large spool it is the kind of slow start that gets read as a
	// regression, or as the daemon hanging. It is not: it happens once, and the next start skips it.
	// Reporting it is the difference between an explained delay and an escalation.
	//
	// MAY BE CALLED CONCURRENTLY, like OnTableOpen: tables open in parallel.
	OnSealMigration func(table string, segments int)
	// OnSealMigrationResult, when set, is called for each table whose open ran a seal migration, with
	// its full report: unlike OnSealMigration it also reports a pass that did not finish, which the
	// next start resumes. MAY BE CALLED CONCURRENTLY, like OnSealMigration.
	OnSealMigrationResult func(table string, r collections.MigrateSealedResult)
	// EncryptedAttrs is the default set of attributes encrypted at rest, in addition to
	// HTCondor private attributes (which are always encrypted when PoolKeys is set).
	// Adjustable at runtime by a DAEMON via the encrypt.set meta-command.
	EncryptedAttrs []string

	// Logger receives per-connection diagnostics. Defaults to slog.Default().
	Logger *slog.Logger

	// DisableMaintenance turns off the background self-tuning loop (index auto-tune,
	// hot-set refresh, dictionary retrain). Off by default: maintenance runs.
	DisableMaintenance bool
	// MaintenanceInterval is the cadence of the maintenance loop. Default 15 minutes.
	MaintenanceInterval time.Duration
	// Maintenance overrides the maintenance pass options. The zero value uses sensible
	// defaults (hot-set refresh + dictionary retrain + a 10%-of-data index budget).
	Maintenance *db.MaintainOptions
	// ArchiveIndexMinDemand overrides the query count at which the maintenance pass adds a
	// demand-driven index to an ARCHIVE (history) table. 0 takes
	// defaultArchiveIndexMinDemand; a NEGATIVE value turns archive index auto-tune off.
	// Applied on top of Maintenance when that is also supplied.
	ArchiveIndexMinDemand int64
	// ArchiveIndexBackfillBytes is the per-pass budget, in stored segment bytes, with which the
	// maintenance pass carries the index set to archive segments sealed before an index was
	// added and beyond the backfill horizon. 0 takes the library default
	// (db.DefaultArchiveIndexBackfillBytes); a NEGATIVE value turns the backfill off. Applied
	// on top of Maintenance when that is also supplied.
	ArchiveIndexBackfillBytes int64
	// ArchiveMergeDisabled turns off merging archive segments, leaving the rest of the archive
	// maintenance pass running (db.MaintainOptions.ArchiveMergeDisabled). Applied on top of
	// Maintenance when that is also supplied.
	ArchiveMergeDisabled bool
	// ArchiveMergeBytesPerPass bounds the source bytes one maintenance pass's merge rewrites in
	// each archive (db.MergeOptions.MaxBytesPerPass). 0 takes the library default. Applied on top
	// of Maintenance when that is also supplied.
	ArchiveMergeBytesPerPass int64
	// SnapshotWriteVersion is the format the catalog's snapshots are written in: 0 (the latest),
	// db.SnapshotFormatV1 or db.SnapshotFormatV2 (db.Catalog.SetSnapshotWriteVersion). Pin
	// db.SnapshotFormatV1 while a build that reads only version 1 may have to read this node's
	// snapshots -- a periodic backup restored by an older build, or raft followers restoring this
	// leader's snapshots during a rolling upgrade.
	SnapshotWriteVersion int
}

// Service is the htcondordb database service. It serves a catalog of named
// tables; the default table always exists.
type Service struct {
	// roleHook is told of every acting decision (SetRoleHook).
	roleHook roleHookPtr

	cat          *db.Catalog
	rpc          *dbrpc.Server
	defaultTable string
	snapVersion  int // Config.SnapshotWriteVersion
	authorize    Authorizer
	forceReadOn  bool
	logQueries   bool
	traceRequest func(context.Context, dbrpc.TracedRequest) func(dbrpc.TraceResult) // Config.TraceRequest
	tracePeers   []string                                                           // Config.TraceTrustedPeers
	// maintainOpts is the resolved maintenance configuration the background loop was
	// started with (zero when maintenance is disabled).
	maintainOpts      db.MaintainOptions
	log               *slog.Logger
	stopReaper        func()                             // stops the idle-transaction reaper; set in New
	onClosePhaseStart func(name string)                  // Config.OnClosePhaseStart
	onClosePhase      func(name string, d time.Duration) // Config.OnClosePhase

	// owners holds the tables an in-process writer owns; every client connection's
	// TableWritable consults it, so those tables are read-only to remote peers.
	owners *TableOwners
	// acls is the table ACLs over owners: what each connection's TableAccess, TableWritable and
	// catalog tables answer from.
	acls *TableACLs

	// Archive dictionary retrain scheduling (see maybeRetrainArchive). retrainMu guards
	// lastArchiveRetrain; the interval and seed are written once before the maintenance loop starts.
	retrainMu           sync.Mutex
	lastArchiveRetrain  map[string]time.Time
	archiveRetrainEvery time.Duration
	archiveRetrainSeed  time.Time

	// Required-attribute refusals already reported (see reportRequireSkips). Keyed by archive
	// name, holding the last set logged, so a standing refusal is reported once rather than on
	// every maintenance pass. skipMu guards it.
	skipMu           sync.Mutex
	lastRequireSkips map[string]string

	onSession func(SessionInfo) ConnHooks

	// backups records the outcome of every snapshot this daemon takes, for the metrics endpoint
	// and for an operator asking when the last one succeeded.
	backups backupStatsRecorder
}

// New opens the table catalog and builds the service. The caller owns the
// returned Service and must Close it.
func New(cfg Config) (*Service, error) {
	if cfg.Authorize == nil {
		return nil, fmt.Errorf("server: an Authorize function is required")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	defaultTable := cfg.DefaultTable
	if defaultTable == "" {
		defaultTable = dbrpc.DefaultTable
	}

	// step times each internal step and reports it, when the caller asked for detail.
	stepStart := time.Now()
	step := func(name string) {
		if cfg.OnPhase != nil {
			now := time.Now()
			cfg.OnPhase(name, now.Sub(stepStart))
			stepStart = now
		}
	}

	cat, err := db.OpenCatalogConfig(db.CatalogConfig{
		Dir:                   cfg.Dir,
		DeltaMax:              cfg.DeltaMax,
		PoolKeys:              cfg.PoolKeys,
		EncryptedAttrs:        cfg.EncryptedAttrs,
		OnOpenStep:            cfg.OnTableOpen,
		OnSealMigration:       cfg.OnSealMigration,
		OnSealMigrationResult: cfg.OnSealMigrationResult,
		QueryParallelism:      cfg.QueryParallelism,
	})
	if err != nil {
		return nil, fmt.Errorf("server: opening catalog: %w", err)
	}
	step("catalog-open")
	if err := cat.SetSnapshotWriteVersion(cfg.SnapshotWriteVersion); err != nil {
		_ = cat.Close()
		return nil, fmt.Errorf("server: %w", err)
	}
	if _, err := cat.EnsureTable(defaultTable); err != nil {
		_ = cat.Close()
		return nil, fmt.Errorf("server: ensuring default table: %w", err)
	}
	for _, name := range cfg.MemoryTables {
		if _, err := cat.CreateTableOpts(name, db.TableOptions{InMemory: true}); err != nil {
			_ = cat.Close()
			return nil, fmt.Errorf("server: ensuring in-memory table %q: %w", name, err)
		}
	}

	step("ensure-tables")

	svc := &Service{
		cat:               cat,
		rpc:               dbrpc.NewServerCatalog(cat),
		defaultTable:      defaultTable,
		snapVersion:       cfg.SnapshotWriteVersion,
		authorize:         cfg.Authorize,
		forceReadOn:       cfg.ForceReadOnly,
		logQueries:        cfg.LogQueries,
		traceRequest:      cfg.TraceRequest,
		tracePeers:        cfg.TraceTrustedPeers,
		log:               log,
		owners:            NewTableOwners(),
		onClosePhaseStart: cfg.OnClosePhaseStart,
		onClosePhase:      cfg.OnClosePhase,
	}
	svc.acls = NewTableACLs(svc.owners)
	svc.acls.SetCatalog(svc.tableExists, svc.allTables, func(name string) bool {
		_, ok := svc.cat.View(name)
		return ok
	})
	// The table ACLs' own table belongs to the daemon from the start, whatever it holds: no
	// session writes, creates or drops it.
	if err := svc.owners.Claim(OwnerACL, []string{TableACLsTable}); err != nil {
		_ = cat.Close()
		return nil, fmt.Errorf("server: %w", err)
	}
	// A read that panics is failed alone and reported through the server's logger; without this
	// it goes to the process default, which only the daemon's main points at our log.
	svc.rpc.Logger = log
	// Query aggregation: on unless the caller turned it off. It is what answers "what are
	// my slowest queries?", which until now nothing could.
	if !cfg.DisableQueryStats {
		svc.rpc.EnableQueryStats(cfg.QueryStats)
	}
	step("rpc-server")
	// Background self-tuning (index auto-tune + hot-set refresh + dictionary retrain),
	// unless disabled. Stopped by Close (via rpc.Close).
	if !cfg.DisableMaintenance {
		opts := resolveMaintainOptions(cfg)
		svc.maintainOpts = opts
		svc.rpc.StartMaintenance(cfg.MaintenanceInterval, opts)
	}
	// Reap transactions abandoned on still-open connections (a client whose context was
	// cancelled mid-transaction never sends the abort; disconnect cleanup only covers
	// closed connections). Each orphan holds its buffered ad writes on the heap, so an
	// unreaped server leaks live heap for the life of the connection. Always on.
	step("maintenance-start")
	svc.stopReaper = svc.rpc.StartTxnReaper(time.Minute, 5*time.Minute)
	step("txn-reaper")
	return svc, nil
}

// defaultMaintainOptions is the background self-tuning a server runs when the caller supplies no
// cfg.Maintenance. SchemaScanHotTopN mirrors HotTopN so the per-segment columnar accelerator --
// the fast path for numeric COUNT/MIN/MAX/SUM/AVG -- is ON BY DEFAULT over the same demand-hot
// set. It was previously left at 0, so the accelerator (shipped in classad v0.23.0) never engaged.
//
// ArchiveSchemaScanHotTopN turns it on for history tables too, which is where it matters most: an
// archive is the big append-only scan target, and a numeric aggregate over one drops from tens of
// milliseconds of row scan to about one. classad leaves the option at 0 because the FIRST build
// reads every sealed record of the whole history once -- real, but a one-time cost that buys
// 25-65x on the queries a history table is actually asked, and paying it silently once beats
// leaving the accelerator dark forever.
// resolveMaintainOptions is the maintenance configuration the service actually runs:
// defaultMaintainOptions, replaced wholesale by cfg.Maintenance when one is supplied, with
// the individual knobs applied on top.
func resolveMaintainOptions(cfg Config) db.MaintainOptions {
	opts := defaultMaintainOptions()
	if cfg.Maintenance != nil {
		opts = *cfg.Maintenance
	}
	if cfg.ArchiveIndexMinDemand != 0 {
		opts.ArchiveIndexMinDemand = cfg.ArchiveIndexMinDemand
	}
	if opts.ArchiveIndexMinDemand < 0 {
		opts.ArchiveIndexMinDemand = 0 // negative means off, which classad spells as zero
	}
	if cfg.ArchiveIndexBackfillBytes != 0 {
		opts.ArchiveIndexBackfillBytes = cfg.ArchiveIndexBackfillBytes // same spelling as classad
	}
	if cfg.ArchiveMergeDisabled {
		opts.ArchiveMergeDisabled = true
	}
	if cfg.ArchiveMergeBytesPerPass > 0 {
		opts.ArchiveMerge.MaxBytesPerPass = cfg.ArchiveMergeBytesPerPass
	}
	return opts
}

func defaultMaintainOptions() db.MaintainOptions {
	const hotTopN = 32
	return db.MaintainOptions{
		HotTopN:                  hotTopN,
		SchemaScanHotTopN:        hotTopN,
		ArchiveSchemaScanHotTopN: hotTopN,
		Retrain:                  true,
		MinIndexDemand:           10,
		ArchiveIndexMinDemand:    defaultArchiveIndexMinDemand,
		IndexBudgetHighFrac:      0.10,
	}
}

// defaultArchiveIndexMinDemand is the probe count at which an archive earns an index.
// classad leaves the option at 0, which switches archive index auto-tune off entirely, so
// until this was set the archive's demand counters were collected and checkpointed every
// pass and then never acted on.
//
// Ten times the mutable MinIndexDemand, because the two costs are not comparable. A mutable
// index is built from live data already in memory; an archive index is backfilled by
// decompressing history -- bounded by ArchiveConfig.IndexBackfillBytes, 1 GiB by default
// (~128 segments, a few seconds), and the tuner refuses to run at all on an archive whose
// backfill is explicitly unbounded. Auto-DROP stays force-disabled for archives, so a wrong
// add is also a permanent one; the threshold is what has to carry the caution.
//
// 100 against the 7-day demand half-life asks for a sustained read pattern rather than one
// operator's afternoon of ad-hoc history queries. Anything a dashboard, the web UI or a
// recurring report filters on clears it within a day; a one-off investigation does not get
// near it and ages out.
//
// A conservative non-zero number beats leaving the feature dark: the failure mode of too
// high is the status quo -- an archive that scans what it could have pruned.
const defaultArchiveIndexMinDemand = 100

// Catalog returns the table catalog.
func (s *Service) Catalog() *db.Catalog { return s.cat }

// SnapshotWriteVersion is Config.SnapshotWriteVersion: 0 for the latest format, or the version
// pinned for builds that read nothing newer.
func (s *Service) SnapshotWriteVersion() int { return s.snapVersion }

// DB returns the default table's database (for HA layers that stream commits or
// drive snapshots). Multi-table HA is not yet wired; HA operates on the default
// table. The caller must not close it; Service.Close owns its lifetime.
func (s *Service) DB() *db.DB {
	d, _ := s.cat.Table(s.defaultTable)
	return d
}

// Owners returns the registry of tables owned by in-process writers. Managers register the
// tables their writers maintain; the server refuses remote writes to them.
func (s *Service) Owners() *TableOwners { return s.owners }

// ACLs returns the table ACLs every connection is served under.
func (s *Service) ACLs() *TableACLs { return s.acls }

// tableExists reports whether the catalog holds a table, archive or view named name.
func (s *Service) tableExists(name string) bool {
	if _, ok := s.cat.Table(name); ok {
		return true
	}
	if _, ok := s.cat.ArchiveTable(name); ok {
		return true
	}
	_, ok := s.cat.View(name)
	return ok
}

// allTables lists the catalog's tables, archives and views.
func (s *Service) allTables() []string {
	out := append(s.cat.Tables(), s.cat.ArchiveTables()...)
	return append(out, s.cat.Views()...)
}

// LevelOf returns the level a CEDAR connection is served at.
func (s *Service) LevelOf(c *cedarserver.Conn) Level {
	level, _ := s.effectiveLevel(c)
	return level
}

// LevelFor returns the level the ALLOW_* tables give user connecting from addr.
func (s *Service) LevelFor(addr, user string) Level {
	return s.levelWithin(addr, user, func(string) bool { return true })
}

// RPC returns the underlying dbrpc server (for HA layers that serve replica
// connections). Its lifetime is owned by Service.
func (s *Service) RPC() *dbrpc.Server { return s.rpc }

// RegisterOn wires the DB session command onto a CEDAR command server. It is
// registered at READ: the server's Authorizer admits any authorized reader, and
// the handler escalates to WRITE/ADMINISTRATOR/DAEMON per identity.
func (s *Service) RegisterOn(srv *cedarserver.Server) {
	srv.Handle(command.DBSession, s.handleSession, "READ")
}

// handleSession serves one authenticated CEDAR connection as a dbrpc multiplex,
// scoped to the connection's effective authorization level.
func (s *Service) handleSession(ctx context.Context, c *cedarserver.Conn) error {
	return s.serveConn(ctx, c, false, 0)
}

// ServeReplica serves c, a DBReplicate connection whose replication hello the HA layer has
// already exchanged and accepted, as a dbrpc multiplex marked as an identified replica
// (SessionInfo.Replica).
func (s *Service) ServeReplica(ctx context.Context, c *cedarserver.Conn) error {
	return s.serveConn(ctx, c, true, 0)
}

// ServeReplicaVersion is ServeReplica for a follower whose hello stated table-ACL version v
// (SessionInfo.ReplicaACLVersion).
func (s *Service) ServeReplicaVersion(ctx context.Context, c *cedarserver.Conn, v int) error {
	return s.serveConn(ctx, c, true, v)
}

// LevelAndPeer returns the level a CEDAR connection is served at and who it is.
func (s *Service) LevelAndPeer(c *cedarserver.Conn) (Level, Peer) {
	level, _ := s.effectiveLevel(c)
	return level, PeerOf(c)
}

func (s *Service) serveConn(ctx context.Context, c *cedarserver.Conn, replica bool, replicaVersion int) error {
	level, allowed := s.effectiveLevel(c)
	if level != allowed {
		// Debug, once per connection: the Info line below already says which level the session
		// got, and this one says why it is lower than the ALLOW_* tables grant the identity.
		s.log.Debug("htcondordb session level bounded by the credential's authorization limits",
			"remote", c.RemoteAddr, "user", peerUser(c), "allow_level", allowed.String(),
			"level", level.String(), "limits", c.AuthorizationLimits())
	}
	opts, closeHooks := s.SessionOptions(SessionInfo{Peer: PeerOf(c), Level: level, Replica: replica, ReplicaACLVersion: replicaVersion})
	defer closeHooks()
	// Names the connection for diagnostics only: it is what a per-query log line and a
	// slow-query exemplar report as the user who ran the expensive query. Authorization
	// is already decided by level.
	opts.Peer = peerUser(c)
	opts.TraceRequest = s.traceHookFor(c.AuthorizationUser())
	peer := PeerOf(c)
	if hook := s.queryLogHook(peerUser(c), peer.Acting.User, c.RemoteAddr); hook != nil {
		opts.QueryLog = hook
	}
	// SET ROLE and requests acting for a user (impersonate.go).
	opts.Act = s.actFor(c, level, peer)

	// Logged at Info so an operator can see, per connection, the identity that
	// authenticated and the access level it was granted -- the answer to "why am
	// I read-only?" (the mapped user was not authorized for WRITE, or the daemon
	// is a read-only replica).
	s.log.Info("htcondordb session opened",
		"remote", c.RemoteAddr, "user", peerUser(c), "level", level.String(),
		"read_only", opts.ReadOnly, "private_visible", opts.IncludePrivate, "replica", replica)

	conn := dbrpc.NewCedarConn(ctx, c.Stream)
	err := s.rpc.ServeConnOpts(conn, opts)
	// A clean close (client hung up, daemon shutting down) is Debug-only noise. An
	// unexpected error -- notably an AES-GCM authentication failure, which means the
	// encrypted stream was corrupted (e.g. a client that writes concurrently on one
	// connection without serializing) -- is a real operational signal, so surface it at
	// Warn even at the default log level.
	switch {
	case isPeerHangup(err):
		// A bare io.EOF means the header read got ZERO bytes: the peer closed exactly on a
		// frame boundary, having sent every request it intended to. That is a client hanging
		// up, not a failure, and reporting it as err="failed to read frame header: EOF" reads
		// like one. The wire already distinguishes this from a truncated frame (io.ReadFull
		// returns io.ErrUnexpectedEOF when a header arrives partially), so no goodbye message
		// is needed to tell them apart -- an explicit close RPC would add protocol surface and
		// a compatibility matrix without telling the server anything it cannot already see.
		s.log.Debug("htcondordb session closed by peer", "remote", c.RemoteAddr)
	case isCleanClose(err):
		s.log.Debug("htcondordb session closed", "remote", c.RemoteAddr, "err", errString(err))
	default:
		s.log.Warn("htcondordb session closed with error", "remote", c.RemoteAddr, "err", errString(err))
	}
	return err
}

// queryLogHook returns the dbrpc per-query log callback for a connection, or nil
// when per-query logging is disabled (HTCONDORDB_LOG_QUERIES off). When enabled it
// logs each streamed query -- op, table, constraint, LIMIT, rows returned,
// duration and (for an aggregate) its grouping, plus the peer identity --
// through the condor logger (s.log bridges slog into it). It surfaces expensive query patterns operationally, e.g. a
// client pulling every attribute of every ad (a full scan with a large row count)
// instead of pushing a projection or LIMIT down.
func (s *Service) queryLogHook(user, acting, remote string) func(dbrpc.QueryLog) {
	if !s.logQueries {
		return nil
	}
	return func(q dbrpc.QueryLog) {
		attrs := []any{
			"op", q.Op, "table", q.Table, "constraint", q.Constraint,
			"limit", q.Limit, "rows", q.Rows, "duration", q.Duration,
			"user", user, "acting_user", acting, "remote", remote,
		}
		// An aggregate's grouping is logged beside its constraint, because the constraint
		// alone does not say what the query asked for: `rows` counts GROUPS for one, and
		// how it groups is what decides whether it was answered from the columns or by
		// rebuilding every matched record.
		if g := q.GroupingText(); g != "" {
			attrs = append(attrs, "group_by", g)
		}
		if a := q.AggregatesText(); a != "" {
			attrs = append(attrs, "aggregates", a)
		}
		s.log.Info("htcondordb query", attrs...)
	}
}

// ServeOptions is ServeOptionsFor a peer known only by its CEDAR session (no authenticated
// identity, so it writes no identity-owned table).
func (s *Service) ServeOptions(level Level, sessionID string) dbrpc.ServeOptions {
	return s.ServeOptionsFor(level, Peer{SessionID: sessionID})
}

// ServeOptionsFor builds the dbrpc options for one client connection from peer: its access
// level, the daemon-wide read-only override, the per-table gates of the table ACLs (TableACLs:
// TableAccess for reads, row writes and DECRYPT; TableWritable for reshaping a table), and the
// catalog tables.
//
// The gate applies at every level, DAEMON included: a table an in-process writer owns (a schedd
// mirror, a replica, an importer's archive) changes only through that writer, and a table owned
// by identities (HTCONDORDB_TABLE_<NAME>_OWNER) only from a connection authenticated as one of
// them. Operator actions on a table an in-process writer owns (truncate, rotate, retention) go
// through the owner instead, over DBSyncControl.
func (s *Service) ServeOptionsFor(level Level, peer Peer) dbrpc.ServeOptions {
	opts := serveOptionsFor(level)
	if s.forceReadOn {
		opts.ReadOnly = true
	}
	opts.TableWritable = s.acls.DDLGateFor(level, peer)
	opts.TableAccess = s.acls.AccessFor(level, peer)
	opts.Virtual = s.acls.CatalogFor(level)
	return opts
}

// ConnHooks attach to one DBSession connection: what SetSessionHook's function returns for it.
// Every field is optional.
type ConnHooks struct {
	// Access wraps the connection's TableAccess.
	Access func(func(string) dbrpc.TableAccess) func(string) dbrpc.TableAccess
	// OnRead is the connection's dbrpc ServeOptions.OnRead: the tables each request reads, and
	// the one of them, if any, it may not read.
	OnRead func(op string, tables []string) (refused string)
	// Close is called once the connection has closed.
	Close func()
}

// SessionInfo describes a DBSession or DBReplicate connection to the session hook.
type SessionInfo struct {
	Peer  Peer
	Level Level
	// Replica is a DBReplicate connection: a follower that identified itself in a replication
	// hello the HA layer accepted.
	Replica bool
	// ReplicaACLVersion is the table-ACL version that follower stated in its hello (0 when not
	// known): below RLSProtocolVersion it does not enforce row-level security.
	ReplicaACLVersion int
}

// SetSessionHook sets a function called for each DBSession and DBReplicate connection as it
// opens; the hooks it returns apply to that connection alone. Only those connections have them:
// the HA layer uses them to see replication sessions, which arrive there and nowhere else. Set
// before serving.
func (s *Service) SetSessionHook(f func(SessionInfo) ConnHooks) { s.onSession = f }

// SessionOptions is ServeOptionsFor with the session hooks (SetSessionHook) applied, as a DBSession
// or DBReplicate connection is served. Call the returned function once the connection has closed.
func (s *Service) SessionOptions(info SessionInfo) (dbrpc.ServeOptions, func()) {
	opts := s.ServeOptionsFor(info.Level, info.Peer)
	if s.onSession == nil {
		return opts, func() {}
	}
	h := s.onSession(info)
	if h.Access != nil {
		opts.TableAccess = h.Access(opts.TableAccess)
	}
	opts.OnRead = h.OnRead
	if h.Close == nil {
		return opts, func() {}
	}
	return opts, h.Close
}

// traceHookFor is the TraceRequest hook for a connection authorized as user: the service's
// hook when tracing is on and user is a trusted peer, else nil, which dbrpc skips entirely.
//
// user is the identity the connection was authorized as (Conn.AuthorizationUser), the same
// one effectiveLevel decides access by, so a session that did not authenticate is
// "unauthenticated@unmapped" whatever user its record names.
func (s *Service) traceHookFor(user string) func(context.Context, dbrpc.TracedRequest) func(dbrpc.TraceResult) {
	if s.traceRequest == nil || !traceTrusted(user, s.tracePeers) {
		return nil
	}
	return s.traceRequest
}

// traceTrusted reports whether user is one of the trusted identities.
//
// Each entry is compared as HTCondor compares two fully-qualified users (is_same_user with
// COMPARE_DOMAIN_FULL, authz.SameUser): the user part exactly, the domain case-insensitively,
// because HTCondor reports a peer's domain in lower case whatever case the configuration
// spells it in. No wildcards: the list names the few services allowed to have their traces
// recorded, and a pattern that also matched a user's identity would undo the point of it.
func traceTrusted(user string, trusted []string) bool {
	if user == "" {
		return false
	}
	for _, t := range trusted {
		if authz.SameUser(user, t) {
			return true
		}
	}
	return false
}

// serveOptionsFor maps an access level to the dbrpc serving options.
func serveOptionsFor(level Level) dbrpc.ServeOptions {
	switch level {
	case LevelDaemon:
		// Only a DAEMON-authorized peer sees private (secret) attributes -- matching the
		// HTCondor daemons, where secret material is a DAEMON-level capability, not WRITE.
		// DAEMON also carries the privileged admin surface (e.g. the encryption toggle).
		return dbrpc.ServeOptions{ReadOnly: false, IncludePrivate: true, Privileged: true}
	case LevelAdministrator:
		// ADMINISTRATOR is the people operating the daemon: operator maintenance (indexes,
		// compaction, truncate, retention, ...) but not private attributes, and not the
		// DAEMON-only requests that hand out or change what keeps secrets.
		return dbrpc.ServeOptions{ReadOnly: false, IncludePrivate: false, Administrator: true}
	case LevelWrite:
		// WRITE may read and write ads but does NOT see private attributes: a submitter
		// can add/update jobs without gaining visibility into other principals' secrets.
		return dbrpc.ServeOptions{ReadOnly: false, IncludePrivate: false}
	default: // LevelRead
		return dbrpc.ServeOptions{ReadOnly: true, IncludePrivate: false}
	}
}

// effectiveLevel returns the level the connection is served at, and the level the ALLOW_/DENY_
// tables alone grant its identity. The command was already gated at READ -- by the server's
// Authorizer and by the session's authorization bounding set -- so a peer that reaches here holds
// at least READ; we escalate by probing DAEMON, then ADMINISTRATOR, then WRITE.
//
// A level counts only if the identity is authorized at it AND it lies inside the session's
// bounding set, which is how an HTCondor daemon decides a level inside a command handler
// (Sock::isAuthorizationInBoundingSet before IpVerify). The bounding set is the credential's:
// an IDTOKEN's "condor:/<LEVEL>" scopes (no such scope: no bounding set, so an unscoped token
// is limited by its identity alone; any other scope is ignored), a SciToken's condor scopes
// (always bounded, so a SciToken naming no level reaches no level above ALLOW), or a CLAIMTOBE
// session's command level. Each level in the set brings the levels it implies: DAEMON brings
// WRITE and READ, ADMINISTRATOR brings WRITE and READ, WRITE brings READ. So a READ-scoped
// token is served at READ whatever ALLOW_DAEMON says of its identity. The set is kept with the
// cached session, so a connection that resumes the session is bounded the same way.
//
// The identity is the one the dispatch authorized (Conn.AuthorizationUser): a session that did
// not authenticate is "unauthenticated@unmapped" whatever user its record names, as HTCondor's
// getFullyQualifiedUser reports it.
func (s *Service) effectiveLevel(c *cedarserver.Conn) (level, allowed Level) {
	user := c.AuthorizationUser()
	addr := c.RemoteAddr
	allowed = s.levelWithin(addr, user, func(string) bool { return true })
	if c.AuthorizationLimits() == nil {
		return allowed, allowed
	}
	return s.levelWithin(addr, user, c.InAuthorizationBoundingSet), allowed
}

// levelWithin returns the highest of DAEMON, ADMINISTRATOR and WRITE that inBound admits and the
// identity is authorized at, or READ.
func (s *Service) levelWithin(addr, user string, inBound func(perm string) bool) Level {
	switch {
	case inBound("DAEMON") && s.authorize("DAEMON", addr, user):
		return LevelDaemon
	case inBound("ADMINISTRATOR") && s.authorize("ADMINISTRATOR", addr, user):
		return LevelAdministrator
	case inBound("WRITE") && s.authorize("WRITE", addr, user):
		return LevelWrite
	default:
		return LevelRead
	}
}

// Close stops background work and closes the database.
func (s *Service) Close() error {
	begin := func(name string) time.Time {
		if s.onClosePhaseStart != nil {
			s.onClosePhaseStart(name)
		}
		return time.Now()
	}
	phase := func(name string, start time.Time) {
		if s.onClosePhase != nil {
			s.onClosePhase(name, time.Since(start))
		}
	}
	if s.stopReaper != nil {
		t := begin("stop-reaper")
		s.stopReaper()
		phase("stop-reaper", t)
	}
	// The long one. rpc.Close asks every maintenance pass to stop at its next safe boundary and
	// then waits for it, because the catalog close below unmaps the segments those passes are
	// reading. The wait is therefore not something that can be cut short and skipped past -- see
	// the comment on bgWG.Wait in dbrpc -- which is exactly why it is worth timing.
	t := begin("drain-rpc")
	s.rpc.Close()
	phase("drain-rpc", t)

	t = begin("close-catalog")
	err := s.cat.Close()
	phase("close-catalog", t)
	return err
}

// peerUser is the authenticated fully-qualified user, or "" for an
// unauthenticated/raw peer.
func peerUser(c *cedarserver.Conn) string {
	if c.Negotiation != nil {
		return c.Negotiation.User
	}
	return ""
}

// peerSession is the CEDAR session id the connection runs on ("" for a raw command).
func peerSession(c *cedarserver.Conn) string {
	if c.Negotiation != nil {
		return c.Negotiation.SessionId
	}
	return ""
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// isCleanClose reports whether a connection ended the ordinary way -- no error, the
// peer hung up (EOF), or the daemon is shutting down (context cancelled) / the listener
// was closed. Anything else (a decode/authentication failure, an unexpected transport
// error) is an anomaly worth logging at Warn rather than burying at Debug.
// isPeerHangup reports whether a connection ended with the peer simply closing it between
// requests: io.ReadFull on the 5-byte frame header consumed nothing and returned io.EOF. It is
// the ordinary end of every well-behaved client session, so it carries no error worth printing.
//
// A header that arrives only partially yields io.ErrUnexpectedEOF, which is a truncated frame
// and NOT this. No guard is needed to exclude it -- the two are distinct sentinels and
// errors.Is(io.ErrUnexpectedEOF, io.EOF) is false -- but the distinction is the whole point of
// matching on the bare EOF, so TestPeerHangupIsDistinguishedFromTruncation pins it.
func isPeerHangup(err error) bool {
	return errors.Is(err, io.EOF)
}

func isCleanClose(err error) bool {
	return err == nil ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, net.ErrClosed)
}
