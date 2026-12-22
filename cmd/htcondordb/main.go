// Command htcondordb runs the HTCondor ClassAd database as a Go daemon.
//
// It serves the embedded ClassAd-log database (a transactional key/ad store with
// constraint queries, matchmaking, ordered indexes, and change watches) over a
// single CEDAR command, enforcing HTCondor READ / WRITE / ADMINISTRATOR / DAEMON authorization:
//
//   - READ  clients get a read-only view with private attributes stripped;
//   - WRITE clients get full read/write;
//   - ADMINISTRATOR clients additionally run operator maintenance (indexes, compaction, ...);
//   - DAEMON clients additionally see private attributes and reach the HA/replication surface.
//
// It runs under condor_master like any DaemonCore daemon (shared-port endpoint,
// DC_SET_READY / DC_CHILDALIVE, privilege drop on start, SIGHUP reconfigure),
// mirroring cmd/golang-negotiator and cmd/golang-collector.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/dustin/go-humanize"
	"github.com/htcondor/cedar/addresses"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/authz"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/dbdir"
	"github.com/htcondor/htcondordb/locate"
	"github.com/htcondor/htcondordb/metrics"
	"github.com/htcondor/htcondordb/schedule"
	"github.com/htcondor/htcondordb/server"
	"github.com/htcondor/htcondordb/userfunc"
)

// version is stamped at build time via `-ldflags "-X main.version=..."` (see the
// Makefile); it is "dev" for a plain `go build`.
var version = "dev"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "htcondordb:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":0", "fallback TCP listen address when not inheriting a shared-port endpoint")
	showVersion := flag.Bool("version", false, "print version and exit")
	// condor_master appends these standard DaemonCore flags for a daemon not in
	// its built-in list; accept them so flag.Parse does not reject our launch.
	// -local-name additionally scopes config lookups (HTCONDORDB.<key> beats <key>).
	localName := flag.String("local-name", "", "HTCondor subsystem local-name; passed by condor_master")
	_ = flag.String("sock", "", "HTCondor shared-port endpoint name; accepted for compatibility (fd inherited via CONDOR_INHERIT)")
	benchFlags := registerBenchmarkFlags()
	benchClientFlags := registerBenchmarkClientFlags()
	flag.Parse()

	if *showVersion {
		fmt.Println("htcondordb", version)
		fmt.Println("columnar SIMD engine:", simdEngineStatus())
		return nil
	}

	// Benchmark mode takes over here, BEFORE any configuration is read. It serves generated
	// data with anonymous reads, so it must never be holding a SPOOL, a pool password or an
	// advertise address that it is merely declining to use.
	if *benchFlags.on {
		return runBenchmark(context.Background(), benchFlags.cfg, os.Stdout)
	}

	// The client half of benchmark mode, intercepted in the same place and for the same reason:
	// it talks to a server over a plain socket and has no use for this host's configuration.
	if benchClientFlags.cfg.Addr != "" {
		ccfg, cerr := benchClientFlags.resolve(benchFlags.cfg.Clients, benchFlags.cfg.Iterations)
		if cerr != nil {
			return cerr
		}
		return runBenchmarkClient(context.Background(), ccfg, os.Stdout)
	}

	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "HTCONDORDB", LocalName: *localName})
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	// Bootstrap logging and condor_master integration (drops privileges to the
	// condor user when started as root).
	d, err := daemon.New(daemon.Options{Subsys: "HTCONDORDB", LocalName: *localName, Config: cfg})
	if err != nil {
		return err
	}
	log := d.Logger()
	slog.SetDefault(d.Slog()) // route cedar's server/security slog into our log

	// Time each startup phase: everything from here to the listener used to be silent, so a slow
	// start showed only as a gap between two timestamps.
	boot := newStartupTimer(log)

	// Explain a slow reopen: log when a table's/archive's sealed segments were NOT all
	// index-adopted at open (classad #208), so the rebuild that dominates a slow startup names
	// its cause (no sidecar file / rejected sidecar / stale attribute section) instead of showing
	// only as elapsed time. Silent on a clean fast open (every segment adopted). Set once, before
	// the catalog opens below.
	collections.OpenIndexDiagHook = func(dg collections.OpenIndexDiag) {
		if dg.AttrIndexAdopted < dg.SealedSegments {
			log.Info(logging.DestinationGeneral, "columnar index adoption at open",
				"dir", dg.Dir, "sealed", dg.SealedSegments, "sidecarFiles", dg.SidecarFiles,
				"keyAdopted", dg.KeyIndexAdopted, "attrAdopted", dg.AttrIndexAdopted,
				"reasons", fmt.Sprint(dg.Reasons))
		}
		// A live delta in a SEALED segment breaks the seal-collapse invariant every collapse
		// pass is built on: nothing will ever find it, so its base is never rewritten, the next
		// compaction reclaims that base, and the key becomes permanently unreadable and
		// unwritable. Warn with the keys, because this is the moment the damage is still
		// identifiable -- afterwards it surfaces only as a refused write on a key nobody can
		// tie back to a cause.
		if dg.StrandedSealedDeltas > 0 {
			keys := make([]string, 0, len(dg.StrandedSealedKeys))
			for _, k := range dg.StrandedSealedKeys {
				keys = append(keys, string(k))
			}
			log.Warn(logging.DestinationGeneral, "stranded delta fragments in sealed segments",
				"dir", dg.Dir, "count", dg.StrandedSealedDeltas, "keys", fmt.Sprint(keys))
		}
		// Name the phase that dominated a slow open (classad #214). When every sidecar adopts
		// cleanly the adoption line above stays silent, so a slow reopen would otherwise show only
		// as one elapsed number; this breaks it into phases. Thresholded so a fast open is quiet.
		if openTimingTotal(dg.Timing) >= time.Second {
			log.Info(logging.DestinationGeneral, "table open phase timing", openTimingFields(dg)...)
		}
	}

	// Server-side security policy for our command socket (SEC_* knobs). The
	// negotiated command is DBSession; DAEMON is the strongest level we serve.
	sec, err := htcondor.GetServerSecurityConfig(d.Config(), command.DBSession, "DAEMON")
	if err != nil {
		return fmt.Errorf("building security config: %w", err)
	}
	boot.mark("security-config")
	// This daemon gates every operation on the peer's authenticated identity
	// (READ vs WRITE vs DAEMON), so authorization is meaningless without an
	// identity. HTCondor's default SEC_*_AUTHENTICATION is OPTIONAL, and
	// OPTIONAL+OPTIONAL negotiates to *no* authentication -- leaving every peer
	// anonymous and therefore read-only. Prefer authentication instead: it runs
	// whenever the peer offers a mutually-supported method (so a local client
	// maps to its user via FS) but still admits a peer with no method (which
	// stays anonymous/read-only). An admin who really wants OPTIONAL/NEVER can
	// set SEC_DEFAULT_AUTHENTICATION explicitly and this leaves it untouched.
	if sec.Authentication == security.SecurityOptional {
		sec.Authentication = security.SecurityPreferred
	}
	// Tell every client what this build's dbrpc can do, so it need not find
	// out by being refused. Carried in the post-auth ad and kept with the
	// session, so a resumed connection answers as the first one did.
	sec.SessionAttrs = dbrpc.ServerSessionAttrs()
	srv := cedarserver.New(sec)

	// Per-command ALLOW_/DENY_ authorization from the configuration. The policy
	// is held behind an atomic pointer and rebuilt on reconfigure (SIGHUP /
	// condor_reconfig), so an ALLOW_WRITE change takes effect on the next
	// connection without a daemon restart. The authorize closure reads the
	// current policy race-free.
	var policyPtr atomic.Pointer[authz.Policy]
	policy, err := authz.NewPolicy(d.Config(), "HTCONDORDB")
	if err != nil {
		return fmt.Errorf("building authorization policy: %w", err)
	}
	boot.mark("authz-policy")
	policyPtr.Store(policy)
	authorize := func(perm, peerAddr, user string) bool {
		// A CEDAR family/parent session is a pre-shared key this daemon minted and handed only
		// to its own supervised children over a private channel (CONDOR_PRIVATE_INHERIT);
		// possessing it proves a trusted, daemon-managed identity. Grant it DAEMON so a
		// supervised exporter child can reach the DAEMON-gated dbrpc surface without the
		// operator having to list condor@parent in ALLOW_DAEMON. An attacker cannot present
		// this identity without the session key, which never leaves the child's environment.
		if perm == "DAEMON" && (user == "condor@parent" || user == "condor@family") {
			return true
		}
		return policyPtr.Load().Authorize(perm, peerAddr, user)
	}
	srv.Authorizer = authorize

	// Fully-qualify a bare authenticated identity with the local domain, mirroring
	// the C++ FS authenticator (condor_auth_fs.cpp setRemoteDomain(getLocalDomain())):
	// FS auth yields a bare username, but ALLOW_<PERM> entries of the form "user@host"
	// are matched against the *fully-qualified* user ("user@domain"), so without this
	// a local FS-authenticated peer could never match a user rule and would fall back
	// to read-only. An anonymous peer (empty identity) and an already-qualified
	// identity (one containing '@', e.g. from token/SSL auth) are left untouched.
	if dom := localUIDDomain(cfg); dom != "" {
		srv.FQUMapper = func(authUser, _ string) string {
			if authUser == "" || strings.ContainsRune(authUser, '@') {
				return "" // keep as-is: anonymous, or already fully-qualified
			}
			return authUser + "@" + dom
		}
	}

	d.OnReconfig(func(newCfg *config.Config) {
		p, perr := authz.NewPolicy(newCfg, "HTCONDORDB")
		if perr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: keeping old authorization policy", "err", perr.Error())
			return
		}
		policyPtr.Store(p)
		log.Info(logging.DestinationGeneral, "reloaded authorization policy on reconfigure")
	})

	// Resolve the HA configuration (standalone / leader-follower / consistent).
	boot.mark("server-setup")
	ha, err := detectHA(cfg)
	if err != nil {
		return err
	}

	// Encryption at rest (opt-in via HTCONDORDB_ENCRYPT_AT_REST): wrap each table's
	// master key under the pool signing keys. Node-local -- a follower uses its own keys.
	poolKeys, encAttrs, err := encryptionConfig(cfg)
	if err != nil {
		return err
	}
	if len(poolKeys) > 0 {
		log.Info(logging.DestinationGeneral, "encryption at rest enabled",
			"pool_keys", len(poolKeys), "extra_encrypted_attrs", len(encAttrs))
	}

	// The database service. A follower (or a non-leader raft node) serves
	// read-only: writes go to the leader.
	boot.mark("ha-detect")
	logQueries := configBool(cfg, "HTCONDORDB_LOG_QUERIES")
	// Query aggregation is on unless explicitly turned off, so `.slow` answers without an
	// operator having had to predict they would want it.
	noQueryStats := configBoolDefaultTrueIsFalse(cfg, "HTCONDORDB_QUERY_STATS")
	memoryTables := splitAttrs(getStr(cfg, "HTCONDORDB_MEMORY_TABLES"))
	// Take an exclusive lock on the database directory before opening it, so a second daemon
	// pointed at the same dir (e.g. a restart that overlaps the old process, or a misconfigured
	// second instance) refuses to start rather than double-opening the mmap'd segments and
	// corrupting them. No-op for an in-memory database (empty dir).
	dbDir := databaseDir(d, cfg)
	unlockDB, err := lockDatabaseDir(dbDir)
	if err != nil {
		return err
	}
	defer unlockDB()
	// HTCONDORDB_DELTA_MAX bounds delta-record chains; unset (0) takes the library default, which
	// is ENABLED. Negative turns delta records off for new writes -- see server.Config.DeltaMax
	// for why turning them off is not the same as never having had them.
	// HTCONDORDB_QUERY_PARALLELISM: 0 (unset) takes the library's auto policy, 1 serializes
	// scans, N>=2 caps workers per query. Worth reaching for when a profile shows the scan's
	// fan-out costing more than the records it is dividing up.
	deltaMax := configInt(cfg, "HTCONDORDB_DELTA_MAX")
	if deltaMax < 0 {
		log.Info(logging.DestinationGeneral, "delta records disabled (HTCONDORDB_DELTA_MAX < 0)")
	}

	// HTCONDORDB_ARCHIVE_INDEX_MIN_DEMAND is the query count at which the maintenance pass
	// adds an index to an archive (history) table. Unset (0) takes the built-in default; a
	// negative value turns archive index auto-tune off. Separate from the mutable tables'
	// threshold because an archive index is backfilled by decompressing history -- see
	// server.Config.ArchiveIndexMinDemand.
	archiveIndexMinDemand := int64(configInt(cfg, "HTCONDORDB_ARCHIVE_INDEX_MIN_DEMAND"))
	if archiveIndexMinDemand < 0 {
		log.Info(logging.DestinationGeneral,
			"archive index auto-tune disabled (HTCONDORDB_ARCHIVE_INDEX_MIN_DEMAND < 0)")
	}

	// Set when the close begins; the OnClosePhase hooks below report into it. Atomic because the
	// hooks are installed now and the timer is created on the shutdown path.
	var closer atomic.Pointer[closeTimer]

	archiveIndexBackfillBytes := archiveIndexBackfillBudget(cfg, log)

	// HTCONDORDB_ARCHIVE_MERGE (default on) and HTCONDORDB_ARCHIVE_MERGE_BYTES_PER_PASS: the
	// maintenance pass merges small cold archive segments, bounded per pass. The switch is the
	// lever for turning that off without touching the rest of archive maintenance.
	archiveMergeOff := configBoolDefaultTrueIsFalse(cfg, "HTCONDORDB_ARCHIVE_MERGE")
	if archiveMergeOff {
		log.Info(logging.DestinationGeneral, "archive segment merging disabled (HTCONDORDB_ARCHIVE_MERGE = false)")
	}
	archiveMergeBytes := configBytes(cfg, "HTCONDORDB_ARCHIVE_MERGE_BYTES_PER_PASS")

	// The catalog open starts here and is the long, quiet part of a start; beat while it runs.
	// The defer covers the failure paths between here and the listener, where the explicit stop
	// below never runs; stopping twice is harmless.
	boot.startProgress(dbDir)
	defer boot.stopProgress()
	// Let the heartbeat see inside a single table's open. Every other signal this daemon has
	// about the catalog open fires when a table FINISHES, so the one archive that takes eleven
	// minutes is the one that reports nothing for eleven minutes. This hook is the storage
	// layer's in-flight report -- phase, and segments done out of that phase's total -- which is
	// both what the beat counts down and what the throughput estimate is measured from. Set once,
	// before the open, as the hook's contract requires; the timer drops reports that arrive after
	// the start is over.
	collections.OpenProgressHook = boot.onOpenProgress

	// Bound before the open, not after it: see obsserver.go. pprof and /startupz answer for the
	// whole of the open; /metrics joins them once there is a catalog to read.
	obs := startObservability(cfg, log, boot.statusLine)
	defer obs.Close()

	// HTCONDORDB_OTEL_ENDPOINT: record the requests a caller traced. Unset leaves the hook nil.
	// Deferred before the store's close, so it runs after it: spans end as requests finish.
	traceRequest, traceTrustedPeers, stopTracing := startTracing(cfg, log)
	defer stopTracing()

	snapVersion, err := snapshotWriteVersion(cfg)
	if err != nil {
		return err
	}
	svc, err := server.New(server.Config{
		OnPhase:               boot.record,
		OnTableOpen:           boot.recordTableOpen,
		OnSealMigrationResult: boot.recordSealMigration,
		// The close timer does not exist yet -- it starts when the close does, which is after
		// Serve returns. The hooks read it through the pointer so Close can report into a timer
		// created long after the service was built.
		OnClosePhaseStart: func(name string) {
			if t := closer.Load(); t != nil {
				t.begin(name)
			}
		},
		OnClosePhase: func(name string, d time.Duration) {
			if t := closer.Load(); t != nil {
				t.record(name, d)
			}
		},
		Dir:                   dbDir,
		Authorize:             authorize,
		ForceReadOnly:         ha.forceReadOnly,
		Logger:                d.Slog(),
		LogQueries:            logQueries,
		TraceRequest:          traceRequest,
		TraceTrustedPeers:     traceTrustedPeers,
		DisableQueryStats:     noQueryStats,
		MemoryTables:          memoryTables,
		PoolKeys:              poolKeys,
		EncryptedAttrs:        encAttrs,
		DeltaMax:              deltaMax,
		QueryParallelism:      configInt(cfg, "HTCONDORDB_QUERY_PARALLELISM"),
		ArchiveIndexMinDemand: archiveIndexMinDemand,

		ArchiveIndexBackfillBytes: archiveIndexBackfillBytes,
		ArchiveMergeDisabled:      archiveMergeOff,
		ArchiveMergeBytesPerPass:  archiveMergeBytes,
		SnapshotWriteVersion:      snapVersion,
	})
	if err != nil {
		return err
	}
	// Closing the store runs AFTER Serve returns, so it happens after the daemon has already
	// logged "** HTCONDORDB stopped". Closing waits for an in-flight maintenance pass to reach
	// a safe boundary, which is not instant, and without these lines that wait is a silent gap:
	// the log says the daemon stopped and the process then sits there, so a shutdown killed
	// during the gap leaves a log showing a clean exit that never happened.
	defer func() {
		t := newCloseTimer(log)
		closer.Store(t)
		log.Info(logging.DestinationGeneral, "closing store")
		_ = svc.Close()
		log.Info(logging.DestinationGeneral, "store closed", t.finish()...)
	}()
	if logQueries {
		log.Info(logging.DestinationGeneral, "per-query logging enabled (HTCONDORDB_LOG_QUERIES)")
	}
	if noQueryStats {
		log.Info(logging.DestinationGeneral, "query aggregation disabled (HTCONDORDB_QUERY_STATS = false); .slow will report nothing")
	}
	if len(memoryTables) > 0 {
		log.Info(logging.DestinationGeneral, "in-memory (non-persistent) tables configured",
			"tables", strings.Join(memoryTables, ","))
	}

	// Restore-on-startup (disaster recovery): if HTCONDORDB_RESTORE_FILE names an existing
	// snapshot, load it before serving, then the file is moved aside so a restart serves
	// live data. An encrypted snapshot is opened with this daemon's pool keys.
	boot.mark("open-database")

	// The record of which schedule_meta row this daemon trusts lives under the database
	// directory, outside the catalog (see schedule.TrustStore).
	scheduleTrust := schedule.NewTrustStore(dbDir)
	ha.scheduleTrust = scheduleTrust
	// A restore that the daemon did not live through leaves the schedule_meta record set aside;
	// put it back before anything reads it.
	if rerr := scheduleTrust.RecoverSetAside(svc.Catalog()); rerr != nil {
		return rerr
	}
	if restoreFile := getStr(cfg, "HTCONDORDB_RESTORE_FILE"); restoreFile != "" && fileExists(restoreFile) {
		// The schedule_meta record is set aside first, so a record present after the restore is
		// the snapshot's: the administrator chose it, so its schedules are this daemon's. Without
		// one in the snapshot the record set aside is put back.
		if herr := scheduleTrust.SetAsideForRestore(svc.Catalog()); herr != nil {
			return herr
		}
		restored, rerr := svc.RestoreOnStartup(restoreFile)
		if verr := scheduleTrust.FinishRestore(svc.Catalog()); verr != nil {
			log.Warn(logging.DestinationGeneral, "restored schedules are not adopted", "err", verr.Error())
		}
		if rerr != nil {
			return fmt.Errorf("restore-on-startup from %s: %w", restoreFile, rerr)
		} else if restored {
			log.Info(logging.DestinationGeneral, "restored database from snapshot", "file", restoreFile)
			if ha.mode == modeConsistent {
				if ferr := forgetRestoredACLs(svc.Catalog(), d.Slog()); ferr != nil {
					return ferr
				}
			}
		}
	}

	// Table ACLs: table_acls is the daemon's from start-up, whatever it holds, so no session
	// writes it; its records apply only once this node has finalized table ACLs (aclStore.read).
	dropStrayCatalogTables(svc.Catalog(), d.Slog())
	aclStore := newACLStore(svc.Catalog(), svc.ACLs(), dbDir, d.Slog())
	aclStore.role = ha.aclRole
	ha.aclStore = aclStore
	if oerr := claimACLTable(svc.Owners()); oerr != nil {
		return oerr
	}
	// A restored table_acls applies, on standalone and leader-follower, only when its meta row
	// carries this node's finalization: a snapshot from before table ACLs, or from another daemon,
	// does not. A consistent member removed it above; raft rebuilds it.
	aclEnf := &aclEnforcement{acls: svc.ACLs(), audit: d.Audit(), log: d.Slog()}
	if aerr := aclEnf.apply(cfg); aerr != nil {
		return aerr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if aerr := aclEnf.apply(newCfg); aerr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: table ACL settings not reapplied", "err", aerr.Error())
		}
	})
	if ha.writesLocally() {
		aclStore.ensure()
	}
	aclStore.reload()
	aclMembersReg := newACLMembers(svc.ACLs(), d.Slog())
	ha.installSessionHook(svc, aclMembersReg)

	boot.mark("restore-snapshot")

	svc.RegisterOn(srv)

	// DC_NOP / DC_RECONFIG / DC_OFF so condor_ping, condor_reconfig -daemon and
	// condor_off -daemon work against this daemon's command port.
	boot.mark("register-commands")
	d.RegisterDefaultCommands(srv)

	// The audit journal daemon.New opened ($(LOG)/HtcondordbAuditLog unless HTCONDORDB_AUDIT_LOG
	// says otherwise): record this socket's security events in it and serve it over AUDIT_READ.
	serveAudit(srv, d.Audit(), policyPtr.Load)

	// Command-socket listener: the inherited shared-port endpoint under
	// condor_master, else a plain TCP bind.
	ln, err := d.Listener(func() (net.Listener, error) {
		return net.Listen("tcp", *listen)
	})
	if err != nil {
		log.Error(logging.DestinationGeneral, "listener setup failed", "err", err.Error())
		return err
	}
	boot.mark("listener")
	// Listening: the daemon is about to announce itself, so the heartbeat has nothing left to
	// report and must not interleave with that announcement.
	boot.stopProgress()
	defer func() { _ = ln.Close() }()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Log the keys the delta-chain collapse has parked, with why and what a read of each finds.
	go newCollapseReporter(log, catalogCollapseTables(svc.Catalog())).run(ctx)

	// Periodic encrypted backups: every HTCONDORDB_SNAPSHOT_INTERVAL seconds, write a
	// timestamped snapshot to HTCONDORDB_SNAPSHOT_DIR, keeping the most recent
	// HTCONDORDB_SNAPSHOT_KEEP (default 7). Disabled when either is unset/zero. A
	// follower snapshots its own (independently encrypted) copy.
	snapDir := getStr(cfg, "HTCONDORDB_SNAPSHOT_DIR")
	if snapDir != "" {
		if secs := configInt(cfg, "HTCONDORDB_SNAPSHOT_INTERVAL"); secs > 0 {
			keep := configInt(cfg, "HTCONDORDB_SNAPSHOT_KEEP")
			if keep <= 0 {
				keep = 7
			}
			go svc.RunPeriodicSnapshots(ctx, snapDir, time.Duration(secs)*time.Second, keep)
		}
	}

	// Enforce archive (history) table retention periodically (default hourly; 0 disables).
	// A no-op until an archive table exists.
	rotSecs := configInt(cfg, "HTCONDORDB_ARCHIVE_ROTATE_INTERVAL")
	if _, set := cfg.Get("HTCONDORDB_ARCHIVE_ROTATE_INTERVAL"); !set {
		rotSecs = 3600
	}
	// An archive's compression dictionary is retrained on the same maintenance boundary (default
	// daily; 0 disables). It is adopted lazily -- new writes use it, existing segments keep reading
	// on the dictionary they were written under -- so this costs a sample pass, not a reseal.
	retrainSecs := int(server.DefaultArchiveRetrainInterval / time.Second)
	if _, set := cfg.Get("HTCONDORDB_ARCHIVE_RETRAIN_INTERVAL"); set {
		retrainSecs = configInt(cfg, "HTCONDORDB_ARCHIVE_RETRAIN_INTERVAL")
	}
	if rotSecs > 0 {
		go svc.RunPeriodicArchiveMaintenanceEvery(ctx,
			time.Duration(rotSecs)*time.Second, time.Duration(retrainSecs)*time.Second)
	}

	// Schedd-sync mode: mirror a schedd's job_queue.log into a "jobs" table and its
	// history file into a "history" archive table (a read model of the schedd's state).
	// The manager (re)starts the tailers so a JOB_QUEUE_LOG / HISTORY /
	// HTCONDORDB_SYNC_SCHEDD change takes effect on condor_reconfig without a restart.
	// The in-process writers below each own their tables (server.TableOwners), and no table may
	// have two. A reconfigure that moves a table from one writer to another is refused for the
	// taker while the giver still holds it; ownerRetry re-applies the taker at the end.
	var ownerRetry reconfigRetry
	syncMgr := &scheddSyncManager{parent: ctx, svc: svc, logger: d.Slog()}
	// Stop the tailers (and WAIT for them) before svc.Close runs: a tailer
	// mid-commit writes the collections' mmap'd segments, which Close munmaps --
	// racing them faults (SIGSEGV in segment.append). Deferred after svc.Close is
	// deferred, so LIFO runs this first. Cancelling ctx alone does not join them.
	defer syncMgr.Stop()
	if serr := syncMgr.apply(cfg); serr != nil {
		return serr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if serr := ownerRetry.run("schedd-sync", newCfg, syncMgr.apply); serr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: schedd-sync not reapplied", "err", serr.Error())
			return
		}
	})

	// Mirror-out (follower end): regenerate a job_queue.log from the mirrored tables on a cadence,
	// so a follower that replicates a leader's schedd-sync tables re-emits a live, restorable backup
	// log. Reapplied on reconfigure. Off unless HTCONDORDB_MIRROR_JOB_QUEUE_LOG names a destination.
	mirrorMgr := &mirrorOutManager{parent: ctx, svc: svc, logger: d.Slog()}
	if merr := mirrorMgr.apply(cfg); merr != nil {
		return merr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if merr := mirrorMgr.apply(newCfg); merr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: mirror-out not reapplied", "err", merr.Error())
			return
		}
	})

	// Exporter manager: launch + supervise the standalone change-data exporters (kafkasync /
	// opensearchsync) as children, so registering an exporter (CreateExporter) is enough for the
	// daemon to run it -- each with a fresh, standalone inherited CEDAR session, as an
	// unprivileged user, restarted with backoff. Enabled by default (HTCONDORDB_MANAGE_EXPORTERS).
	expMgr := &exporterManager{parent: ctx, catalog: svc.Catalog(), logger: d.Slog(), daemonAddr: advertisedAddr(d, ln)}
	if eerr := expMgr.apply(cfg); eerr != nil {
		return eerr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if eerr := expMgr.apply(newCfg); eerr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: exporter manager not reapplied", "err", eerr.Error())
			return
		}
	})

	// Native-CEDAR fan-in replicators (cedarsync): mirror configured source htcondordbs'
	// tables/archives into local targets, selectively and Src-stamped, over a normal DBSession.
	// Reapplied on reconfigure. Off unless HTCONDORDB_REPLICATE_SOURCES is set.
	cedarMgr := &cedarSyncManager{parent: ctx, cat: svc.Catalog(), logger: d.Slog(), owners: svc.Owners()}
	// Like syncMgr, an in-process writer: stop-and-wait before svc.Close munmaps.
	defer cedarMgr.Stop()
	if cerr := cedarMgr.apply(cfg); cerr != nil {
		return cerr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if cerr := ownerRetry.run("cedar-sync", newCfg, cedarMgr.apply); cerr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: cedar-sync not reapplied", "err", cerr.Error())
		}
	})

	// Federation hub (federate): fan the spokes of an AP set -- schedds matching
	// HTCONDORDB_FEDERATE_SCHEDD_CONSTRAINT and/or static HTCONDORDB_FEDERATE_SPOKES -- into this
	// catalog. Reapplied on reconfigure. Off unless one of those is set; refused alongside schedd sync.
	fedMgr := newFederationManager(ctx, svc.Catalog(), svc.Owners(), d.Slog())
	// An in-process writer like syncMgr: stop-and-wait before svc.Close munmaps.
	defer fedMgr.Stop()
	if ferr := fedMgr.apply(cfg); ferr != nil {
		return ferr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if ferr := ownerRetry.run("federation hub", newCfg, fedMgr.apply); ferr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: federation hub not reapplied", "err", ferr.Error())
		}
	})

	// History importers (historyimport): pull completed-job history from every schedd of a pool
	// (remote condor_history) into an archive table, one supervised subprocess per configured job,
	// running as a service account with pool credentials. Reapplied on reconfigure. Off unless
	// HTCONDORDB_HISTORY_IMPORT names jobs.
	impMgr := newImporterManager(ctx, d.Slog(), advertisedAddr(d, ln), svc.Owners())
	if ierr := impMgr.apply(cfg); ierr != nil {
		return ierr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if ierr := ownerRetry.run("importer manager", newCfg, impMgr.apply); ierr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: importer manager not reapplied", "err", ierr.Error())
		}
	})
	// Identity-owned tables (HTCONDORDB_TABLE_<NAME>_OWNER): written only by clients authenticated
	// as one of the named identities, such as an audit collector. Reapplied on reconfigure.
	identityOwners := func(c *config.Config) error { return applyIdentityOwners(svc.Owners(), c) }
	if oerr := identityOwners(cfg); oerr != nil {
		return oerr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if oerr := ownerRetry.run("table owners", newCfg, identityOwners); oerr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: table owners not reapplied", "err", oerr.Error())
		}
	})
	// Sandboxed user functions: load the WebAssembly modules and the ClassAd Script functions an
	// administrator configured and register them, so an ordinary query can call one. Reapplied on
	// reconfigure, but only to ADD -- a registration cannot be withdrawn. Off unless
	// HTCONDORDB_WASM_FUNCTIONS, HTCONDORDB_WASM_AGGREGATES, HTCONDORDB_SCRIPT_FUNCTIONS or
	// HTCONDORDB_SCRIPT_AGGREGATES names one.
	udfMgr := userfunc.New(ctx, d.Slog())
	// The wasm runtime, if one was built, stays open for the life of the daemon: a registered
	// function is a call into a loaded module, and the registration outlives any attempt to take
	// it back.
	defer udfMgr.Close()
	if werr := udfMgr.Apply(cfg); werr != nil {
		return werr
	}
	d.OnReconfig(func(newCfg *config.Config) {
		if werr := udfMgr.Apply(newCfg); werr != nil {
			log.Error(logging.DestinationGeneral, "reconfigure: user functions not reapplied", "err", werr.Error())
		}
	})
	// User functions stored in the database: register what the user_functions table holds, so a
	// function an administrator added survives a restart without a config edit on every host.
	//
	// AFTER the configured ones, which is the order that decides a collision: a name an operator
	// configured on this host is claimed first, and a stored record asking for the same name is
	// marked bad rather than contending for it.
	//
	// Nothing here fails start-up. A stored module that will not load marks its function bad --
	// registered, under its arity, answering ERROR, and saying so in the log, in its own record
	// and in the listing -- because a daemon that refuses to start cannot be used to fix the
	// record that stops it starting, and because a module can stop loading (a runtime upgrade)
	// without anyone having touched it.
	udfMgr.LoadStored(svc.Catalog())
	// The table belongs to this daemon, so no remote session writes it at any level. A record
	// written by a client would become a registered function at the next restart, which is the
	// administrative act below reached by a route that is not gated as one.
	if oerr := claimUserFuncTable(svc.Owners()); oerr != nil {
		return oerr
	}
	// The administrative path (DBUserFuncControl): register, replace, remove and list, at DAEMON
	// or ADMINISTRATOR.
	registerUserFuncControl(srv, &userFuncController{mgr: udfMgr})

	// Scheduled roll-ups (CREATE SCHEDULE): the definitions and their status are rows of the
	// schedules table, which this daemon owns so that the only way to add one is the
	// ADMINISTRATOR command below. Runs happen only where writes are accepted under the HA mode,
	// and stop (cancelled, then joined) before svc.Close.
	sched := newScheduler(svc, scheduleTrust, ha.runsSchedules, d.Slog())
	adoptSchedules(sched, svc.Owners())
	ha.restrictSchedules(sched)
	defer sched.Close()
	registerScheduleControl(srv, &scheduleController{sched: sched})

	// ACL statements and questions (DBTableACL). The registry follows table_acls from here on.
	go aclStore.run(ctx)
	go aclEnf.remind(ctx)
	aclCtl := &aclController{svc: svc, store: aclStore, audit: d.Audit(), log: d.Slog(), members: aclMembersReg,
		now: time.Now}
	aclCtl.narrowGate = ha.aclNarrowGate(aclMembersReg)
	aclCtl.rlsGate = ha.aclRLSGate(aclMembersReg)
	registerACLControl(srv, aclCtl)
	svc.SetRoleHook(roleAuditor(d.Audit(), d.Slog().Info))

	// Last: the managers refused above because another one still held a table it has now let go.
	d.OnReconfig(func(newCfg *config.Config) {
		for name, err := range ownerRetry.flush(newCfg) {
			log.Error(logging.DestinationGeneral, "reconfigure: "+name+" not reapplied", "err", err.Error())
		}
	})

	// Serve the transport-neutral HTTP/SSE change feed for external, non-CEDAR sinks (opt-in via
	// HTCONDORDB_CHANGEFEED_ADDRESS, token-gated). No-op when unset.
	if err := startChangeFeed(ctx, d, cfg, svc); err != nil {
		return err
	}

	// Administrative sync control (DBSyncControl): let an operator resync a schedd-sync tailer
	// (jobs/history) or a managed exporter without a restart -- e.g. `.resync jobs` to heal a
	// mirror from the current log, or `.resync <exporter>` to re-export from the start. Registered
	// in every mode (unlike the HA-only DBControl).
	// It is also the operator's path to the data-removing admin actions on a table an in-process
	// writer owns (truncate/rotate/retention), which the dbrpc session refuses on every connection.
	registerSyncControl(srv, &syncController{
		sched: syncMgr, exp: expMgr, ced: cedarMgr, imp: impMgr, fed: fedMgr,
		owners: svc.Owners(), cat: svc.Catalog(),
	})

	// On-demand backup and snapshot verification (DBBackupControl): `.backup` writes a snapshot
	// now rather than at the next tick of the periodic timer, and `.verify` checks snapshots
	// against their manifests. Registered in every mode, and usable with no snapshot directory
	// configured as long as the caller names an absolute path.
	registerBackupControl(srv, svc, snapDir)

	// Advertise a discovery/monitoring ClassAd to the collector: agents (and the htcondor-api
	// MCP) discover this database and its command address here, and the ad doubles as a metrics
	// sink carrying per-table storage gauges and per-source sync health -- scrapable via the
	// collector even when the daemon's own /metrics endpoint is off.
	// The collector ad and /metrics report every sync source: the schedd-sync tailers (in)
	// and the mirror-out (out).
	syncSources := func() []dbad.StatusSource {
		return append(syncMgr.Sources(), mirrorMgr.Sources()...)
	}
	dbAugment := dbad.Augment(svc.Catalog(), syncSources, expMgr.Statuses, impMgr.Statuses, advertisedAddr(d, ln),
		dbad.WithMirrored(syncMgr.Mirrored), dbad.WithFederation(fedMgr.Summary))

	// Point-to-point sync health (DBSyncStatus): answer the same ad over the command port. A
	// client that found this daemon through its address file has no collector to read the
	// advertisement from, and a reader that must not trust a mirror which has fallen behind needs
	// that health before it queries. Same ad, so one parser serves both paths.
	// The collector ad and DBSyncStatus say this daemon takes ACL statements, and whether it
	// enforces them.
	dbAugment = aclAugment(svc.ACLs(), dbAugment)
	registerSyncStatus(srv, d.PublishAd, dbAugment)

	// Start any background HA machinery (a follower's replicator, or the raft
	// coordinator and its command handlers in consistent mode).
	defer ha.close()
	if err := ha.start(ctx, d, cfg, svc, srv, advertisedAddr(d, ln), nodeIdentity(d, ln)); err != nil {
		return err
	}
	// Advertise what this server serves, now that the HA mode has configured it: a consistent node
	// whose propose hook replicates only old-ClassAd text refuses the wire-form NewClassAd writes
	// its build has, and must not advertise them. Read at each handshake, and none happens before
	// Serve.
	sec.SessionAttrs = svc.RPC().SessionAttrs()
	// Ticking starts once the HA role is settled.
	sched.Start(scheduleTick)

	// Prometheus /metrics endpoint (opt-in via HTCONDORDB_METRICS_ADDRESS, e.g.
	// ":9095"): a plain HTTP listener exposing per-table storage and operational
	// timing counters, so the database's health is scrapable directly (not only via a
	// collector in front of it). It carries no secrets -- storage sizes and timings --
	// but bind it to a trusted interface.
	// Arrow Flight SQL (opt-in via HTCONDORDB_FLIGHT_ADDRESS): a gRPC listener serving
	// this store to ADBC clients. It binds its own port -- gRPC cannot speak the
	// shared-port handshake -- and it refuses to start without authentication configured,
	// because unlike /metrics it serves ad CONTENTS and "bind it to a trusted interface"
	// is not an adequate control for those. Reads go through per-identity dbrpc sessions,
	// so a Flight caller gets exactly what the same identity gets over CEDAR.
	if stopFlight, ferr := startFlightSQL(ctx, cfg, log, svc.RPC(), authorize, flightOptionsFor(svc)); ferr != nil {
		log.Error(logging.DestinationGeneral, "Arrow Flight SQL did not start", "err", ferr.Error())
		return ferr
	} else if stopFlight != nil {
		defer stopFlight()
	}

	backupMetrics := metrics.NewBackupCollector(func() metrics.BackupStats {
		b := svc.BackupStats()
		return metrics.BackupStats{
			Total: b.Total, Failures: b.Failures,
			LastSuccess: b.LastSuccess, LastFailure: b.LastFailure,
			LastBytes: b.LastBytes, LastDuration: b.LastDuration,
		}
	})
	obs.SetMetrics(metrics.Handler(ctx, svc.Catalog(), syncSources, expMgr.Statuses, impMgr.Statuses, fedMgr.Metrics(), backupMetrics,
		metrics.NewScheduleCollector(scheduleMetrics(sched))))

	// Everything a client finds this daemon through is published HERE, with every manager
	// started and the accept loop next: the address file, and the ClassAd the collector hands
	// to anyone asking where the database is. Both name the command address, and a command
	// address that nothing is accepting on is worse than no address at all -- the listener is
	// bound long before this, so the kernel completes a client's TCP handshake from the
	// backlog and its connect succeeds, leaving the first request waiting on a server that has
	// not started. The client cannot tell that from a slow query. Publishing last costs
	// nothing: the listener is already reachable, so what goes out is immediately good.
	//
	// What runs between the bind and here is the part that can take real time -- exporter
	// subprocesses, schedd-sync tailers, history importers, raft -- which is why the startup
	// timer covers it and reports below rather than ending at the bind.
	boot.mark("managers")
	if path := writeAddressFile(d, cfg, ln); path != "" {
		defer func() { _ = os.Remove(path) }()
	}
	// Logged where it happens, so the log says when this daemon became findable. An operator
	// reading a client's "connection refused" wants to know whether the daemon was up yet,
	// and the startup lines around it answer only when it started, not when it was reachable.
	log.Info(logging.DestinationGeneral, "command address published; daemon is reachable",
		"address", advertisedAddr(d, ln))
	startCollectorAdvertise(ctx, d, cfg, syncSources, dbAugment)
	boot.done()

	selfVer, classadVer := buildIdentity()
	log.Info(logging.DestinationGeneral, "htcondordb starting",
		"version", selfVer, "classad", classadVer, "columnar_simd", simdEngineStatus(),
		"listen", ln.Addr().String(), "address", advertisedAddr(d, ln),
		"db_dir", databaseDir(d, cfg), "under_master", d.UnderMaster(),
		"ha_mode", ha.mode, "role", ha.role, "read_only", ha.forceReadOnly)

	return d.Serve(ctx, ln, srv.Serve)
}

// openTimingFields is the key/value list of the "table open phase timing" line.
//
// Beside the phase durations it carries the zone-map recompute COUNTS, because the duration alone
// cannot say whether a slow restart will recur. A segment whose sidecar lacks a zone map is decoded
// at open to rebuild one, and the result is written back so the next open adopts it: when every
// recomputed segment was upgraded the cost was one-time, and when some were not (the write-back
// failed, or was never attempted) the same decode happens on every start. zoneRecomputeOutlook
// names which, so the line answers the question an operator reading it actually has.
func openTimingFields(dg collections.OpenIndexDiag) []any {
	t := dg.Timing
	ms := func(d time.Duration) string { return d.Round(time.Millisecond).String() }
	return []any{
		"dir", dg.Dir, "sealed", dg.SealedSegments,
		"mapSegments", ms(t.MapSegments), "dirRestore", ms(t.DirRestore), "dirRebuilt", t.DirRebuilt,
		"publishDict", ms(t.PublishDict), "publishColumns", ms(t.PublishColumns),
		"loadSidecars", ms(t.LoadSidecars), "zoneRecompute", ms(t.ZoneRecompute),
		"zoneRecomputed", t.ZoneRecomputed, "zoneUpgraded", t.ZoneUpgraded,
		"zoneUpgradeFailed", t.ZoneUpgradeFailed, "zoneRecomputeOutlook", zoneRecomputeOutlook(t),
		"reindex", ms(t.Reindex), "rebuildOrdered", ms(t.RebuildOrdered),
		"adoptSchema", ms(t.AdoptSchema), "loadDicts", ms(t.LoadDicts), "loadDemand", ms(t.LoadDemand),
	}
}

// zoneRecomputeOutlook classifies an open's zone-map recompute: "none" when no segment needed one,
// "one-time" when every recomputed segment had its zone map written back (the next open adopts
// them), and "recurring" when any was not -- those segments are decoded again on every start.
func zoneRecomputeOutlook(t collections.OpenTiming) string {
	switch {
	case t.ZoneRecomputed == 0:
		return "none"
	case t.ZoneUpgradeFailed == 0 && t.ZoneUpgraded >= t.ZoneRecomputed:
		return "one-time"
	default:
		return "recurring"
	}
}

// openTimingTotal sums an open's sequential phases into a rough wall-clock, for the "is this open
// slow enough to log its breakdown" threshold. ZoneRecompute is excluded because it is a sub-timer
// of LoadSidecars (counting it would double-count).
func openTimingTotal(t collections.OpenTiming) time.Duration {
	return t.MapSegments + t.DirRestore + t.PublishDict + t.PublishColumns + t.LoadSidecars +
		t.Reindex + t.RebuildOrdered + t.AdoptSchema + t.LoadDicts + t.LoadDemand
}

// databaseDir resolves the on-disk database directory: HTCONDORDB_DIR if set,
// else $(SPOOL)/htcondordb. Empty (in-memory) only when neither is configured.
// localUIDDomain returns the domain used to fully-qualify a bare authenticated
// identity, mirroring the C++ Condor_Auth_Base local domain (param("UID_DOMAIN")).
// Empty when UID_DOMAIN is unset, in which case the identity is left bare.
func localUIDDomain(cfg *config.Config) string {
	if v, ok := cfg.Get("UID_DOMAIN"); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

// resolveDBDir resolves the on-disk database directory. The rule lives in package
// dbdir because htcondordb-cli's fsck needs the same answer and the two must not drift.
func resolveDBDir(cfg *config.Config) string { return dbdir.Resolve(cfg) }

func databaseDir(d *daemon.Daemon, cfg *config.Config) string {
	dir := resolveDBDir(cfg)
	if dir == "" {
		d.Logger().Warn(logging.DestinationGeneral, "no HTCONDORDB_DIR or SPOOL configured; database is in-memory only")
	}
	return dir
}

// encryptionConfig resolves encryption at rest from configuration. It is opt-in via
// HTCONDORDB_ENCRYPT_AT_REST; when enabled it loads the pool signing keys (the same
// SEC_PASSWORD_DIRECTORY keys used for token signing) as the KEKs that wrap each
// table's master key, and reads any extra attributes to encrypt beyond the always-on
// private attributes. Disabled ⇒ (nil, nil, nil). Enabled with no signing keys is an
// error: encryption was asked for but cannot be keyed.
func encryptionConfig(cfg *config.Config) (poolKeys []db.KEK, attrs []string, err error) {
	if !configBool(cfg, "HTCONDORDB_ENCRYPT_AT_REST") {
		return nil, nil, nil
	}
	keyMap, err := htcondor.LoadSigningKeys(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("encryption at rest: loading pool signing keys: %w", err)
	}
	if len(keyMap) == 0 {
		return nil, nil, fmt.Errorf("encryption at rest: HTCONDORDB_ENCRYPT_AT_REST is set but no signing keys found (configure SEC_PASSWORD_DIRECTORY)")
	}
	for id, material := range keyMap {
		poolKeys = append(poolKeys, db.KEK{ID: id, Material: material})
	}
	return poolKeys, splitAttrs(getStr(cfg, "HTCONDORDB_ENCRYPT_ATTRS")), nil
}

// startCollectorAdvertise launches the periodic HTCondorDB ad advertisement to the collector
// (COLLECTOR_HOST). It is a no-op when no collector is configured or when advertisement is
// explicitly disabled (HTCONDORDB_ADVERTISE=false). The ad carries the daemon's command
// address for discovery plus per-table storage gauges and per-source sync health for
// monitoring.
func startCollectorAdvertise(ctx context.Context, d *daemon.Daemon, cfg *config.Config, sourcesFunc func() []dbad.StatusSource, augment func(*classad.ClassAd)) {
	if v := getStr(cfg, "HTCONDORDB_ADVERTISE"); strings.TrimSpace(v) != "" && !configBool(cfg, "HTCONDORDB_ADVERTISE") {
		return // explicitly disabled
	}
	// The generic daemon.Advertise owns the whole cycle -- the base ad (PublishAd: identity,
	// version, MonitorSelf*, <SUBSYS>_ATTRS), MyType, the sequence number, DAEMON_SHUTDOWN, the
	// COLLECTOR_HOST list, the HTCONDORDB_UPDATE_INTERVAL cadence, and INVALIDATE-on-shutdown.
	// dbad supplies only the HTCondorDB-specific attributes (table gauges, sync + exporter health,
	// capabilities, reachable address). It is a no-op when COLLECTOR_HOST is empty.
	// Push an early advertise when a sync source catches up or falls behind, so its JobQueue*
	// CaughtUp/Lag attributes reach the collector within seconds instead of at the next
	// HTCONDORDB_UPDATE_INTERVAL. Debounced (see runCaughtUpTrigger) so it cannot flap.
	trigger := make(chan struct{}, 1)
	go runCaughtUpTrigger(ctx, sourcesFunc, trigger)
	go d.Advertise(ctx, daemon.AdvertiseConfig{
		MyType:  dbad.AdType,
		Augment: augment,
		Trigger: trigger,
		Logger:  d.Slog(),
	})
}

// scheddSyncGuardEUID enforces that schedd-sync never runs as root: reading the schedd's
// job_queue.log/history privileged is a symlink-following risk. Separated from os.Geteuid
// so it is unit-testable at any privilege level.
func scheddSyncGuardEUID(euid int) error {
	if euid == 0 {
		return fmt.Errorf("schedd-sync refuses to run as root: it would read the schedd's job_queue.log/history privileged; " +
			"ensure the daemon drops to the condor user (do not set DROP_PRIVILEGES=false with HTCONDORDB_SYNC_SCHEDD)")
	}
	return nil
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

// splitAttrs splits a comma/whitespace-separated attribute list from configuration.
func splitAttrs(s string) []string {
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n'
	})
	if len(fields) == 0 {
		return nil
	}
	return fields
}

// advertisedAddr is the daemon's externally reachable command address: the shared-port
// sinful under condor_master, else the plain listen address, carrying the certificate
// alias and everything else the shared-port server published.
//
// All of that now comes from daemon.AdvertisedAddress. htcondordb used to assemble it
// here instead, because the library's address was rebuilt from a bare host and port and
// so named no alias for an SSL client to verify against (issue #292). Fixing it locally
// left the library broken for every other daemon, which is how the same bug came back as
// golang-htcondor#896; the library owns it now.
func advertisedAddr(d *daemon.Daemon, ln net.Listener) string {
	if addr := d.AdvertisedAddress(); addr != "" {
		return addr
	}
	return ln.Addr().String()
}

// nodeIdentity names this node to raft. It is deliberately NOT advertisedAddr: a node's
// raft identity is written into the cluster configuration when it self-joins, so it must
// not move when something about how the node is *reached* changes. The advertised address
// moves for all sorts of such reasons -- a certificate alias, the IPv6 address, a CCB
// contact -- and each time it did, a self-joined node would come back under a new name
// and leave its old one behind as an unreachable voter.
//
// So it is the host, the port and the shared-port socket and nothing else: the identity
// bearing part of the address, which is also exactly the string htcondordb advertised
// before any of those parameters were carried over, so existing nodes keep the names they
// already registered under.
func nodeIdentity(d *daemon.Daemon, ln net.Listener) string {
	return nodeIdentityFrom(advertisedAddr(d, ln), d.SharedPortName(), ln.Addr().String())
}

// nodeIdentityFrom is nodeIdentity's rule, separated from the daemon so it can be pinned
// by a test: every parameter but the shared-port socket is dropped.
func nodeIdentityFrom(advertised, sock, lnAddr string) string {
	if sock != "" {
		if info, err := addresses.ParseSinful(advertised); err == nil && info.Host != "" && info.Port != "" {
			return fmt.Sprintf("%s:%s?sock=%s", info.Host, info.Port, sock)
		}
	}
	return lnAddr
}

// writeAddressFile publishes the command address to HTCONDORDB_ADDRESS_FILE
// (default $(LOG)/.htcondordb_address). Returns the path written, or "".
//
// The path comes from the same resolver clients read, so redirecting the address file --
// including from the environment -- moves both halves together rather than leaving a client
// reading a path nothing writes.
func writeAddressFile(d *daemon.Daemon, cfg *config.Config, ln net.Listener) string {
	path := locate.AddressFilePath(cfg)
	if path == "" {
		return ""
	}
	if err := os.WriteFile(path, []byte("<"+advertisedAddr(d, ln)+">\n"), 0o644); err != nil {
		d.Logger().Warn(logging.DestinationGeneral, "could not write address file", "path", path, "err", err.Error())
		return ""
	}
	return path
}

// archiveIndexBackfillBudget reads HTCONDORDB_ARCHIVE_INDEX_BACKFILL_BYTES, the per-pass budget
// the maintenance pass spends carrying the index set to archive segments that predate an
// index, translated to server.Config.ArchiveIndexBackfillBytes: unset takes the library
// default (0), a size ("512 MiB", "1g", plain bytes) sets the budget, and 0 turns the backfill
// off (negative, as classad spells it). An unparseable value logs and takes the default rather
// than turning the backfill off: a typo should not silently leave history unindexed.
func archiveIndexBackfillBudget(cfg *config.Config, log *logging.Logger) int64 {
	const key = "HTCONDORDB_ARCHIVE_INDEX_BACKFILL_BYTES"
	s := strings.TrimSpace(getStr(cfg, key))
	if s == "" {
		return 0
	}
	n, err := humanize.ParseBytes(s)
	if err != nil {
		log.Warn(logging.DestinationGeneral, "unparseable archive index backfill budget; using the default",
			"key", key, "value", s, "err", err.Error())
		return 0
	}
	if n == 0 {
		log.Info(logging.DestinationGeneral, "archive index backfill disabled ("+key+" = 0)")
		return -1
	}
	return int64(n)
}
