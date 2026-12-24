// Package scheddsync mirrors an HTCondor schedd's on-disk state into an htcondordb
// database: it replays the job_queue.log (the ClassAdLog of live jobs) into a mutable
// table and tails the history file(s) of completed jobs into an archive table. Both are
// followed live and survive the schedd rotating them.
//
// The job_queue.log parser, offset tracking, and rotation detection are reused from
// golang-htcondor's classadlog package; scheddsync applies the parsed entries DIRECTLY to
// the target DB (the single materialized copy -- it does not hold a second in-memory copy
// of the queue), buffering each on-disk transaction into one atomic DB transaction.
package scheddsync

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/golang-htcondor/classadlog"
)

// KeyAttr is the ad attribute the schedd-sync stamps with each row's storage key, so the
// REPL can address the row for UPDATE/DELETE (its default key attribute is "Key").
const KeyAttr = "Key"

// DefaultPollInterval is how often job_queue.log is polled when unset -- and, with the idle
// backoff, how fast it returns to polling once the log moves.
const DefaultPollInterval = 200 * time.Millisecond

// DefaultIdleMaxInterval is how far apart polls may drift while the log is quiet. It bounds
// how stale a published status can get on an idle source, so it stays well inside any
// consumer's freshness gate.
const DefaultIdleMaxInterval = 2 * time.Second

const (
	// slowCommitThreshold is how slow a single incremental commit must be to warrant a WARN, so a
	// stall (fsync spike, a Truncate/Restore holding the DB lock, write-lock contention) is visible
	// in the log at the moment it happens rather than only as a metric an operator has to be
	// watching. Steady commits are sub-millisecond; 1s is unambiguously abnormal.
	slowCommitThreshold = time.Second
	// behindLagThreshold is the unconsumed-tail size above which the tailer is considered "behind"
	// for episode logging -- matched to dbad's caught-up lag tolerance so the log and the
	// sync_behind_seconds_total metric agree on what "behind" means. Below it is expected churn.
	behindLagThreshold = 1 << 20 // 1 MiB
	// behindLogThreshold is how long a source must stay behind before the one-shot "falling behind"
	// WARN fires -- so a brief backlog (a burst the tailer drains in a second) stays quiet and only
	// a sustained lag is surfaced.
	behindLogThreshold = 10 * time.Second
)

// DefaultPassMaxBytes and DefaultPassMaxDuration bound one read pass of job_queue.log. A pass
// that reaches either stops at the next transaction boundary, checkpoints and publishes, and the
// next poll starts at once; rotation checks and a requested resync run between passes.
const (
	DefaultPassMaxBytes    = 64 << 20
	DefaultPassMaxDuration = 10 * time.Second
)

// DefaultDrainMaxPercent is how large, as a percentage of the new log's size, the unread
// remainder of a compacted log may be for the tailer to read it before reconciling.
const DefaultDrainMaxPercent = 25

// JobSync tails a schedd job_queue.log and applies its committed changes to a mutable DB
// table. It reuses classadlog's parser/prober for parsing + rotation detection, but keeps
// no in-memory copy of the queue -- the DB table is the materialized state.
type JobSync struct {
	// target is the jobs table (real proc ads). users, jobsets, clusters, and header are the
	// sibling tables the other job_queue.log namespaces flatten into: user/owner records, jobset
	// ads, cluster ads, and the single schedd header ad ("0.0", holding queue counters like
	// NextClusterNum). A key's "cluster.proc" namespace (see tableFor) routes it to exactly one of
	// these -- or to none (cluster-private ads and OCU ads are still dropped). Cluster ads get
	// their own durable table so a proc materializing into a pre-existing cluster after a
	// resume-from-offset restart can still chain its cluster's attributes; the header gets one so a
	// job_queue.log reconstruction can restore the schedd's queue counters (id-reuse safety).
	target         *db.DB
	users          *db.DB
	jobsets        *db.DB
	clusters       *db.DB
	header         *db.DB
	clusterprivate *db.DB // cluster-private ads ("C.-2"): per-cluster private attributes
	// logmeta holds a single record: the log's LogHistoricalSequenceNumber (op 107, the
	// sequence number + creation timestamp that head every job_queue.log). It is NOT routed
	// from an ad key -- 107 carries no key -- so it is captured out of band from the log's
	// first line (captureLogMeta) and is never touched by the reconcile sweep.
	logmeta  *db.DB
	parser   *classadlog.Parser
	prober   *classadlog.Prober
	interval time.Duration
	// idleMax caps the backoff Run applies while the log is not moving. The base interval
	// still governs how fast the mirror reacts once it is.
	idleMax time.Duration
	// noNotify disables the filesystem watch, leaving the tailer purely timer-driven.
	noNotify bool
	// saveInterval throttles position checkpoints on the steady append path (0 = save every
	// batch); lastSaveAt is when the position was last durably saved.
	saveInterval time.Duration
	lastSaveAt   time.Time
	log          *slog.Logger
	// filename is the live log path, the Source every status names (a drain reads a saved copy
	// through a swapped parser).
	filename string

	// passMaxBytes and passMaxDur bound one read pass on the append path (0 = no bound). passCut
	// is set when the last pass stopped at a bound with more of the log unread.
	passMaxBytes int64
	passMaxDur   time.Duration
	passCut      bool
	// drainMaxPercent: the unread remainder of a compacted log is read before the reconcile only
	// when it is at most this percentage of the new log's size (or within behindLagThreshold).
	// Negative: only within behindLagThreshold.
	drainMaxPercent int

	// txs holds one open DB transaction per target table for the on-disk transaction being
	// replayed -- writes across the four tables are separate *db.Txn, opened lazily and committed
	// together. It persists ACROSS polls when a schedd transaction spans a poll boundary
	// (BeginTransaction seen, EndTransaction not yet). explicit marks that an explicit schedd
	// transaction is open; when it is false the open txns batch ops written outside a transaction
	// (committed at the end of a read pass), and an explicit transaction stays open until its
	// EndTransaction.
	txs      map[*db.DB]*db.Txn
	explicit bool

	// children maps a cluster ad key ("0C.-1") to the set of its proc ad keys ("C.P"). Some
	// HTCondor versions keep cluster-wide attributes (ClusterId, Owner, ...) only on the
	// cluster ad and chain the proc ads to it (condor_q's merged view); a flat mirror would
	// drop them. This index lets a new proc inherit its cluster's current attributes and a
	// cluster-ad edit fan out to the chained proc rows -- in either on-disk order. Reset on a
	// reconcile reload (the reconciler re-chains via a separate pass).
	children map[string]map[string]struct{}

	// store durably records the resume position (offset + which file we were reading) after
	// each committed batch, so a restart resumes instead of replaying the whole log -- and
	// detects a compaction/rotation that happened while we were down. nil disables it.
	store    PositionStore
	restored bool // whether restore() has run this process

	// curID identifies the file we last read from; a differing inode on the next poll means
	// the schedd rotated/compacted the log (it writes job_queue.log.tmp then renames over it,
	// so the new file's size may equal or exceed our offset -- which the size-based prober
	// misses). haveID gates the check until the first successful read.
	curID  fileIdentity
	haveID bool

	// curSeq is the op-107 LogHistoricalSequenceNumber of the file we last read; the schedd bumps
	// it by one on every compaction/rotation. It is the AUTHORITATIVE rotation signal (HTCondor's
	// own C++ tailer keys off it, not the inode): captured at the START of a poll -- i.e. from the
	// file we are about to read -- and compared on the next poll, it catches a compaction the inode
	// check misses because that check re-stats the PATH after the read (a read->stat TOCTOU), and a
	// compaction that produces a same-or-larger file the size prober misreads. haveSeq gates it
	// until the first seq is known; a log with no 107 header (older formats, tests) leaves it clear
	// and falls back to the inode check.
	curSeq  int64
	haveSeq bool
	// gen holds the file last read open, with a few of the bytes read from it. See heldGen.
	gen heldGen
	// accounted is the replaced log generation whose unread commits drainReplaced has already
	// sampled or counted. quiet holds sampling off until the next BeginTransaction, while a
	// saved copy's compacted state is applied.
	accounted accountedGen
	quiet     bool
	// curTS is the queue creation timestamp from the op-107 header of the file curSeq names; it
	// is the same in every generation of one queue. 0 when unknown.
	curTS int64
	// reconciling is set from a reconcile's start until its sweep has committed. While it is,
	// checkpoint saves nothing (a restart re-runs the reconcile rather than resuming from a
	// partial one), and the next poll starts the reconcile again. reconcileTail is whether that
	// reconcile applies the new log's compacted state only, leaving its transactions to the
	// sampled path (see reconcileCompacted).
	reconciling   bool
	reconcileTail bool
	// reconcileFails counts consecutive reconciles that did not finish, and reconcileRetryAt is
	// when the next may start (see reconcileRetryDelay). mReconcileFailures is the running total.
	reconcileFails     int
	reconcileRetryAt   time.Time
	mReconcileFailures atomic.Int64
	// seqBuf is the scan buffer readLogSequence uses to read the 107 header. It is reused
	// across polls: the header is re-read on EVERY poll (idle included), and allocating a
	// fresh 64 KiB buffer each time was the single largest source of garbage in an
	// otherwise-idle daemon.
	seqBuf []byte

	// mAbsentKey and mReconciles are observe-only diagnostic counters for the partial-ad ("orphan")
	// investigation (see SyncStatus). mAbsentKey counts Set/DeleteAttribute ops applied to a key not
	// present in the tailer's view -- the operation that fabricates an identity-less orphan (a fresh
	// ad holding only the update's attributes). They only COUNT; behavior is unchanged, so a
	// deployed build measures the real rate without risk. mReconciles counts full reconcile runs.
	mAbsentKey atomic.Int64
	// mReconcileLookupMiss counts keys a reconcile found the table holding but could not read.
	// Nonzero means the store is failing to resolve keys it holds; each one is rewritten whole
	// from the log (mRepaired) rather than merged onto a row that cannot be read.
	mReconcileLookupMiss atomic.Int64
	// mRepaired counts keys the store held but could not read that were written whole from the
	// log, by a reconcile or by the incremental path's repair (see repairUnreadable).
	mRepaired atomic.Int64
	// repairs holds the keys the incremental path is waiting to rewrite whole.
	repairs repairQueue
	// mUnapplied counts writes the store refused to compose (db.UnappliedError). Each one is an
	// update that did not land; the row keeps its previous value rather than being replaced by a
	// fragment. Nonzero means the store cannot read records it holds -- a storage fault, not a
	// sync one -- and the keys are logged so it can be chased.
	mUnapplied  atomic.Int64
	mReconciles atomic.Int64
	// mTooDeep counts attribute values dropped because they nest deeper than the store can hold
	// (db.ErrTooDeep). The refusal is permanent, so the value is skipped and the rest of the job
	// is mirrored; the attribute keeps whatever value the row held before.
	mTooDeep atomic.Int64
	// mConflicts counts commit ConflictErrors on the incremental path (see handleCommitConflict),
	// and mConflictReconciles the full reconciles they escalated to. Published as
	// SyncStatus.CommitConflicts and ConflictReconciles.
	mConflicts          atomic.Int64
	mConflictReconciles atomic.Int64

	// mCommitNanos, mPollNanos, mReconcileNanos are cumulative wall-clock time (nanoseconds) the
	// tailer spent committing (incremental commitAll), in Poll overall, and in full reconcile
	// reloads -- surfaced as *_seconds_total counters so an operator can see WHERE a behind tailer
	// spends its time (commit-bound vs read-bound vs reconciling). Read/apply time is derivable as
	// poll - commit - reconcile.
	mCommitNanos    atomic.Int64
	mPollNanos      atomic.Int64
	mReconcileNanos atomic.Int64

	// behindSince/behindPeak/behindLogged track a "falling behind" episode for edge-triggered
	// logging: set when the live lag first exceeds behindLagThreshold, cleared when it recovers.
	// Touched only from the sync goroutine (publishStatus), so no lock. behindLogged makes the
	// "behind" WARN fire at most once per episode (after behindLogThreshold), with a paired
	// "caught up" INFO on recovery carrying the episode duration and peak lag.
	behindSince  time.Time
	behindPeak   int64
	behindLogged bool

	// persistedOffset is the durable resume position -- the offset a restart would resume from,
	// tracked in memory so a commit conflict can rewind to it. It is only ever a transaction
	// boundary (checkpoint saves only when no explicit transaction is open), so re-reading from it
	// re-applies any in-flight explicit transaction in full -- unlike the current pass start, which
	// for a transaction that spans a poll boundary sits AFTER its BeginTransaction and would drop
	// its earlier ops. 0 until the first checkpoint (replay-from-start).
	persistedOffset int64

	// conflictOffset, conflictRuns and conflictSince describe the current commit-conflict streak:
	// the offset its retries rewind to, how many conflicts it has had there, and when the first
	// one happened. conflictRetryAt is when the next retry may read; until then Poll reads nothing
	// and the read position stays at conflictOffset. See handleCommitConflict.
	conflictOffset  int64
	conflictRuns    int
	conflictSince   time.Time
	conflictRetryAt time.Time

	// status holds the latest published SyncStatus snapshot, read lock-free by Status().
	status atomic.Pointer[SyncStatus]

	// resyncReq, when set (via Resync), makes the next Poll rebuild the mirror from the current
	// log with reconcileReload. It heals a table corrupted by an older sync without truncating
	// (reconcile writes only real deltas), so live consumers see the corrected rows, not a blink.
	resyncReq atomic.Bool

	// metrics samples running jobs' resource counters out of the same parsed stream, appending
	// one record per committed transaction that moved a usage attribute. nil when unconfigured;
	// every call site tolerates a nil receiver, so the feature costs nothing when off.
	metrics *jobMetrics
}

// Resync requests that the next Poll rebuild the mirror from the current job_queue.log
// (reconcileReload). Non-destructive: it re-reads the source and writes only real deltas, so it
// heals rows a prior sync corrupted without wiping the table. Safe to call from another goroutine.
func (s *JobSync) Resync() { s.resyncReq.Store(true) }

// reconcileBatch bounds how many buffered writes a reconciling reload commits at once, so a
// large compaction never holds the whole delta in one transaction.
const reconcileBatch = 4096

// JobSyncConfig configures a JobSync.
type JobSyncConfig struct {
	Filename     string        // path to job_queue.log (required)
	PollInterval time.Duration // default 200ms
	// IdleMaxInterval caps the backoff applied while the log is not moving (default 2s).
	// Set equal to PollInterval to poll at a fixed rate.
	IdleMaxInterval time.Duration
	// DisableNotify turns off the filesystem watch that lets an idle tailer react before
	// its next scheduled poll. Polling is unaffected -- the watch never changes what gets
	// noticed, only how soon -- so this is a safety valve, not a tuning knob.
	DisableNotify bool
	Logger        *slog.Logger // default slog.Default()
	// Users, Jobsets, Clusters, Header, and ClusterPrivate are the sibling tables the non-proc
	// job_queue.log namespaces flatten into (the jobs table is the NewJobSync target). When any is
	// nil a private in-memory table stands in, so routing and cluster-ad chaining still work for
	// callers that only inspect the jobs table (e.g. tests). Header holds the single schedd header
	// ad ("0.0"); ClusterPrivate holds the per-cluster private ads ("C.-2"). LogMeta holds a single
	// record for the log's sequence header (op 107); it is captured from the log's first line.
	Users          *db.DB
	Jobsets        *db.DB
	Clusters       *db.DB
	Header         *db.DB
	ClusterPrivate *db.DB
	LogMeta        *db.DB
	// Store, if set, durably records the resume position so a restart resumes instead of
	// replaying the whole log, and recovers correctly if the log was compacted while down.
	Store PositionStore
	// SaveInterval throttles how often the resume position is checkpointed on the steady append
	// path: at most one save per interval, so a busy log does not rewrite the position file on
	// every poll. 0 (default) saves after every batch. A crash loses at most one interval of
	// progress, which the syncer re-applies idempotently on restart; rotation/compaction and a
	// clean shutdown always checkpoint regardless.
	SaveInterval time.Duration
	// PassMaxBytes and PassMaxDuration bound one read pass: past either, the pass stops at the
	// next transaction boundary and the next poll continues from there. 0 uses
	// DefaultPassMaxBytes / DefaultPassMaxDuration; negative removes that bound.
	PassMaxBytes    int64
	PassMaxDuration time.Duration
	// DrainMaxPercent: after a compaction, with sampling on, the unread remainder of the replaced
	// log (and any saved generations between it and the new one) is read, and sampled, before the
	// reconcile only when it is at most this percentage of the new log's size or within 1 MiB.
	// Otherwise the reconcile applies those commits without job_metrics samples. 0 uses
	// DefaultDrainMaxPercent; negative drains only within 1 MiB.
	DrainMaxPercent int
	// Metrics, when set, turns on per-job resource sampling into that archive table: one record
	// per committed transaction that moved a usage attribute, with rates derived at ingest. See
	// JobMetricsConfig; a zero Metrics.Archive leaves sampling off.
	Metrics JobMetricsConfig
}

// NewJobSync creates a syncer that mirrors cfg.Filename into target (the jobs table) and routes
// the schedd's other namespaces into cfg.Users/Jobsets/Clusters. The log need not exist yet; it
// is picked up when it appears.
func NewJobSync(target *db.DB, cfg JobSyncConfig) *JobSync {
	interval := cfg.PollInterval
	if interval <= 0 {
		interval = DefaultPollInterval
	}
	idleMax := cfg.IdleMaxInterval
	if idleMax <= 0 {
		idleMax = DefaultIdleMaxInterval
	}
	if idleMax < interval {
		idleMax = interval
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	passMaxBytes, passMaxDur, drainMaxPercent := cfg.PassMaxBytes, cfg.PassMaxDuration, cfg.DrainMaxPercent
	switch {
	case passMaxBytes == 0:
		passMaxBytes = DefaultPassMaxBytes
	case passMaxBytes < 0:
		passMaxBytes = 0
	}
	switch {
	case passMaxDur == 0:
		passMaxDur = DefaultPassMaxDuration
	case passMaxDur < 0:
		passMaxDur = 0
	}
	if drainMaxPercent == 0 {
		drainMaxPercent = DefaultDrainMaxPercent
	}
	users, jobsets, clusters, header := cfg.Users, cfg.Jobsets, cfg.Clusters, cfg.Header
	clusterprivate, logmeta := cfg.ClusterPrivate, cfg.LogMeta
	if users == nil {
		users = mustMemTable()
	}
	if jobsets == nil {
		jobsets = mustMemTable()
	}
	if clusters == nil {
		clusters = mustMemTable()
	}
	if header == nil {
		header = mustMemTable()
	}
	if clusterprivate == nil {
		clusterprivate = mustMemTable()
	}
	if logmeta == nil {
		logmeta = mustMemTable()
	}
	s := &JobSync{
		target:          target,
		users:           users,
		jobsets:         jobsets,
		clusters:        clusters,
		header:          header,
		clusterprivate:  clusterprivate,
		logmeta:         logmeta,
		parser:          classadlog.NewParser(cfg.Filename),
		prober:          classadlog.NewProber(),
		interval:        interval,
		idleMax:         idleMax,
		noNotify:        cfg.DisableNotify,
		saveInterval:    cfg.SaveInterval,
		log:             logger,
		filename:        cfg.Filename,
		passMaxBytes:    passMaxBytes,
		passMaxDur:      passMaxDur,
		drainMaxPercent: drainMaxPercent,
		children:        map[string]map[string]struct{}{},
		seqBuf:          make([]byte, 0, 64*1024),
		txs:             map[*db.DB]*db.Txn{},
		store:           cfg.Store,
	}
	if cfg.Metrics.Logger == nil {
		cfg.Metrics.Logger = logger
	}
	s.metrics = newJobMetrics(cfg.Metrics)
	// Publish an initial status at construction (resume position, CaughtUp reflecting the current
	// file) so the source is present in the VERY FIRST collector ad rather than only after the first
	// poll completes -- dbad skips a source whose status is still zero (Kind ""), so without this the
	// JobQueue* attributes are absent until the next advertise cycle. The manager constructs the
	// syncers synchronously before the advertise loop starts, so this wins the race.
	s.publishStatus(false)
	return s
}

// mustMemTable opens a private in-memory table for a sibling namespace a caller did not supply.
// An in-memory Open does not fail in practice; a failure here means the process cannot function.
func mustMemTable() *db.DB {
	d, err := db.Open("")
	if err != nil {
		panic("scheddsync: opening in-memory table: " + err.Error())
	}
	return d
}

// Run polls and applies until ctx is cancelled, starting with an immediate poll. Transient
// errors (e.g. the log not existing yet) are logged and retried on the next tick.
func (s *JobSync) Run(ctx context.Context) error {
	if err := s.Poll(ctx); err != nil && !errors.Is(err, context.Canceled) {
		s.log.Warn("job_queue.log initial poll failed", "err", err.Error())
	}
	// Back off while the log is quiet. A mirror polls to bound staleness, and staleness only
	// matters when something is changing -- so a schedd with nothing to say is charged the
	// base rate for nothing. Doubling up to idleMaxInterval and snapping back to the base the
	// instant a poll finds work keeps the busy-case latency the base interval buys, which is
	// when a consumer actually notices it.
	//
	// A filesystem watch, where one is available, only ever makes a poll happen EARLIER --
	// it is never what makes a change get noticed. See fileWatcher for the three ways
	// inotify goes quiet; each of them degrades to the timer noticing on its next tick,
	// which is the behavior with no watcher at all.
	watcher := newWatcher(s.parser.GetFilename(), s.noNotify, s.log)
	defer watcher.Close()

	delay := s.interval
	first := delay
	if s.passCut {
		first = 0 // the initial pass stopped at its bound
	}
	timer := time.NewTimer(first)
	defer timer.Stop()
	// time.Now, deliberately not nowFn: that package var is pinned to a fixed instant by
	// tests exercising status freshness, which would freeze this pacing. Rate limiting the
	// watch is wall-clock work and unrelated to what the status reports.
	lastPoll := time.Now()
	for {
		select {
		case <-ctx.Done():
			// Persist the latest position the append-path throttle may have skipped, so a clean
			// shutdown does not force a re-apply on the next start. No-op if a transaction is
			// still open (checkpoint refuses mid-transaction) -- abort then rolls it back.
			s.checkpoint()
			s.abort()
			s.releaseGeneration()
			return ctx.Err()
		case <-watcher.Changed():
			// Rate-limit the watch to the polling interval. A busy schedd writes its log
			// continuously, so events arrive far faster than 1/interval, and polling on each
			// one would let the watch RAISE the poll rate well above what polling alone
			// permits. Deferring to the interval boundary keeps the ceiling exactly where it
			// was and spends the notification on latency instead -- an idle mirror reacts at
			// once rather than after a backed-off wait.
			if wait := s.interval - time.Since(lastPoll); wait > 0 && !s.passCut {
				timer.Reset(wait)
				continue
			}
		case <-timer.C:
		}
		before := s.parser.GetNextOffset()
		if err := s.Poll(ctx); err != nil && !errors.Is(err, context.Canceled) {
			s.log.Warn("job_queue.log poll failed", "err", err.Error())
		}
		lastPoll = time.Now()
		delay = nextDelay(delay, s.interval, s.idleMax, s.parser.GetNextOffset() != before)
		if s.passCut {
			// The pass stopped at its bound with the log unread past it: continue at once.
			timer.Reset(0)
			continue
		}
		timer.Reset(delay)
	}
}

// nextDelay is the idle backoff both tailers use: on progress, back to base immediately;
// otherwise double, capped at idleMax. Pure, so the policy is tested directly rather than
// through a timing test that has to sit through several intervals to observe one decision.
func nextDelay(cur, base, idleMax time.Duration, progressed bool) time.Duration {
	if progressed {
		return base
	}
	if cur < base {
		return base
	}
	next := cur * 2
	if next > idleMax || next <= 0 { // next <= 0 guards the doubling overflowing
		next = idleMax
	}
	if next < base {
		next = base
	}
	return next
}

// Poll probes the log and applies any new committed changes, and publishes the outcome as the
// status's LastError. Exported for synchronous control in tests.
func (s *JobSync) Poll(ctx context.Context) error {
	err := s.poll(ctx)
	noteResult(&s.status, err)
	return err
}

func (s *JobSync) poll(ctx context.Context) error {
	start := nowFn()
	defer func() { s.mPollNanos.Add(int64(nowFn().Sub(start))) }()
	s.passCut = false
	if !s.restored {
		if err := s.restore(ctx); err != nil {
			return err
		}
		s.restored = true
	}
	// An operator-requested resync rebuilds the mirror from the current log (heals corruption
	// without truncating). Consume the request before probing so it runs exactly once.
	if s.resyncReq.Swap(false) {
		s.log.Info("scheddsync: job resync requested; rebuilding jobs mirror from the current log")
		return s.reconcileReload(ctx, "operator resync request")
	}
	if s.reconciling {
		// The last reconcile stopped before its sweep (an error, or a cancelled context). Its
		// position is not a resume point; run it again -- at once the first time, then backing
		// off, so a reconcile that keeps failing does not replay a large log on every poll.
		if now := nowFn(); now.Before(s.reconcileRetryAt) {
			return errors.New("scheddsync: reconcile did not finish " + strconv.Itoa(s.reconcileFails) +
				" times in a row; next attempt at " + s.reconcileRetryAt.Format(time.RFC3339))
		}
		if s.reconcileTail {
			return s.reconcileCompacted(ctx, "the previous reconcile did not finish")
		}
		return s.reconcileReload(ctx, "the previous reconcile did not finish")
	}
	// Authoritative rotation signal: the op-107 LogHistoricalSequenceNumber at the head of the
	// current file. Read it BEFORE the body so it reflects the file we are about to consume; a value
	// differing from the one we last read means the schedd compacted/rotated the log, so rebuild
	// from the current log rather than resume at a now-meaningless byte offset. This is what
	// HTCondor's own C++ tailer keys off, and it closes the read->stat inode TOCTOU below (the inode
	// there is re-stat'd from the PATH after the read, so a compaction in that window binds the old
	// offset to the new inode; the seq, captured pre-read, does not move with it).
	headSeq, headTS, seqKnown := readLogSequence(s.parser.GetFilename(), s.seqBuf)
	head := logHead{seq: headSeq, ts: headTS, ok: seqKnown}
	if s.haveSeq && seqKnown && headSeq != s.curSeq {
		s.log.Info("scheddsync: log sequence changed; rebuilding", "was", s.curSeq, "now", headSeq)
		s.drainReplaced(ctx, head)
		return s.reconcileCompacted(ctx, "log sequence changed (compaction)")
	}
	// Secondary signal, for logs with no 107 header (older formats, tests): the path now names a
	// different inode than the file we last read (a new inode whose size may equal or exceed our
	// offset, which the prober's size heuristic would misread as a plain append).
	if s.haveID {
		if cur, serr := statIdentity(s.parser.GetFilename()); serr == nil && !sameFileIdentity(cur, s.curID) {
			s.log.Info("scheddsync: log file identity changed; rebuilding")
			s.drainReplaced(ctx, head)
			return s.reconcileCompacted(ctx, "log file identity changed (rotation)")
		}
	}
	// A commit conflict is waiting out its backoff. The read position is at the durable offset
	// the retry starts from; nothing past it is read until the retry is due.
	if !s.conflictRetryAt.IsZero() && nowFn().Before(s.conflictRetryAt) {
		return nil
	}
	result, err := s.prober.Probe(s.parser.GetFilename(), s.parser.GetNextOffset())
	if err != nil {
		return err
	}
	// Only with sampling on: what a spurious reconcile costs is samples, and with sampling off
	// the tailer keeps the prober's verdict as it always has.
	if result == classadlog.ProbeCompressed && s.metrics != nil && s.readBytesIntact(s.parser.GetNextOffset()) {
		// The prober reports a compaction when the mtime moved and the size did not (or the size
		// fell back toward what was read). The path still names the same file and holds the same
		// bytes up to the read position, so nothing was compacted: take the new size and mtime as
		// the baseline and carry on. Reconciling here would replay the log without sampling it.
		s.log.Debug("scheddsync: prober reported a compaction but the log is unchanged up to the read position",
			"offset", s.parser.GetNextOffset())
		if uerr := s.prober.Update(s.parser.GetFilename()); uerr != nil {
			return uerr
		}
		result = classadlog.ProbeNoChange
		if cur, serr := statIdentity(s.parser.GetFilename()); serr == nil && cur.Size > s.parser.GetNextOffset() {
			result = classadlog.ProbeAddition
		}
	}
	switch result {
	case classadlog.ProbeNoChange:
		// Nothing new in the log -- but the probe just confirmed that, which is what a consumer
		// gating on freshness needs to know. Republish so LastSync advances: without it an idle
		// queue looks identical to a wedged tailer, the reported lag grows with the wall clock,
		// and every consumer's staleness gate eventually closes against a mirror that is in fact
		// exactly current. A tailer that has actually stopped stops probing, so this still leaves
		// LastSync frozen in the case the gate exists to catch.
		s.publishStatus(true)
		return nil
	case classadlog.ProbeCompressed:
		s.drainReplaced(ctx, head)
		return s.reconcileCompacted(ctx, "prober reported the log was compacted")
	case classadlog.ProbeAddition:
		// The first read of a log -- a JobSync with no saved position reads it straight away --
		// has no generation yet; the samples it takes are stamped with curSeq, which must be the
		// generation of the file being read, not zero (two names for one log position).
		if !s.haveSeq && seqKnown {
			s.curSeq, s.curTS = headSeq, headTS
		}
		if err := s.applyAppended(ctx, head); err != nil {
			return err
		}
		// Record the seq of the file we just read. Captured pre-read (headSeq), so a compaction that
		// landed DURING the read leaves curSeq at the old value and the next poll's seq check fires
		// -- rather than a post-read re-read that would adopt the new file's seq and mask it.
		if seqKnown {
			s.curSeq, s.curTS, s.haveSeq = headSeq, headTS, true
		}
		return nil
	default:
		// ProbeError / ProbeFatalError / unknown.
		return errors.New("scheddsync: probe error on " + s.parser.GetFilename())
	}
}

// applyAppended reads and applies the log from the tailer's position to its end, through the
// sampled path, with the error routing every incremental pass gets: a commit conflict rewinds,
// an unapplied write is recorded and passed. head is the log's 107 header as read before the
// pass; a conflict is re-applied in place only while the file still carries it.
func (s *JobSync) applyAppended(ctx context.Context, head logHead) error {
	aerr := s.readAndApply(ctx, true)
	if applyErrorHook != nil {
		aerr = applyErrorHook(aerr)
	}
	var conflict *db.ConflictError
	if errors.As(aerr, &conflict) {
		again, err := s.handleCommitConflict(ctx, conflict, head)
		if !again {
			return err
		}
		// The first conflict at this offset: re-apply from it at once, once.
		aerr = s.readAndApply(ctx, true)
		if applyErrorHook != nil {
			aerr = applyErrorHook(aerr)
		}
		if errors.As(aerr, &conflict) {
			_, err := s.handleCommitConflict(ctx, conflict, head)
			return err
		}
	}
	if aerr != nil {
		var unapplied *db.UnappliedError
		if !errors.As(aerr, &unapplied) {
			return aerr
		}
		// A write that could not be composed at all. Retrying it cannot succeed -- the key is
		// present but the record behind it will not come back -- so this must NOT rewind.
		// Treating it as a conflict is what turned each one into three re-applies and then a
		// full log replay: 1,239 of them produced 416 reconciles of a 923 MB log that wrote
		// nothing, and the mirror never caught up. The rest of the batch committed and the
		// offset advanced, so the pass made progress; record it and carry on.
		s.mUnapplied.Add(int64(len(unapplied.Keys)))
		// With the reason per key. A list of dropped keys and nothing else tells an operator
		// that something was lost but not what to do about it: a missing base, a chain broken
		// at a dead link and bytes that will not decode are different faults with different
		// responses, and correlating them by hand against the daemon ad's counters was the
		// only way to tell.
		s.log.Warn("scheddsync: writes could not be applied and will not be retried",
			"keys", formatUnapplied(unapplied), "count", len(unapplied.Keys))
		// The update itself is not retried, but the key is: a key whose stored record cannot be
		// read refuses every update, so it is rewritten whole from the log below.
		s.queueUnreadable(unapplied)
		// readAndApply publishes status before it returns this error, so the snapshot an
		// operator reads was taken with the counter at its old value. Republish.
		s.publishStatus(true)
	}
	// A clean pass clears any prior conflict streak.
	s.clearConflicts()
	s.repairUnreadable(ctx)
	return nil
}

// reconcileRetryDelay is how long after the n-th consecutive unfinished reconcile the next one
// starts: at once after the first, then from one second doubling to five minutes.
func reconcileRetryDelay(n int) time.Duration {
	if n <= 1 {
		return 0
	}
	d := time.Second
	for i := 2; i < n && d < 5*time.Minute; i++ {
		d *= 2
	}
	return min(d, 5*time.Minute)
}

// reconcileApplyHook, when non-nil, replaces the error a reload's apply returned. Test-only, and
// the only way to exercise the conflict path: a conflict needs a concurrent writer racing the
// replay on the same key, which a test cannot arrange deterministically. See applyErrorHook.
var reconcileApplyHook func(error) error

// applyErrorHook, when non-nil, replaces the error readAndApply returned. Test-only (nil in
// production): an UnappliedError needs a stored record that will not read back, which is reachable
// only through a classad-internal hook, and the routing it drives -- rewind for a conflict, carry on
// for an unapplied write -- is the whole point of telling the two apart.
var applyErrorHook func(error) error

// commitErrorHook, when non-nil, replaces the error commitAll's commits returned. Test-only, and
// the only way to exercise the two error shapes that differ for sampling: a ConflictError means
// nothing landed (samples and cache updates are dropped and the pass rewinds), while an
// UnappliedError means the transaction DID commit with a few keys not composed, so its samples
// must still be written -- the offset advances past them either way.
var commitErrorHook func(err error, samples int) error

// tableCommitHook, when non-nil, replaces the error one table's commit returned inside commitAll,
// before commitAll picks the error it reports. Test-only: it is the only way to have two tables
// fail the same commit in different ways.
var tableCommitHook func(table *db.DB, err error) error

// The commit-conflict retry policy (see handleCommitConflict). The first conflict at an offset is
// re-applied at once; each further one waits conflictBackoff, from conflictBackoffMin doubling to
// conflictBackoffMax. A streak escalates to a full reconcile only once it has lasted
// conflictEscalateAfter AND counted conflictEscalateRuns conflicts.
//
// The window is long because the escalation is expensive and a colliding writer is usually brief.
// A reconcile replays the whole job_queue.log and the jobs table does not move until it ends: on a
// log of a few gigabytes that takes many minutes, and a job that starts and finishes inside it
// never appears in the mirror. The in-process writers that can collide with the tailer -- an
// operator's write through dbrpc, the store's background compaction, which runs every two minutes
// and rewrites whole records -- each finish within seconds; five minutes spans more than two
// compaction cycles. The count keeps two conflicts far apart in time (a stalled process, polls
// minutes apart) from satisfying the window alone: with the backoff above, ten conflicts take
// about two minutes, so in a steady streak the window is what decides.
const (
	conflictBackoffMin    = time.Second
	conflictBackoffMax    = 30 * time.Second
	conflictEscalateAfter = 5 * time.Minute
	conflictEscalateRuns  = 10
)

// conflictBackoff is how long the n-th consecutive conflict at one offset waits before its retry
// reads: nothing after the first, then conflictBackoffMin doubling to conflictBackoffMax.
func conflictBackoff(n int) time.Duration {
	if n <= 1 {
		return 0
	}
	d := conflictBackoffMin
	for i := 2; i < n && d < conflictBackoffMax; i++ {
		d *= 2
	}
	return min(d, conflictBackoffMax)
}

// clearConflicts ends the current commit-conflict streak.
func (s *JobSync) clearConflicts() {
	s.conflictOffset, s.conflictRuns = 0, 0
	s.conflictSince, s.conflictRetryAt = time.Time{}, time.Time{}
}

// handleCommitConflict recovers from a commit ConflictError on the incremental append path. A
// conflict means another writer superseded one of this pass's keys after our snapshot -- in a
// single serialized tailer, that is a second in-process writer. The failed commit was partial:
// the non-conflicted writes landed, the listed keys did not, and the durable position was NOT
// advanced (readAndApply checkpoints only on a clean pass, and commitAll already cleared the open
// txns). So the in-memory read position is rewound to the durable resume offset -- always a
// transaction boundary, so an in-flight explicit transaction that spanned the poll boundary is
// re-read in full -- and the prober reset, so the retry re-reads and re-applies from there on a
// fresh snapshot; every op is an idempotent upsert/delete, so the already-landed writes repeat.
//
// The first conflict at an offset reports retryNow: the caller re-applies at once, in the same
// poll, when the path still names the file just read and that file still carries head, the 107
// header read before the pass (otherwise the next poll's rotation checks run first). Each further
// conflict at the same offset parks the read position there for conflictBackoff, and the streak
// escalates to a full reconcileReload once it has lasted conflictEscalateAfter and counted
// conflictEscalateRuns conflicts. A clean pass ends the streak.
func (s *JobSync) handleCommitConflict(ctx context.Context, conflict *db.ConflictError, head logHead) (retryNow bool, err error) {
	s.mConflicts.Add(1)
	now := nowFn()
	rewind := s.persistedOffset
	s.parser.SetNextOffset(rewind)
	s.prober.Reset()
	if s.conflictRuns > 0 && rewind == s.conflictOffset {
		s.conflictRuns++
	} else {
		s.clearConflicts()
		s.conflictOffset, s.conflictRuns, s.conflictSince = rewind, 1, now
	}
	runs, lasted := s.conflictRuns, now.Sub(s.conflictSince)
	if runs >= conflictEscalateRuns && lasted >= conflictEscalateAfter {
		// The keys themselves, not just how many: one key that can never be written escalates
		// every time, and without its name the log shows an endless rebuild with nothing to act on.
		s.log.Warn("scheddsync: job commit kept conflicting; rebuilding jobs mirror from the current log",
			"offset", rewind, "attempts", runs, "conflicting_for", lasted.Round(time.Second).String(),
			"escalate_after", conflictEscalateAfter.String(), "escalate_attempts", conflictEscalateRuns,
			"keys", conflict.Keys)
		s.clearConflicts()
		s.mConflictReconciles.Add(1)
		return false, s.reconcileReload(ctx, "commit kept conflicting")
	}
	delay := conflictBackoff(runs)
	if delay == 0 {
		s.conflictRetryAt = time.Time{}
		cur, serr := statIdentity(s.parser.GetFilename())
		retryNow = s.haveID && serr == nil && sameFileIdentity(cur, s.curID)
		if retryNow {
			// A compaction can rewrite the file in place and keep its inode; the header, which
			// the schedd bumps on every compaction, tells the two apart.
			seq, ts, ok := readLogSequence(s.parser.GetFilename(), s.seqBuf)
			retryNow = logHead{seq: seq, ts: ts, ok: ok} == head
		}
		when := "next poll"
		if retryNow {
			when = "now"
		}
		s.log.Warn("scheddsync: job commit conflicted; re-applying from the last saved position",
			"offset", rewind, "attempt", runs, "retry", when,
			"escalate_after", conflictEscalateAfter.String(), "escalate_attempts", conflictEscalateRuns,
			"keys", conflict.Keys)
	} else {
		s.conflictRetryAt = now.Add(delay)
		s.log.Warn("scheddsync: job commit conflicted again; backing off before re-applying from the last saved position",
			"offset", rewind, "attempt", runs, "retry_in", delay.String(),
			"conflicting_for", lasted.Round(time.Second).String(),
			"escalate_after", conflictEscalateAfter.String(), "escalate_attempts", conflictEscalateRuns,
			"keys", conflict.Keys)
	}
	// readAndApply published before this conflict was counted.
	s.publishStatus(false)
	return retryNow, nil
}

// reconcileCompacted is the reconcile after the log the tailer was reading was replaced. With
// sampling on, it applies the new log only up to its first transaction -- the compacted state the
// schedd wrote -- and leaves the transactions after it to the ordinary read path, so the commits
// the schedd made after compacting and before this poll are sampled like any others. Without
// sampling it is a full reconcile.
func (s *JobSync) reconcileCompacted(ctx context.Context, reason string) error {
	s.reconcileTail = true
	if err := s.reconcileReload(ctx, reason); err != nil {
		return err
	}
	if cur, err := statIdentity(s.parser.GetFilename()); err == nil && cur.Size > s.parser.GetNextOffset() {
		// The reload recorded the header it read before replaying, as curSeq.
		return s.applyAppended(ctx, logHead{seq: s.curSeq, ts: s.curTS, ok: s.haveSeq})
	}
	return nil
}

// reconcileReload rebuilds the table from the current log after a rotation/compaction WITHOUT
// truncating and WITHOUT re-publishing unchanged jobs. It replays the current log (a complete
// copy of the live jobs) one key at a time -- the schedd writes each job's ops contiguously --
// comparing each reconstructed job against the table and writing it only when new or changed;
// then it deletes the pre-reload keys the log no longer mentions (jobs that completed while it
// was rotated away). So a compaction produces exactly the real deltas: a delete per completed
// job, an upsert per changed job, and nothing at all for the (typically vast majority)
// unchanged jobs -- where Truncate+replay would blink every job out (Truncate emits no delete,
// so watchers keep phantoms) and re-add all of them. Extra memory is one job ad, the key sets the
// sweep already needs, and one ad per key the table holds but cannot read: each of those is built
// from every run of it in the log and held until the replay ends (see reconciler.repair). With no
// such keys there is no second copy of the queue; with every key unreadable there is one. The
// position is checkpointed only after the sweep commits, so a crash mid-reload re-runs the
// idempotent reconcile rather than resuming past an unfinished table.
func (s *JobSync) reconcileReload(ctx context.Context, reason string) (err error) {
	defer func() {
		if err == nil {
			s.reconcileFails, s.reconcileRetryAt = 0, time.Time{}
			// The read position is a new one; a conflict streak at the old one is over.
			s.clearConflicts()
			return
		}
		s.reconcileFails++
		s.mReconcileFailures.Add(1)
		s.reconcileRetryAt = nowFn().Add(reconcileRetryDelay(s.reconcileFails))
		s.log.Warn("scheddsync: reconcile did not finish; it will run again", "reason", reason,
			"failures_in_a_row", s.reconcileFails, "err", err.Error())
		s.publishStatus(false)
	}()
	// The log this mark was measured against is being replaced or re-read from the head, and an
	// offset in the new file means nothing against one from the old. Comparing them would
	// SUPPRESS real samples rather than duplicates, which is the failure that does not announce
	// itself. A reload emits no samples of its own, so there is nothing to lose by forgetting it.
	//
	// Only when the generation is unknown: positions in a known generation are compared by
	// (queue, generation, offset), so a mark from the replaced generation stays correct, and
	// keeping it is what stops a restart that re-reads the replaced log from sampling it twice.
	if !s.haveSeq {
		s.metrics.resetMark()
	}
	stopAtTxn := s.reconcileTail && s.metrics != nil
	s.reconciling = true
	// Where the tailer was, so the bytes this replay applies past that point in the same file --
	// commits the tailer had not reached, which a reload does not sample -- can be counted.
	preOffset, preID, preHaveID := s.parser.GetNextOffset(), s.curID, s.haveID
	preSeq, preHaveSeq := s.curSeq, s.haveSeq
	start := nowFn()
	// Logged on the WAY IN as well as out. A reconcile of a large log takes minutes, during which
	// the tailer falls behind and says nothing, and the end line used to assert
	// "(source rotated/compacted)" whatever the actual trigger was -- so a mirror rebuilt 285
	// times by commit-conflict escalation reported 285 rotations that never happened.
	s.log.Info("scheddsync: reconcile starting", "reason", reason, "offset", s.parser.GetNextOffset())
	defer func() { s.mReconcileNanos.Add(int64(nowFn().Sub(start))) }()
	s.mReconciles.Add(1) // observe-only: confirms how often the full-reload path fires
	s.abort()
	s.children = map[string]map[string]struct{}{}
	// The sequence number of the file we are about to reload in full, captured before the read so a
	// compaction landing during the reload leaves curSeq behind and the next poll reconciles again
	// (converging) rather than adopting a seq for a file it did not fully read.
	reloadSeq, reloadTS, reloadSeqOK := readLogSequence(s.parser.GetFilename(), s.seqBuf)
	s.parser.SetNextOffset(0)
	s.prober.Reset()
	// Snapshot each table's keys before the reload so the post-reconcile sweep can delete the
	// keys the current log no longer mentions (per namespace).
	beforeJobs := s.target.Keys()
	beforeUsers := s.users.Keys()
	beforeJobsets := s.jobsets.Keys()
	beforeClusters := s.clusters.Keys()
	beforeHeader := s.header.Keys()
	beforeClusterPrivate := s.clusterprivate.Keys()
	seen := map[*db.DB]map[string]struct{}{}

	if oerr := s.parser.Open(); oerr != nil {
		// Nothing was replayed: keep the position the tailer had, so the retry starts from the
		// same place (and does not read the replaced log again from its start).
		s.parser.SetNextOffset(preOffset)
		return oerr
	}
	// closeParser finalizes the parser's next offset (Close) so a subsequent checkpoint is
	// accurate, refreshes the prober baseline, and records the file identity for the next
	// poll's rotation check. Idempotent; deferred so it also runs on an early error return.
	stopAt := int64(-1) // where a reconcileTail replay stopped, at the new log's first transaction
	closed := false
	closeParser := func() {
		if closed {
			return
		}
		closed = true
		// fstat the fd we read (before Close) so curID is the file we actually reloaded, not a path
		// stat a concurrent compaction could have changed.
		if fi, ferr := s.parser.StatOpen(); ferr == nil {
			s.curID, s.haveID = identityFromInfo(fi), true
		}
		_ = s.parser.Close()
		if uerr := s.prober.Update(s.parser.GetFilename()); uerr != nil && err == nil {
			err = uerr
		}
		if reloadSeqOK {
			s.curSeq, s.curTS, s.haveSeq = reloadSeq, reloadTS, true
		}
		if stopAt >= 0 {
			s.parser.SetNextOffset(stopAt)
		}
		s.holdGeneration()
	}
	defer closeParser()

	// Key sets as they stood before the reload, so flush can tell a create from a resolve miss.
	// The sweep already holds these slices; this is the same data as a set.
	beforeSet := func(keys []string) map[string]struct{} {
		m := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			m[k] = struct{}{}
		}
		return m
	}
	rec := &reconciler{
		jobs: s.target, users: s.users, jobsets: s.jobsets, clusters: s.clusters, header: s.header,
		clusterprivate: s.clusterprivate,
		seen:           seen, log: s.log, tooDeep: &s.mTooDeep, batches: map[*db.DB]*db.Txn{},
		before: map[*db.DB]map[string]struct{}{
			s.target:         beforeSet(beforeJobs),
			s.users:          beforeSet(beforeUsers),
			s.jobsets:        beforeSet(beforeJobsets),
			s.clusters:       beforeSet(beforeClusters),
			s.header:         beforeSet(beforeHeader),
			s.clusterprivate: beforeSet(beforeClusterPrivate),
		},
		destroyed: map[*db.DB]map[string]struct{}{
			s.target: {}, s.users: {}, s.jobsets: {},
			s.clusters: {}, s.header: {}, s.clusterprivate: {},
		},
	}
	var nConflicted, nUnapplied int
	var unappliedSample []string
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		pos := s.parser.CurrentOffset()
		entry, rerr := s.parser.ReadEntry()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
		if stopAtTxn && entry.OpType == classadlog.OpBeginTransaction {
			// The compacted state ends here; what follows was committed after the compaction
			// and is read through the sampled path, from this position, by the next poll.
			stopAt = pos
			break
		}
		aerr := rec.apply(entry)
		if reconcileApplyHook != nil {
			aerr = reconcileApplyHook(aerr)
		}
		if aerr != nil {
			// A reload replays a LIVE log while the schedd keeps writing it, so a conflict
			// means a newer value for that key already landed. A rebuild should keep that and
			// step past, not abort: aborting made `.resync jobs` useless on a busy access
			// point, where it gave up 3.5 seconds in on 131 conflicted keys having replayed a
			// fraction of the log -- and said so only as a generic poll failure, with no
			// completion line, so an operator could not tell a finished resync from a dead one.
			//
			// An unapplied write is not retryable and is dropped either way; it is counted and
			// sampled here so a reload does not hide what the incremental path logs per key.
			var conflict *db.ConflictError
			var unapplied *db.UnappliedError
			switch {
			case errors.As(aerr, &conflict):
				nConflicted += len(conflict.Keys)
			case errors.As(aerr, &unapplied):
				nUnapplied += len(unapplied.Keys)
				s.mUnapplied.Add(int64(len(unapplied.Keys)))
				for _, k := range unapplied.Keys {
					if len(unappliedSample) >= reconcileUnappliedSample {
						break
					}
					unappliedSample = append(unappliedSample, k)
				}
			default:
				return aerr
			}
		}
	}
	closeParser() // finalize the offset before we checkpoint below
	if err != nil {
		return err // prober update failed
	}
	sameLog := preHaveID && s.haveID && sameFileIdentity(preID, s.curID) &&
		(!preHaveSeq || !reloadSeqOK || preSeq == reloadSeq)
	if n := s.parser.GetNextOffset() - preOffset; s.metrics != nil && sameLog && n > 0 {
		s.metrics.mUnsampledBytes.Add(n)
		s.log.Warn("scheddsync: reconcile applied commits the tailer had not read without job_metrics samples",
			"reason", reason, "from", preOffset, "unsampled_bytes", n)
	}
	if err = rec.finish(); err != nil { // flush the last key and commit the final batch
		return err
	}
	// Chain proc ads to their cluster ads in a second pass: the cluster ad may be written
	// after its procs in the log, so it is only guaranteed complete once every key is flushed.
	if err = s.chainReconciledProcs(seen[s.target]); err != nil {
		return err
	}
	// Sweep each namespace's table: delete the pre-reload keys the current log no longer contains.
	for _, sw := range []struct {
		table  *db.DB
		before []string
	}{
		{s.target, beforeJobs}, {s.users, beforeUsers},
		{s.jobsets, beforeJobsets}, {s.clusters, beforeClusters},
		{s.header, beforeHeader},
		{s.clusterprivate, beforeClusterPrivate},
	} {
		if err = s.sweepKeys(sw.table, sw.before, seen[sw.table]); err != nil {
			return err
		}
	}
	s.captureLogMeta() // the leading 107 sequence header (offset was reset to 0)
	s.reconciling, s.reconcileTail = false, false
	s.checkpoint() // position recorded only after the reconciled table matches the log
	// A reconcile is a full non-incremental replay, forced when the schedd rotated/compacted its
	// log -- the tailer is "behind" for its whole duration, so log it (with the delta) to explain a
	// periodic behind that lines up with the schedd's compaction cadence.
	s.log.Info("scheddsync: reconcile reload complete",
		"reason", reason,
		"seconds", nowFn().Sub(start).Seconds(),
		"jobs_before", len(beforeJobs), "jobs_after", s.target.Len(), "writes", rec.n,
		"lookup_misses", rec.lookupMiss,
		"conflicted", nConflicted, "unapplied", nUnapplied)
	if nUnapplied > 0 {
		// The incremental path names every dropped key; a reload must not be quieter than that
		// just because it drops them in bulk. Sampled, since a reload can drop many.
		s.log.Warn("scheddsync: reload could not apply some writes; they will not be retried",
			"count", nUnapplied, "sample", unappliedSample)
	}
	if rec.lookupMiss > 0 {
		s.mReconcileLookupMiss.Add(rec.lookupMiss)
		s.mRepaired.Add(rec.repaired)
		// One line for the lot. It means the store could not read keys it holds, which is a
		// storage fault rather than a sync one; the reconcile wrote each of them whole from the
		// log, which is what makes such a key readable again.
		s.log.Warn("scheddsync: reconcile rewrote keys the table held but could not read",
			"lookup_misses", rec.lookupMiss, "repaired", rec.repaired,
			"not_repaired", len(rec.repairFailed), "sample", sampleKeys(rec.repairFailed))
	}
	// Every key the incremental path was waiting to repair was either rewritten above or read
	// back cleanly by this reconcile.
	s.repairs.clear()
	s.publishStatus(true)
	return nil
}

// chainReconciledProcs, run after a reconcile has written every key, copies each proc ad's
// parent cluster ad attributes onto the proc row -- for HTCondor versions that keep
// cluster-wide attributes only on the cluster ad. It is a no-op for procs that already carry
// their own attributes. Writes are committed in bounded batches.
func (s *JobSync) chainReconciledProcs(seen map[string]struct{}) error {
	var batch *db.Txn
	n := 0
	commit := func() error {
		if batch == nil {
			return nil
		}
		err := batch.Commit()
		batch, n = nil, 0
		return err
	}
	for key := range seen {
		parentKey, ok := clusterKeyOf(key)
		if !ok {
			continue
		}
		parent, ok := s.clusters.LookupClassAd(parentKey)
		if !ok {
			continue
		}
		proc, ok := s.target.LookupClassAd(key)
		if !ok || !chainAttrsInto(proc, parent) {
			continue
		}
		if batch == nil {
			batch = s.target.Begin()
		}
		s.stripTooDeepLogged(key, proc)
		batch.NewClassAd(key, proc)
		if n++; n >= reconcileBatch {
			if err := commit(); err != nil {
				return err
			}
		}
	}
	return commit()
}

// sweepKeys deletes every key present in table before a reconcile reload that the current log no
// longer contains -- e.g. the jobs that completed (and were compacted away) while the log was
// rotated. Deletions are committed in bounded batches so a large sweep never holds one giant
// transaction.
func (s *JobSync) sweepKeys(table *db.DB, before []string, seen map[string]struct{}) error {
	var batch *db.Txn
	n := 0
	commit := func() error {
		if batch == nil {
			return nil
		}
		err := batch.Commit()
		batch, n = nil, 0
		return err
	}
	for _, k := range before {
		if _, ok := seen[k]; ok {
			continue
		}
		if batch == nil {
			batch = table.Begin()
		}
		batch.DestroyClassAd(k)
		// The sampler's predecessor cache is keyed by job and only ever pruned on a
		// DestroyClassAd from the incremental path -- which these keys never produce, because a
		// reconcile is exactly the case where the job vanished from the log while we were not
		// reading it. Without this the entries accumulate for the life of the daemon, one per job
		// that finished during every compaction and every resync, and the cache's claim to be
		// bounded by the RUNNING jobs is false. A reused key would then find a stale predecessor.
		if table == s.target {
			s.metrics.forget(k)
		}
		if n++; n >= reconcileBatch {
			if err := commit(); err != nil {
				return err
			}
		}
	}
	return commit()
}

// reconciler applies a reconcile reload's log stream. It accumulates the current key's run of
// ops and, when the key changes (or at end of stream), writes it -- comparing against the table
// and writing only a real delta, so an unchanged job produces no write (and no watch event).
//
// A live (appended-to) job_queue.log is NOT contiguous per key: a job's submission block is
// early and its runtime updates (JobStatus 1->2, RemoteHost, lease renewals, ...) are appended
// later, far from the submission block. So a key can appear in several non-adjacent runs. The
// FIRST run establishes the ad (a full replace, clearing any stale pre-reconcile content); a
// LATER run for the same key MERGES its sets/deletes onto the already-written ad (read back
// through the batch transaction, which sees the earlier flush whether committed or still
// buffered) rather than replacing it -- otherwise the reconstructed ad would collapse to only
// the key's last run and every submission attribute would vanish. The op handling mirrors
// JobSync.applyEntry; keep the two in sync.
type reconciler struct {
	jobs, users, jobsets, clusters, header, clusterprivate *db.DB
	// seen is PER TABLE: the keys given a live ad in each table this reconcile. It must not be a
	// single global set -- a key legitimately routed to one table (e.g. an owner "0O.-1" in users)
	// would then protect a stale, misrouted row under the SAME key in another table (a pre-routing
	// "0O.-1" left in jobs) from the sweep, leaving undeletable cruft. Per-table, each table's
	// sweep drops the keys the log did not route to THAT table.
	seen map[*db.DB]map[string]struct{}
	log  *slog.Logger
	// tooDeep is the owning JobSync's counter of attribute values dropped as too deep to store.
	tooDeep *atomic.Int64

	batches map[*db.DB]*db.Txn // one buffered transaction per table touched this batch
	n       int

	// before is each table's key set as it stood BEFORE this reconcile, and destroyed is what this
	// reconcile has deleted. Together they let flush tell the two reasons a LookupClassAd can miss
	// apart: a key absent from the table (a create -- merge from empty is right) and a key the
	// table HOLDS that failed to resolve (a storage miss -- merging from empty would replace the
	// whole ad with one log run's attributes, fabricating exactly the identity-less rows this sync
	// exists to avoid).
	before    map[*db.DB]map[string]struct{}
	destroyed map[*db.DB]map[string]struct{}
	// lookupMiss counts the second case: keys the table holds that this reconcile could not read.
	lookupMiss int64
	// repair holds, per table, the log's ad for each key counted in lookupMiss, built from every
	// run of the key rather than merged onto a stored row that cannot be read. finish writes each
	// one whole, which is the only write the store accepts for such a key: a patch needs the
	// stored record as its base. repaired counts the ones written; repairFailed names the rest.
	repair       map[*db.DB]map[string]*classad.ClassAd
	repaired     int64
	repairFailed []string

	curKey   string
	curAd    *classad.ClassAd
	curDels  []string // attributes DeleteAttribute'd in the current run (for a merge-flush)
	curTable *db.DB   // the table curKey routes to; nil for a dropped namespace
	destroy  bool     // the current key was destroyed within the log window
	reset    bool     // the current run began the key's ad again (a NewClassAd)
	// runOps counts the current run's data ops so far, and midReset is set when a NewClassAd came
	// after one of them: the run destroyed or changed the key and then began its ad again.
	runOps   int
	midReset bool
	// curTooDeep names the attributes whose SetAttribute this run skipped as too deep to store.
	curTooDeep []string
}

func (r *reconciler) apply(e *classadlog.LogEntry) error {
	switch e.OpType {
	case classadlog.OpBeginTransaction, classadlog.OpEndTransaction, classadlog.OpLogHistoricalSequenceNumber:
		return nil // transaction grouping is irrelevant to a full-state reconcile
	}
	if e.Key != r.curKey {
		if err := r.flush(); err != nil {
			return err
		}
		r.curKey, r.curAd, r.curDels, r.destroy, r.reset = e.Key, classad.New(), nil, false, false
		r.runOps, r.midReset = 0, false
		r.curTable = routeTable(e.Key, r.jobs, r.users, r.jobsets, r.clusters, r.header, r.clusterprivate)
	}
	prior := r.runOps
	r.runOps++
	switch e.OpType {
	case classadlog.OpNewClassAd:
		r.curAd, r.curDels, r.destroy, r.reset = classad.New(), nil, false, true
		if prior > 0 {
			r.midReset = true
		}
		if e.MyType != "" && e.MyType != "(unknown)" {
			r.curAd.InsertAttrString("MyType", e.MyType)
		}
		if e.TargetType != "" && e.TargetType != "(unknown)" {
			r.curAd.InsertAttrString("TargetType", e.TargetType)
		}
	case classadlog.OpDestroyClassAd:
		r.destroy = true
	case classadlog.OpSetAttribute:
		expr, perr := parseLogValue(e.Name, e.Value)
		if errors.Is(perr, db.ErrTooDeep) {
			// Skipped as the incremental path's refused SetAttribute is: the attribute keeps the
			// value it had before this op. Dropping it from the merged run instead would lose that
			// earlier value too.
			r.tooDeep.Add(1)
			r.curTooDeep = append(r.curTooDeep, e.Name)
			return nil
		}
		if perr != nil {
			r.log.Warn("job_queue.log: skipping unparseable attribute",
				"key", e.Key, "attr", e.Name, "err", perr.Error())
			return nil
		}
		r.curAd.InsertExpr(e.Name, expr)
		r.destroy = false
		// A set after a delete of the same attribute in this run undoes the delete. flush applies a
		// run's sets before its deletes, so curDels must hold only the attributes whose last op in
		// the run is a delete; otherwise a delete followed by a set loses the attribute.
		r.curDels = slices.DeleteFunc(r.curDels, func(n string) bool { return strings.EqualFold(n, e.Name) })
	case classadlog.OpDeleteAttribute:
		r.curAd.Delete(e.Name)
		r.curDels = append(r.curDels, e.Name)
	}
	return nil
}

// flush finalizes the current key's run of ops. A dropped namespace (the schedd header,
// cluster-private ads, OCU ads) is discarded without touching any table. The FIRST run of a key
// this reconcile establishes its ad (a full replace, so stale pre-reconcile content and
// attributes the log no longer sets are cleared); a LATER, non-contiguous run MERGES its sets and
// deletes onto the already-written ad so the submission attributes survive. Writes go through the
// per-table batch transaction, and an unchanged first run produces no write (hence no watch event).
// heldBefore reports that the table held key before this reconcile started and this reconcile has
// not destroyed it -- so a lookup miss for it cannot be explained by absence.
func (r *reconciler) heldBefore(table *db.DB, key string) bool {
	b := r.before[table]
	if b == nil {
		return false
	}
	if _, ok := b[key]; !ok {
		return false
	}
	if d := r.destroyed[table]; d != nil {
		if _, gone := d[key]; gone {
			return false // destroyed within this reconcile: a later run legitimately re-creates it
		}
	}
	return true
}

func (r *reconciler) flush() error {
	key, ad, dels, table, destroy, reset := r.curKey, r.curAd, r.curDels, r.curTable, r.destroy, r.reset
	midReset := r.midReset
	r.curKey, r.curAd, r.curDels, r.curTable, r.destroy, r.reset = "", nil, nil, nil, false, false
	r.runOps, r.midReset = 0, false
	if deep := r.curTooDeep; len(deep) > 0 {
		r.curTooDeep = nil
		r.log.Warn("job_queue.log: skipping attributes that nest too deeply to store",
			"key", key, "attrs", deep)
	}
	if key == "" {
		return nil
	}
	if table == nil {
		return nil
	}
	tableSeen := r.seenFor(table)
	_, repairing := r.repair[table][key]

	if destroy {
		// Destroyed within the log window: remove it, and drop it from seen so the post-reconcile
		// sweep does not treat it as live. (A key created and destroyed within the window that was
		// never in the table is a no-op.) A key awaiting repair is deleted rather than rewritten:
		// the lookup below misses for it, so it is destroyed on the strength of having been held.
		delete(tableSeen, key)
		if repairing {
			delete(r.repair[table], key)
		}
		if r.destroyed != nil {
			if d := r.destroyed[table]; d != nil {
				d[key] = struct{}{}
			}
		}
		tx := r.batchTx(table)
		if _, ok := r.lookup(tx, table, key); ok || repairing {
			tx.DestroyClassAd(key)
			r.n++
		}
		return r.maybeCommit()
	}

	_, seenBefore := tableSeen[key]
	tableSeen[key] = struct{}{}
	if repairing {
		// A later run for a key that could not be read: it goes onto the log's ad being built for
		// the repair, not onto a stored row.
		r.mergeRepair(table, key, ad, dels, reset)
		return nil
	}
	tx := r.batchTx(table)

	if reset && (midReset || seenBefore) {
		// The run began the key's ad again after it already had one: a NewClassAd following a
		// destroy or other ops in this run, or one in a later run for a key an earlier run of this
		// reconcile wrote. The tailer's row after it is the run's ad and nothing from before, so
		// it is written whole rather than merged. (A key's first run that opens with its
		// NewClassAd still merges onto the stored row, below.)
		ad.InsertAttrString(KeyAttr, key)
		tx.NewClassAd(key, ad)
		r.n++
		return r.maybeCommit()
	}

	// Merge this run's sets and deletes onto whatever row is already present -- the STORED row on a
	// key's first run this reconcile, or the row this reconcile already wrote on a later,
	// non-contiguous run (read back through tx, which sees an earlier flush whether committed or
	// still buffered). Merging rather than blindly replacing with only this run's attributes is what
	// keeps a key from transiently losing attributes the schedd logged in a DIFFERENT run: the
	// on-disk log sets ~75% of jobs' JobStatus (and much else) in a run separate from the NewClassAd,
	// so a first-run replace made those jobs read JobStatus-undefined for the whole duration of a
	// reconcile (self-healing only once their later run was reached -- a large, misleading transient
	// spike on every reconcile). For a healthy mirror the final state is identical (every stored
	// attribute is re-set by some log run), so this changes the outcome only for a genuinely stale
	// attribute -- present on the row but set by no log run -- which the per-table key sweep does not
	// address anyway.
	base, hadRow := r.lookup(tx, table, key)
	if !hadRow && r.heldBefore(table, key) {
		// The table held this key before the reconcile and has not destroyed it since, so the miss
		// is the store failing to resolve a key it has -- not a create. Writing this run's
		// attributes now would store one log run AS the whole record: a row with no ClusterId, no
		// JobStatus and no Key. Merging them as a patch is refused, since a patch needs the stored
		// record as its base. So collect every run of the key from the log instead, and finish
		// writes the result whole: the same ad a fresh load of this log would hold.
		r.lookupMiss++
		r.mergeRepair(table, key, ad, dels, true)
		return nil
	}
	// Track whether the merge actually changes the stored row, so an unchanged row produces no
	// spurious write/watch event -- without a second LookupClassAd copy just to compare against.
	// A brand-new row is always a write; otherwise a change is a set to a new/different value, a
	// delete that removed something, or a missing key stamp.
	changed := !hadRow
	if !hadRow {
		base = classad.New()
	}
	// A value nested too deeply to store never reaches ad: apply skips its SetAttribute, as the
	// store refuses it on the incremental path, so the row keeps the value it had.
	for _, name := range ad.GetAttributes() {
		expr, ok := ad.Lookup(name)
		if !ok {
			continue
		}
		if !changed {
			if old, had := base.Lookup(name); !had || !expr.Equal(old) {
				changed = true
			}
		}
		base.InsertExpr(name, expr)
	}
	for _, name := range dels {
		if base.Delete(name) {
			changed = true
		}
	}
	// KeyAttr is stamped by the sync, not the log, so a stored ad may already carry it (== key,
	// which is invariant); only a missing stamp is a change.
	if _, had := base.Lookup(KeyAttr); !had {
		changed = true
	}
	base.InsertAttrString(KeyAttr, key)
	if changed {
		tx.NewClassAd(key, base)
		r.n++
	}
	return r.maybeCommit()
}

// seenFor returns (creating if needed) the per-table set of keys given a live ad this reconcile.
func (r *reconciler) seenFor(table *db.DB) map[string]struct{} {
	m := r.seen[table]
	if m == nil {
		m = map[string]struct{}{}
		r.seen[table] = m
	}
	return m
}

// maybeCommit commits the buffered batch once it reaches the size threshold.
func (r *reconciler) maybeCommit() error {
	if r.n >= reconcileBatch {
		return r.commit()
	}
	return nil
}

func (r *reconciler) batchTx(table *db.DB) *db.Txn {
	tx := r.batches[table]
	if tx == nil {
		tx = table.Begin()
		r.batches[table] = tx
	}
	return tx
}

// commit commits every buffered per-table transaction (the tables are independent) and resets the
// batch. It returns the first commit error, if any.
func (r *reconciler) commit() error {
	var firstErr error
	for _, tx := range r.batches {
		if err := tx.Commit(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	r.batches = map[*db.DB]*db.Txn{}
	r.n = 0
	if reconcileBatchCommittedHook != nil {
		reconcileBatchCommittedHook()
	}
	return firstErr
}

// reconcileBatchCommittedHook, when non-nil, is invoked after each reconcile batch commits.
// Test-only (nil in production); a test uses it to sample the committed state at batch boundaries
// and assert the reconcile never exposes a partially-rebuilt (e.g. JobStatus-undefined) row.
var reconcileBatchCommittedHook func()

// lookup reads key's row through tx.
func (r *reconciler) lookup(tx *db.Txn, table *db.DB, key string) (*classad.ClassAd, bool) {
	ad, ok := tx.LookupClassAd(key)
	if ok && unreadableHook != nil && unreadableHook(table, key) {
		return nil, false
	}
	return ad, ok
}

// unreadableHook, when non-nil, makes a reconcile's read of key in table miss as though the store
// could not read the record it holds. Test-only (nil in production): a stored record that will not
// read back can be made only through a classad-internal seam.
var unreadableHook func(table *db.DB, key string) bool

// mergeRepair applies one log run of key to the ad being built for its repair. A run that began
// with a NewClassAd replaces what came before it, as it would on a fresh load of the log.
func (r *reconciler) mergeRepair(table *db.DB, key string, run *classad.ClassAd, dels []string, reset bool) {
	m := r.repair[table]
	if m == nil {
		if r.repair == nil {
			r.repair = map[*db.DB]map[string]*classad.ClassAd{}
		}
		m = map[string]*classad.ClassAd{}
		r.repair[table] = m
	}
	cur := m[key]
	if cur == nil || reset {
		m[key] = run // the run's own deletes are already applied to it
		return
	}
	for _, name := range run.GetAttributes() {
		if expr, ok := run.Lookup(name); ok {
			cur.InsertExpr(name, expr)
		}
	}
	for _, name := range dels {
		cur.Delete(name)
	}
}

// finish flushes the last accumulated key, commits any remaining buffered writes, and then writes
// each key that could not be read whole from the log's ad for it.
func (r *reconciler) finish() error {
	if err := r.flush(); err != nil {
		return err
	}
	if err := r.commit(); err != nil {
		return err
	}
	for table, ads := range r.repair {
		for key, ad := range ads {
			ad.InsertAttrString(KeyAttr, key)
		}
		res, err := writeWhole(table, ads, nil)
		r.repaired += int64(len(res.written))
		r.repairFailed = append(r.repairFailed, res.notWritten()...)
		if err != nil {
			return err
		}
	}
	r.repair = nil
	return nil
}

// restore positions the syncer from the persisted resume point (once, before the first
// read). It resumes in place only when the saved position still refers to the SAME file and
// that file has not shrunk below the saved offset; otherwise (no saved position, a different
// inode, a shorter file, an unreadable/absent log) the log was compacted or rotated while we
// were down -- or we simply don't know how far we got -- so it rebuilds from a clean table.
// Resuming replays the bytes from the saved offset to EOF, which include any DestroyClassAd
// for jobs that ended while we were down, keeping the table correct without a full rebuild.
// The rebuild reconciles rather than truncates, so a persistent table keeps its unchanged
// jobs (only the ones the current log dropped are deleted).
func (s *JobSync) restore(ctx context.Context) error {
	if s.store == nil {
		return nil // persistence disabled: legacy behavior (replay from the start each run)
	}
	blob, ok, err := s.store.Load()
	if err != nil {
		return err
	}
	if ok {
		if pos, derr := decodeJobPosition(blob); derr == nil {
			cur, serr := statIdentity(s.parser.GetFilename())
			headSeq, headTS, seqKnown := readLogSequence(s.parser.GetFilename(), s.seqBuf)
			// When the current log carries an op-107 sequence number, require it to match the one
			// saved with the offset before resuming in place. A mismatch -- or a saved position with
			// no recorded seq (0) against a seq'd log -- means the offset may point into a different,
			// compacted file (inode reuse + a same-or-larger size would otherwise slip past the
			// identity/size checks), so rebuild instead. A log with no 107 header leaves seqKnown
			// false and preserves the prior inode+size behavior.
			resumeSeqOK := !seqKnown || pos.Seq == headSeq
			if serr == nil && sameFileIdentity(cur, pos.File) && cur.Size >= pos.Offset && resumeSeqOK {
				// One-time migration: a jobs table written before record-type routing holds
				// cluster/jobset/user/header ads too. Resuming does not rewrite them (they are
				// not in the tail we replay), so sweep them now -- jobs holds only proc ads, and
				// each proc already carries its cluster's chained attributes.
				if err := s.migrateJobsTable(); err != nil {
					return err
				}
				// Re-register every existing proc under its cluster. s.children is what a cluster
				// attribute fans out to, and it is IN-MEMORY, built as OpNewClassAd entries are
				// applied -- so a proc created before this restart has no entry, and a cluster
				// attribute logged after the restart never reaches it. Replaying from offset 0
				// rebuilds it as a side effect; resuming in place does not, which is why the gap
				// appears only after a restart.
				//
				// On an OSPool mirror this left ~2,800 proc rows missing exactly their cluster's
				// attributes (ClusterId, JobStatus, Owner, QDate) while the cluster ad held them
				// and sibling procs had them -- 1,470 of those ProcId 0, the proc most likely to
				// exist before its cluster's attributes are logged.
				//
				// The parent is derived from the key, so this needs no new persisted state, and it
				// rides the key scan migrateJobsTable already pays for on this path.
				s.rebuildChildren()
				s.parser.SetNextOffset(pos.Offset)
				s.persistedOffset = pos.Offset // resume point; a later commit conflict rewinds here
				s.curID, s.haveID = cur, true
				if seqKnown {
					s.curSeq, s.curTS, s.haveSeq = headSeq, headTS, true
				}
				return nil
			}
			s.log.Info("scheddsync: job_queue.log rotated/compacted while down; rebuilding")
			if serr == nil && seqKnown && pos.Seq != 0 && pos.Seq != headSeq {
				// Compacted while down. Read the rest of the log the saved position points into
				// from the schedd's saved copy, so its commits are sampled before the rebuild.
				s.parser.SetNextOffset(pos.Offset)
				s.curID, s.haveID = pos.File, true
				s.curSeq, s.curTS, s.haveSeq = pos.Seq, headTS, true
				s.drainReplaced(ctx, logHead{seq: headSeq, ts: headTS, ok: true})
				// The new log's own transactions are sampled too, as after a live compaction.
				return s.reconcileCompacted(ctx, "log compacted while the daemon was down")
			}
		} else {
			s.log.Warn("scheddsync: unreadable saved position; rebuilding", "err", derr.Error())
		}
	}
	return s.reconcileReload(ctx, "resume position unusable")
}

// rebuildChildren re-registers each existing proc row under its cluster ad, restoring the
// parent->children map that a resume would otherwise start empty. Idempotent, and a no-op for a
// table with no proc rows.
func (s *JobSync) rebuildChildren() {
	for _, k := range s.target.Keys() {
		if parent, ok := clusterKeyOf(k); ok {
			s.addChild(parent, k)
		}
	}
}

// migrateJobsTable removes any key in the jobs table that does not belong there under the
// current namespace routing -- cluster ads ("0C.-1"), jobset ads, user/owner records, and the
// schedd header ad, all left over from a build that mirrored every job_queue.log record into
// one table. It is a no-op once the table is clean (the common case), so it costs one key scan
// on the resume path. Deletions are committed in bounded batches.
func (s *JobSync) migrateJobsTable() error {
	var stale []string
	for _, k := range s.target.Keys() {
		if !isJobKey(k) {
			stale = append(stale, k)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	s.log.Info("scheddsync: sweeping non-job rows from the jobs table (record-type routing migration)",
		"count", len(stale))
	var batch *db.Txn
	commit := func() error {
		if batch == nil {
			return nil
		}
		err := batch.Commit()
		batch = nil
		return err
	}
	for i, k := range stale {
		if batch == nil {
			batch = s.target.Begin()
		}
		batch.DestroyClassAd(k)
		s.metrics.forget(k) // same reason as sweepKeys: these keys produce no DestroyClassAd
		if (i+1)%reconcileBatch == 0 {
			if err := commit(); err != nil {
				return err
			}
		}
	}
	return commit()
}

// checkpoint durably records the resume position after a clean read pass. It saves only at a
// batch boundary with no explicit transaction open (!s.explicit) -- committing the offset in
// the middle of an unfinished on-disk transaction would resume past its BeginTransaction --
// reconcileReload does not use s.txs; it calls checkpoint itself once its sweep commits.
func (s *JobSync) checkpoint() {
	if s.store == nil || s.explicit || s.reconciling {
		return
	}
	// File is the identity of the fd we actually read (curID, captured by fstat pre-Close), not a
	// fresh stat of the path -- so the persisted (File, Offset, Seq) describes one file atomically
	// even if the log was compacted during or right after the read. Seq (s.curSeq, captured
	// pre-read) is the authoritative rotation signal; File/Offset are the resume position for a log
	// that has not rotated. Fall back to a path stat only before the first read has set curID.
	id := s.curID
	if !s.haveID {
		var serr error
		if id, serr = statIdentity(s.parser.GetFilename()); serr != nil {
			return
		}
	}
	pos := jobPosition{File: id, Offset: s.parser.GetNextOffset()}
	if s.haveSeq {
		pos.Seq = s.curSeq
	}
	blob, err := pos.encode()
	if err != nil {
		return
	}
	if serr := s.store.Save(blob); serr != nil {
		s.log.Warn("scheddsync: saving job position failed", "err", serr.Error())
		return
	}
	s.lastSaveAt = time.Now()
	s.persistedOffset = pos.Offset // the durable resume point; a commit conflict rewinds here
}

// maybeCheckpoint records the resume position on the steady append path, throttled to at most
// one save per saveInterval so a busy log does not rewrite the position file on every poll. The
// first save of a run and any save once the interval has elapsed go through; the rest are
// skipped, so a crash re-applies at most one interval of the log (idempotent). checkpoint()
// itself stays unconditional and is used where a save must not be dropped: after a
// rotation/compaction reload and on a clean shutdown.
func (s *JobSync) maybeCheckpoint() {
	if s.saveInterval > 0 && !s.lastSaveAt.IsZero() && time.Since(s.lastSaveAt) < s.saveInterval {
		return
	}
	s.checkpoint()
}

// readAndApply reads entries from the current offset to EOF, applying them. It updates the
// prober so the next probe is relative to what was consumed. bounded stops the pass, at the first
// transaction boundary, once it has read passMaxBytes or run passMaxDur (s.passCut reports that).
func (s *JobSync) readAndApply(ctx context.Context, bounded bool) (err error) {
	s.passCut = false
	passStart, passFrom := nowFn(), s.parser.GetNextOffset()
	if s.parser.GetNextOffset() == 0 {
		// Reading from the start: the log's leading 107 sequence header is in this pass.
		s.captureLogMeta()
	}
	if oerr := s.parser.Open(); oerr != nil {
		return oerr
	}
	defer func() {
		// Record the identity of the fd we actually read, by fstat BEFORE Close -- so a compaction
		// that replaced the path during the read cannot bind this read's offset to the new file's
		// inode (the read->stat-by-path race that fabricated identity-less rows). The offset Close
		// finalizes below is relative to this same fd, so the (identity, offset) pair is atomic.
		if fi, ferr := s.parser.StatOpen(); ferr == nil {
			s.curID, s.haveID = identityFromInfo(fi), true
		}
		// Close finalizes the parser's next offset to the current file position; only after
		// it is the offset accurate to checkpoint.
		_ = s.parser.Close()
		if uerr := s.prober.Update(s.parser.GetFilename()); uerr != nil && err == nil {
			err = uerr
		}
		s.holdGeneration()
		if err == nil {
			if s.passCut {
				s.checkpoint()
			} else {
				s.maybeCheckpoint()
			}
		}
		s.publishStatus(err == nil)
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		entry, rerr := s.parser.ReadEntry()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return rerr
		}
		if aerr := s.applyEntry(entry); aerr != nil {
			return aerr
		}
		// Only between transactions: the offset a cut leaves is the resume point, and one inside
		// an explicit transaction would resume past its BeginTransaction.
		if bounded && !s.explicit && s.passBoundReached(passStart, passFrom) {
			s.passCut = true
			break
		}
	}
	// End of this read pass: commit any implicit (non-explicit-transaction) batches. An
	// explicit transaction with no EndTransaction yet stays open across polls.
	if !s.explicit {
		err = s.commitAll()
	}
	// The resume position is checkpointed exactly once, by the deferred cleanup above -- after
	// parser.Close() finalizes the offset (checkpoint's own precondition) and after this
	// commit. Checkpointing here too wrote jobs.pos twice per poll (and the pre-Close copy
	// carried a stale offset), so it was dropped.
	return err
}

// passBoundReached reports whether a pass that started at start, at offset from, has read
// passMaxBytes or run passMaxDur.
func (s *JobSync) passBoundReached(start time.Time, from int64) bool {
	if s.passMaxBytes > 0 && s.parser.CurrentOffset()-from >= s.passMaxBytes {
		return true
	}
	return s.passMaxDur > 0 && nowFn().Sub(start) >= s.passMaxDur
}

// applyEntry applies one log entry to the table its key routes to, managing the buffered
// per-table DB transactions.
func (s *JobSync) applyEntry(e *classadlog.LogEntry) error {
	switch e.OpType {
	case classadlog.OpBeginTransaction:
		s.quiet = false // a saved copy's compacted state ends at its first transaction
		// A commit of any implicit batch precedes an explicit transaction.
		if !s.explicit {
			if err := s.commitAll(); err != nil {
				return err
			}
		}
		s.explicit = true
		return nil
	case classadlog.OpEndTransaction:
		if s.explicit {
			return s.commitAll()
		}
		return nil
	case classadlog.OpLogHistoricalSequenceNumber:
		return nil
	}

	// Route the data op to the table its key namespace belongs to; drop keys we do not mirror
	// (the schedd header, cluster-private ads, OCU ads).
	table := s.tableFor(e.Key)
	if table == nil {
		return nil
	}
	tx := s.ensureTx(table)
	switch e.OpType {
	case classadlog.OpNewClassAd:
		ad := classad.New()
		// Stamp the storage key so the row is addressable by the REPL's default key attribute
		// (UPDATE/DELETE recover a row's key from this). Synced ads otherwise carry no "Key",
		// so `DELETE FROM jobs WHERE ...` could not target them.
		ad.InsertAttrString(KeyAttr, e.Key)
		if e.MyType != "" && e.MyType != "(unknown)" {
			ad.InsertAttrString("MyType", e.MyType)
		}
		if e.TargetType != "" && e.TargetType != "(unknown)" {
			ad.InsertAttrString("TargetType", e.TargetType)
		}
		if table == s.target {
			// A whole new ad: nothing in it is a change to anything, and from here on the
			// transaction hands back the ad it buffered rather than a copy, so the sampler must
			// not go on reading the row it was holding.
			s.metrics.resetPre(e.Key)
		}
		tx.NewClassAd(e.Key, ad)
		// Chain a proc ad to its parent cluster ad: inherit the cluster's attributes already
		// set (the proc's own, applied by later entries, win) and register it so a subsequent
		// cluster-ad edit fans out to it. Together these cover both on-disk orders -- cluster
		// attributes set before or after the proc's NewClassAd. The cluster ad lives in the
		// clusters table, so chaining reads it from there (durable across a restart).
		if parent, ok := clusterKeyOf(e.Key); ok {
			s.chainFromParent(tx, e.Key, parent)
			s.addChild(parent, e.Key)
		}
	case classadlog.OpDestroyClassAd:
		if table == s.target {
			s.metrics.resetPre(e.Key) // same reason as NewClassAd above
		}
		tx.DestroyClassAd(e.Key)
		if table == s.target {
			// The job left the queue: drop its resource-sample predecessor, so that cache tracks
			// running jobs rather than everything the tailer has ever seen. (forget also drops
			// the pre-image resetPre just cleared, which is why that one has to come first.)
			s.metrics.forget(e.Key)
		}
		if parent, ok := clusterKeyOf(e.Key); ok {
			if kids := s.children[parent]; kids != nil {
				delete(kids, e.Key)
			}
		} else {
			delete(s.children, e.Key) // a destroyed cluster ad drops its child set
		}
	case classadlog.OpSetAttribute:
		// Observe-only diagnostic: a SetAttribute on a key not present in the tailer's view will
		// fabricate an identity-less orphan (db.Txn.SetAttribute creates an empty ad on a Get miss).
		// A valid log always writes a key's NewClassAd before its SetAttributes, so this should be
		// ~0; a climbing count on a busy schedd (where reconcile is rare) localizes the orphan churn
		// to updates landing on keys the store cannot resolve. Behavior is unchanged (still applied).
		//
		// Has, not LookupClassAd: the question is presence, and LookupClassAd decodes the whole ad
		// to answer it -- which SetAttribute below then does AGAIN, so the first update to each key
		// in a transaction decoded a multi-KB job ad twice just to move this counter.
		if !tx.Has(e.Key) {
			s.mAbsentKey.Add(1)
		}
		if table == s.target && !s.quiet {
			// Resource sampling rides along with the writes we are already doing: note that this
			// job moved, and commitAll turns the noted set into one sample each.
			//
			// BEFORE the write, because note's whole job is to compare the incoming value against
			// the one the row holds, and after the write there is no longer one to compare to.
			// The shadow re-sends every whitelisted attribute on every flush, so most of these
			// writes set a value that is already there and are not observations at all.
			s.metrics.note(tx, e.Key, e.Name, e.Value)
		}
		if err := tx.SetAttribute(e.Key, e.Name, e.Value); err != nil {
			// A single bad value must not abort the whole sync; skip it. Two kinds reach here: a
			// value that does not parse, and one that parses but nests deeper than the store can
			// read back. Both are refused every time, so neither is retried.
			if errors.Is(err, db.ErrTooDeep) {
				s.mTooDeep.Add(1)
				s.log.Warn("job_queue.log: skipping attribute that nests too deeply to store",
					"key", e.Key, "attr", e.Name, "err", err.Error())
			} else {
				s.log.Warn("job_queue.log: skipping unparseable attribute",
					"key", e.Key, "attr", e.Name, "err", err.Error())
			}
		} else if kids := s.children[e.Key]; len(kids) > 0 {
			// Propagate a cluster-ad attribute to its chained proc rows in the jobs table (only
			// cluster ads ever have children).
			jtx := s.ensureTx(s.target)
			for child := range kids {
				if perr := jtx.SetAttribute(child, e.Name, e.Value); perr != nil {
					s.log.Warn("job_queue.log: skipping unparseable cluster attribute",
						"key", child, "attr", e.Name, "err", perr.Error())
				}
			}
		}
	case classadlog.OpDeleteAttribute:
		if !tx.Has(e.Key) {
			s.mAbsentKey.Add(1) // observe-only (DeleteAttribute on an absent key is a no-op, but same signal)
		}
		if table == s.target && !s.quiet {
			// A starter-sourced counter that an update omitted is DELETED from the job ad by
			// HTCondor (CopyAttribute), so a delete is a real observation, not an absence of one
			// -- but only when the attribute was there to delete. Before the write, for the same
			// reason as the SetAttribute above.
			s.metrics.noteDelete(tx, e.Key, e.Name)
		}
		tx.DeleteAttribute(e.Key, e.Name)
		if kids := s.children[e.Key]; len(kids) > 0 {
			jtx := s.ensureTx(s.target)
			for child := range kids {
				jtx.DeleteAttribute(child, e.Name)
			}
		}
	}
	return nil
}

// tableFor returns the mirror table a job_queue.log key belongs to, or nil for keys we do not
// mirror (OCU ads "C.-99"). The namespace is encoded in the "cluster.proc" key; see the is*Key
// classifiers.
func (s *JobSync) tableFor(key string) *db.DB {
	return routeTable(key, s.target, s.users, s.jobsets, s.clusters, s.header, s.clusterprivate)
}

// routeTable classifies a job_queue.log key and returns the table it flattens into, or nil for a
// dropped namespace. Shared by the incremental (applyEntry) and reconcile (reconciler) paths.
func routeTable(key string, jobs, users, jobsets, clusters, header, clusterprivate *db.DB) *db.DB {
	switch {
	case isJobKey(key):
		return jobs
	case isClusterKey(key):
		return clusters
	case isJobsetKey(key):
		return jobsets
	case isUserKey(key):
		return users
	case isHeaderKey(key):
		return header
	case isClusterPrivateKey(key):
		return clusterprivate
	default:
		return nil
	}
}

// addChild registers proc key child under its parent cluster ad key.
func (s *JobSync) addChild(parent, child string) {
	kids := s.children[parent]
	if kids == nil {
		kids = map[string]struct{}{}
		s.children[parent] = kids
	}
	kids[child] = struct{}{}
}

// parseJobKey splits a job_queue.log key "cluster.proc" into its two integer components. HTCondor
// may pad the cluster with a leading zero for namespace sorting (e.g. "01.-1"), which Atoi
// tolerates. ok is false for a key without a '.' or with a non-integer part.
func parseJobKey(key string) (cluster, proc int, ok bool) {
	dot := strings.IndexByte(key, '.')
	if dot < 0 {
		return 0, 0, false
	}
	c, err := strconv.Atoi(key[:dot])
	if err != nil {
		return 0, 0, false
	}
	p, err := strconv.Atoi(key[dot+1:])
	if err != nil {
		return 0, 0, false
	}
	return c, p, true
}

// isJobKey reports whether key names a real proc ad (cluster>0, proc>=0) -- the only keys that
// become rows in the jobs table. It is exactly clusterKeyOf's success condition.
func isJobKey(key string) bool {
	_, ok := clusterKeyOf(key)
	return ok
}

// isClusterKey reports whether key names a cluster ad (cluster>0, proc==-1): not a job row, but
// the holder of attributes shared by (and chained into) the cluster's procs.
func isClusterKey(key string) bool {
	c, p, ok := parseJobKey(key)
	return ok && c > 0 && p == -1
}

// isJobsetKey reports whether key names a jobset ad (cluster>0, proc==-100).
func isJobsetKey(key string) bool {
	c, p, ok := parseJobKey(key)
	return ok && c > 0 && p == -100
}

// isClusterPrivateKey reports whether key names a cluster-private ad (cluster>0, proc==-2, the
// schedd's CLUSTERPRIVATE_qkey2): the per-cluster private attributes, created alongside every
// cluster ad. Not a job row and not chained into procs; mirrored so a backup is complete.
func isClusterPrivateKey(key string) bool {
	c, p, ok := parseJobKey(key)
	return ok && c > 0 && p == -2
}

// LogMetaKey is the single logmeta record's storage key. It is deliberately not a valid
// "cluster.proc" ClassAd key so it can never collide with a mirrored ad.
const LogMetaKey = "sequence"

// LogSeqAttr and LogCreationTimeAttr hold the job_queue.log's LogHistoricalSequenceNumber
// (op 107) fields in the logmeta record, so a reconstruction re-emits the same sequence header.
const (
	LogSeqAttr          = "SequenceNumber"
	LogCreationTimeAttr = "CreationTimestamp"
)

// captureLogMeta reads the log's first record and, if it is a LogHistoricalSequenceNumber
// (op 107, "107 <seq> CreationTimestamp <birthdate>"), records the sequence number and creation
// timestamp in the logmeta table so a reconstruction reproduces the same header. The 107 carries
// no ClassAd key, so it is not part of the routed ad stream (nor the reconcile sweep); it is
// rewritten only when the schedd truncates the log -- which triggers a full reload here -- so
// capturing it on every read-from-start keeps it current. A log without a 107 leaves logmeta
// untouched (the writer then emits a fresh sequence).
func (s *JobSync) captureLogMeta() {
	seq, ts, ok := readLogSequence(s.parser.GetFilename(), s.seqBuf)
	if !ok {
		return
	}
	ad := classad.New()
	ad.InsertAttrString(KeyAttr, LogMetaKey)
	ad.InsertAttr(LogSeqAttr, seq)
	ad.InsertAttr(LogCreationTimeAttr, ts)
	if cur, ok := s.logmeta.LookupClassAd(LogMetaKey); ok && cur.Equal(ad) {
		return // unchanged; avoid a needless write/watch event
	}
	tx := s.logmeta.Begin()
	tx.NewClassAd(LogMetaKey, ad)
	if err := tx.Commit(); err != nil {
		s.log.Warn("scheddsync: recording log sequence number failed", "err", err.Error())
	}
}

// readLogSequence opens filename and returns the sequence number and creation timestamp from its
// leading LogHistoricalSequenceNumber record ("107 <seq> CreationTimestamp <birthdate>"). ok is
// false if the file cannot be read or its first real record is not a valid 107.
func readLogSequence(filename string, buf []byte) (seq, ts int64, ok bool) {
	f, err := os.Open(filename)
	if err != nil {
		return 0, 0, false
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(buf, 1<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue // skip blanks and comments, as the parser does
		}
		fields := strings.Fields(line)
		// "107 <seq> CreationTimestamp <birthdate>": fields[2] is the label, which we ignore.
		if len(fields) >= 4 && fields[0] == "107" {
			s, err1 := strconv.ParseInt(fields[1], 10, 64)
			t, err2 := strconv.ParseInt(fields[3], 10, 64)
			if err1 == nil && err2 == nil {
				return s, t, true
			}
		}
		return 0, 0, false // first real record is not a usable 107
	}
	return 0, 0, false
}

// isUserKey reports whether key names a user/owner/project record (cluster==0, proc>0).
func isUserKey(key string) bool {
	c, p, ok := parseJobKey(key)
	return ok && c == 0 && p > 0
}

// isHeaderKey reports whether key names the single schedd header ad ("0.0", cluster==0,
// proc==0) -- the queue-metadata ad (NextClusterNum, ...). Stored so a job_queue.log
// reconstruction can restore the schedd's counters; not a job row.
func isHeaderKey(key string) bool {
	c, p, ok := parseJobKey(key)
	return ok && c == 0 && p == 0
}

// formatUnapplied renders the refused keys with the reason for each, falling back to the bare
// keys if the reasons did not come through (an older classad, or a path that does not set them).
func formatUnapplied(e *db.UnappliedError) []string {
	if len(e.Reasons) != len(e.Keys) {
		return e.Keys
	}
	out := make([]string, len(e.Keys))
	for i, k := range e.Keys {
		out[i] = k + " (" + e.Reasons[i] + ")"
	}
	return out
}

// reconcileUnappliedSample bounds how many dropped keys a reload names in its warning. The
// point is to make the failure identifiable, not to reproduce the whole list in the log.
const reconcileUnappliedSample = 20

// clusterKeyOf returns the parent cluster ad key for a proc ad key of the form "C.P"
// (ProcId >= 0), following HTCondor's job_queue.log convention where cluster C's ad is
// keyed "0C.-1". It returns ("", false) for anything that is not a real proc ad: cluster
// ads ("0C.-1"), jobset ads ("C.-100"), and the schedd header/user namespace (cluster 0).
func clusterKeyOf(key string) (string, bool) {
	cluster, proc, ok := parseJobKey(key)
	if !ok || cluster <= 0 || proc < 0 {
		return "", false
	}
	// The on-disk cluster ad key keeps the raw cluster substring prefixed with "0" (parsing the
	// int would drop any leading zero), so build it from the substring, not the parsed int.
	dot := strings.IndexByte(key, '.')
	return "0" + key[:dot] + ".-1", true
}

// chainFromParent copies the parent cluster ad's attributes onto the proc ad, so the materialized
// proc row carries its cluster's attributes. The parent lives in the clusters table; reading it
// through that table's open transaction sees both cluster ads written earlier in this pass and
// ones committed by a prior pass (so a proc that materializes into a pre-existing cluster after a
// resume still chains). A no-op when the parent has nothing the proc lacks.
func (s *JobSync) chainFromParent(jobsTx *db.Txn, procKey, parentKey string) {
	parent, ok := s.ensureTx(s.clusters).LookupClassAd(parentKey)
	if !ok {
		return
	}
	proc, ok := jobsTx.LookupClassAd(procKey)
	if !ok {
		return
	}
	if chainAttrsInto(proc, parent) {
		s.stripTooDeepLogged(procKey, proc)
		jobsTx.NewClassAd(procKey, proc)
	}
}

// parseLogValue parses a job_queue.log SetAttribute value the way db.Txn.SetAttribute does on the
// incremental path: as old ClassAd syntax, which is what the log holds, refused with db.ErrTooDeep
// when it nests deeper than the store can hold. The new-syntax parser reads a backslash in a string
// as an escape, so "host\.example" would be stored as "host.example" -- a different value from the
// one the tailer stores for the same line. Every path that builds an ad from the log uses this.
func parseLogValue(name, value string) (*classad.Expr, error) {
	expr, err := classad.ParseExprOld(value)
	if err != nil {
		return nil, err
	}
	if err := wire.CheckExprDepth(name, expr.AST()); err != nil {
		return nil, err
	}
	return expr, nil
}

// stripTooDeep deletes from ad every attribute whose value nests deeper than the store can hold
// (wire.MaxDepth) and returns their names. A whole-ad write carrying even one such value is
// refused outright at Commit -- the key keeps its previous row and every other attribute of the
// write is lost -- whereas without it the rest of the job lands. Each attribute is measured on its
// own, the way the store measures it, so every offender is found in one pass.
func stripTooDeep(ad *classad.ClassAd) []string {
	var names []string
	for _, a := range ad.AST().Attributes {
		if wire.CheckExprDepth(a.Name, a.Value) != nil {
			names = append(names, a.Name)
		}
	}
	for _, n := range names {
		ad.Delete(n)
	}
	return names
}

// stripTooDeepLogged is stripTooDeep for a whole-ad write the tailer builds by merging rows it
// already holds (proc-to-cluster chaining). Every value there passed the store's own check on the
// way in, so this finds nothing unless a row predates that check; it is here so such a row costs
// the one attribute rather than the job.
func (s *JobSync) stripTooDeepLogged(key string, ad *classad.ClassAd) {
	if names := stripTooDeep(ad); len(names) > 0 {
		s.mTooDeep.Add(int64(len(names)))
		s.log.Warn("scheddsync: skipping attributes that nest too deeply to store",
			"key", key, "attrs", names)
	}
}

// chainAttrsInto copies every attribute of parent that dst does not already define into dst,
// reporting whether anything was added. dst's own attributes win (HTCondor chaining, where a
// proc ad overrides its cluster ad).
func chainAttrsInto(dst, parent *classad.ClassAd) bool {
	changed := false
	for _, name := range parent.GetAttributes() {
		if _, has := dst.Lookup(name); has {
			continue
		}
		if e, ok := parent.Lookup(name); ok {
			dst.InsertExpr(name, e)
			changed = true
		}
	}
	return changed
}

// ensureTx returns the open transaction for table, starting one if none is open for it. When no
// explicit schedd transaction is in progress the txn batches ops written outside a transaction
// (committed at the end of the read pass); inside an explicit transaction it commits at
// EndTransaction.
func (s *JobSync) ensureTx(table *db.DB) *db.Txn {
	tx := s.txs[table]
	if tx == nil {
		tx = table.Begin()
		s.txs[table] = tx
	}
	return tx
}

// commitAll commits every open per-table transaction (the tables are independent, so order does
// not matter) and clears the set. It returns one commit error, if any, by kind rather than by
// the map's order: a ConflictError first, since the pass must rewind and re-read whatever the
// other tables reported; then any other error; and a db.UnappliedError only when that is all
// there is, since the caller takes it as progress and ends a conflict streak. It records the commit
// wall time (mCommitNanos) and WARNs on a commit slower than slowCommitThreshold, so a DB-side
// stall behind a commit is visible in the log at the moment it happens.
func (s *JobSync) commitAll() error {
	n := len(s.txs)
	// Collect resource samples BEFORE committing: the open jobs transaction is where the merged,
	// post-update row can be read, and reading it here rather than after the commit means a
	// transaction that fails to commit leaves no sample for state that never landed.
	var samples []*classad.ClassAd
	var prevUpdates []prevUpdate
	if s.metrics != nil {
		if jtx := s.txs[s.target]; jtx != nil {
			samples, prevUpdates = s.metrics.collect(jtx, s.curSeq)
		} else {
			s.metrics.discard()
		}
	}
	start := nowFn()
	var conflictErr, otherErr, unappliedErr error
	for table, tx := range s.txs {
		err := tx.Commit()
		if tableCommitHook != nil {
			err = tableCommitHook(table, err)
		}
		var conflict *db.ConflictError
		var unapplied *db.UnappliedError
		switch {
		case err == nil:
		case errors.As(err, &conflict):
			if conflictErr == nil {
				conflictErr = err
			}
		case errors.As(err, &unapplied):
			if unappliedErr == nil {
				unappliedErr = err
			}
		default:
			if otherErr == nil {
				otherErr = err
			}
		}
	}
	firstErr := conflictErr
	if firstErr == nil {
		firstErr = otherErr
	}
	if firstErr == nil {
		firstErr = unappliedErr
	}
	// The samples follow the WRITES, not the error. db.UnappliedError means the transaction
	// committed and a few keys could not be composed -- "a caller should record these and make
	// progress rather than retry", which is exactly what Poll does: it advances and checkpoints
	// past them. Treating it as a failed commit threw away every sample in a batch that had
	// landed, for good, since the offset moved on; on one production mirror that path fired 1,239
	// times. A ConflictError is the opposite -- nothing landed, the pass rewinds and re-reads --
	// so its samples and cache updates are correctly dropped.
	if commitErrorHook != nil {
		firstErr = commitErrorHook(firstErr, len(samples))
	}
	var unapplied *db.UnappliedError
	if firstErr == nil || errors.As(firstErr, &unapplied) {
		// CurrentOffset, not GetNextOffset: the latter only folds in the bytes consumed at Close,
		// so mid-pass it reports where the PASS began and every commit in it would share one
		// position. This is the byte just past the entry that closed the transaction.
		s.metrics.flush(samples, logPos{Seq: s.curSeq, Offset: s.parser.CurrentOffset(), TS: s.curTS})
		s.metrics.commitPending(prevUpdates)
	}
	s.txs = map[*db.DB]*db.Txn{}
	s.explicit = false
	if n > 0 {
		took := nowFn().Sub(start)
		s.mCommitNanos.Add(int64(took))
		if took >= slowCommitThreshold {
			s.log.Warn("scheddsync: slow job commit",
				"seconds", took.Seconds(), "tables", n, "offset", s.parser.GetNextOffset())
		}
	}
	return firstErr
}

func (s *JobSync) abort() {
	// Nothing was written, so nothing was observed: drop the noted set rather than carrying it
	// into the next pass, where a key touched only by the abandoned pass would be sampled against
	// a row that never changed.
	//
	// This is NOT what keeps a reconcile reload from emitting a duplicate sample per running job
	// -- that falls out of structure: the reconciler writes through its own batched transactions
	// and never calls commitAll, which is the only place samples are taken.
	s.metrics.discard()
	for _, tx := range s.txs {
		tx.Abort()
	}
	s.txs = map[*db.DB]*db.Txn{}
	s.explicit = false
}
