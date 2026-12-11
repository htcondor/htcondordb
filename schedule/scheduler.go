package schedule

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/repl"
)

// Runner executes one schedule's statement and reports the rows it wrote. st is the statement
// freshly parsed from def.Statement and checked (see checkStored); a runner executes st, never
// the text.
type Runner func(ctx context.Context, def Definition, st *repl.Statement) (int, error)

// Config is what a Scheduler needs from the daemon.
type Config struct {
	// Catalog holds the schedule table and the tables the schedules read and write.
	Catalog *db.Catalog
	// Owned reports whether an in-process writer owns a table, which a schedule must not
	// write. Nil owns nothing.
	Owned func(table string) bool
	// Run executes a statement. Required.
	Run Runner
	// Active reports whether this node runs schedules: one whose writes are accepted under
	// the HA mode. Nil means always (standalone).
	Active func() bool
	// Now is the clock a run's finish is read from. Nil means time.Now. The start of a run is
	// the instant Tick was given.
	Now func() time.Time
	// Logger receives one line per run. Nil discards.
	Logger *slog.Logger
	// Claim takes ownership of the schedules table, when a table that was not adoptable at
	// start-up has since been dropped or emptied. Nil: nothing to claim.
	Claim func() error
	// Trust holds the token of the MetaTable record this daemon trusts (see TrustStore). Nil
	// keeps it in memory, which suits an in-memory catalog; a persistent catalog needs a store
	// under its directory, or every restart would find its own record untrusted.
	Trust *TrustStore
}

// Scheduler keeps the schedules and starts their runs.
//
// It is driven by Tick, which the daemon calls on a short cadence with the wall clock and a
// test calls with whatever instant it wants. Due-ness is decided against the instant given,
// never against a clock read inside, so interval logic is testable without waiting.
//
//   - A schedule is due when it has never run, or when Every has passed since its last start.
//     Missed intervals collapse: a daemon down for three intervals runs once when it comes back,
//     which is complete because the statement converges.
//   - A schedule due while its previous run is still going is skipped and the skip counted;
//     the next attempt is one interval later.
//   - On a node that is not Active nothing runs and nothing is counted. A node that becomes
//     Active reloads the definitions and status from the table, which is how a promoted
//     follower picks up what the old leader was doing.
//   - A run interrupted by shutdown or failover (stored LastStart after LastFinish) is due at
//     once when the schedules are next loaded, and is not counted as a failure. A failed run is
//     retried sooner than a full interval, after a backoff that doubles from retryBase up to
//     the interval.
//   - A cancelled run (DROP, or this node stepping down) may still be writing: the server-side
//     INSERT ... SELECT does not stop mid-way. Until its goroutine returns, its target is busy:
//     no run starts on it and CREATE SCHEDULE refuses it.
type Scheduler struct {
	cfg Config
	log *slog.Logger

	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup // runs
	loopDone chan struct{}  // closed when the Start loop returns; nil if never started

	mu      sync.Mutex
	loaded  bool
	entries map[string]*entry // by row key, which is Key(name) for every row Create writes
	// disabled, when set, is why this daemon runs no schedules at all: the table named
	// schedules is not one this scheduler wrote, or another writer holds it.
	disabled string
	// foreign, when set, is why the existing schedules table is not the scheduler's (see
	// Adoptable). Unlike disabled it is looked at again by CREATE and DROP.
	foreign string
	// closed is set by Close; after it nothing starts and nothing is written.
	closed bool
	// busy counts the runs executing per target (by Key), whatever entry started them.
	busy map[string]int
	// settled holds the start of runs that finished after this node stopped running schedules,
	// by row key, until the next load reads them.
	settled map[string]time.Time
}

// retryBase is the first retry delay after a failed run.
const retryBase = time.Minute

// ErrClosed is returned by Create and Drop after Close.
var ErrClosed = fmt.Errorf("the scheduler is shutting down")

// entry is one schedule's live state.
type entry struct {
	key string // its row's key
	// broken is why the stored row will not be run (see checkStored); empty on a usable one.
	// A broken entry is listed and can be dropped, and holds its name and target. brokenClass
	// is the class of that reason (UnusableClasses).
	broken      string
	brokenClass string
	def         Definition
	status      Status
	nextDue     time.Time // zero: due now
	running     bool
	cancel      context.CancelFunc
	// failStreak counts consecutive failed runs, for the retry backoff.
	failStreak int
}

// New builds a scheduler. Close it to stop its runs.
func New(cfg Config) *Scheduler {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if cfg.Trust == nil {
		cfg.Trust = NewTrustStore("")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Scheduler{cfg: cfg, log: log, ctx: ctx, cancel: cancel, entries: map[string]*entry{},
		busy: map[string]int{}, settled: map[string]time.Time{}}
}

func (s *Scheduler) now() time.Time {
	if s.cfg.Now != nil {
		return s.cfg.Now()
	}
	return time.Now()
}

func (s *Scheduler) active() bool { return s.cfg.Active == nil || s.cfg.Active() }

// Active reports whether this node runs schedules.
func (s *Scheduler) Active() bool { return s.active() }

// Disable stops this scheduler for good, for the reason given: Create and Drop report it, and
// Tick runs nothing. The daemon calls it when it cannot own the schedules table.
func (s *Scheduler) Disable(reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disabled = reason
	s.entries = map[string]*entry{}
	s.loaded = true
	s.log.Warn("schedules are disabled", "reason", reason)
}

// MetaTable holds the scheduler's own record that it created the schedules table (row
// metaKey). It is a separate table, owned by the daemon from start-up whatever state the
// schedules table is in, so no session can write the record -- unlike anything inside a
// schedules table that may have begun life as a client's. It replicates like any other table,
// so a promoted follower adopts what its leader created. The record is trusted only when its
// AttrToken matches the daemon's TrustStore, which covers a MetaTable a client created before
// the daemon owned the name.
const MetaTable = "schedule_meta"

const metaKey = "schedules"

// ReplicationOrder is the order a follower must replicate the scheduler's tables in: MetaTable
// caught up before the schedules table starts. Otherwise a follower promoted between the two
// would hold schedules rows with no record that the scheduler created them, and refuse them.
func ReplicationOrder() map[string][]string {
	return map[string][]string{repl.ScheduleTable: {MetaTable}}
}

// ReplicationReplay lists the tables a follower re-reads from the start in every replication
// session (leaderfollower.ReplicatorConfig.Replay), so the upsert hook sees MetaTable's record
// even when it arrived before the follower ran a build with the hook.
func ReplicationReplay() []string { return []string{MetaTable} }

// Adoptable reports why the existing table named schedules is not one this scheduler may take
// over, or "" when it may: the table does not exist, MetaTable holds a record of the scheduler
// creating it that the TrustStore vouches for, or it holds no rows. A table someone else created
// and filled is left to them -- its rows are not run, whatever they contain.
func (s *Scheduler) Adoptable() string {
	_, reason := s.AdoptionState()
	return reason
}

// The classes of reason a schedules table is not adopted (AdoptionState).
const (
	// NotAdoptedForeign: no record in MetaTable; the table is someone else's.
	NotAdoptedForeign = "foreign"
	// NotAdoptedNoToken: a record written before records carried a token (v0.33, v0.34).
	NotAdoptedNoToken = "no_token"
	// NotAdoptedTrustFile: the record has a token, and the daemon's trust file is missing,
	// unreadable or holds no token.
	NotAdoptedTrustFile = "trust_file"
	// NotAdoptedMismatch: the record's token is not the one the trust file holds.
	NotAdoptedMismatch = "mismatch"
)

// NotAdoptedClasses lists every class AdoptionState reports.
func NotAdoptedClasses() []string {
	return []string{NotAdoptedForeign, NotAdoptedNoToken, NotAdoptedTrustFile, NotAdoptedMismatch}
}

// AdoptionState is Adoptable with the class of its reason (NotAdoptedClasses); both are empty
// when the table may be adopted.
func (s *Scheduler) AdoptionState() (class, reason string) {
	tbl, ok := s.cfg.Catalog.Table(repl.ScheduleTable)
	if !ok {
		return "", ""
	}
	rec, haveRec := s.metaRecord()
	if haveRec && s.cfg.Trust.Trusts(rec) {
		return "", ""
	}
	empty := true
	for _, key := range tbl.Keys() {
		if !db.IsSystemKey(key) {
			empty = false
			break
		}
	}
	if empty {
		return "", ""
	}
	if !haveRec {
		return NotAdoptedForeign, fmt.Sprintf("a table named %s already exists and holds rows this scheduler did not "+
			"write; drop or rename that table, then retry", repl.ScheduleTable)
	}
	const adopt = "inspect its rows (SELECT * FROM " + repl.ScheduleTable + "); if they are this daemon's " +
		"schedules, ADOPT SCHEDULES keeps them"
	tok, _ := rec.EvaluateAttrString(AttrToken)
	switch {
	case tok == "":
		return NotAdoptedNoToken, fmt.Sprintf("the %s record of the %s table carries no adoption token "+
			"(it was written by v0.33 or v0.34, or not by this daemon), so its schedules are not run; %s",
			MetaTable, repl.ScheduleTable, adopt)
	case s.cfg.Trust.Problem() != "":
		return NotAdoptedTrustFile, fmt.Sprintf("the daemon's record of which %s it trusts is unusable (%s), "+
			"so the %s table's schedules are not run; %s", MetaTable, s.cfg.Trust.Problem(), repl.ScheduleTable, adopt)
	default:
		where := "the daemon's trust store"
		if p := s.cfg.Trust.Path(); p != "" {
			where = p
		}
		return NotAdoptedMismatch, fmt.Sprintf("the %s record's adoption token does not match %s, so the %s "+
			"table's schedules are not run; %s", MetaTable, where, repl.ScheduleTable, adopt)
	}
}

// HasMetaRecord reports whether MetaTable holds a record of a schedules table, trusted or not.
// The daemon keeps the schedules table claimed while one does, so no session can change the rows
// an administrator is deciding whether to adopt.
func (s *Scheduler) HasMetaRecord() bool {
	_, ok := s.metaRecord()
	return ok
}

func (s *Scheduler) metaRecord() (*classad.ClassAd, bool) {
	meta, ok := s.cfg.Catalog.Table(MetaTable)
	if !ok {
		return nil, false
	}
	return meta.LookupClassAd(metaKey)
}

// Adopt takes the existing schedules table as this scheduler's, whatever its MetaTable record
// says, and loads its rows -- definitions and status as they stand, with no restart. It is the
// administrator's decision, for a table the scheduler will not adopt on its own: one recorded by
// a release before records carried a token, or one whose record the daemon's trust file no
// longer matches. Every row is still checked before it runs (see checkStored).
func (s *Scheduler) Adopt(who string) (string, error) {
	if !s.active() {
		return "", ErrNotActive
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(); err != nil {
		return "", err
	}
	if _, ok := s.cfg.Catalog.Table(repl.ScheduleTable); !ok {
		return "", fmt.Errorf("there is no %s table to adopt", repl.ScheduleTable)
	}
	class, _ := s.AdoptionState()
	switch {
	case class == "" && s.foreign == "":
		return fmt.Sprintf("ADOPT SCHEDULES: the %s table is already this scheduler's", repl.ScheduleTable), nil
	case class == NotAdoptedForeign:
		// No record of the scheduler ever writing it, and unclaimed until now: any session could
		// have written its rows. It is not adopted; dropping or emptying it frees the name.
		return "", fmt.Errorf("the %s table was not created by a scheduler (%s holds no record of it) and is "+
			"writable by any session, so it cannot be adopted; drop or rename it, or empty it, and CREATE "+
			"SCHEDULE takes the name", repl.ScheduleTable, MetaTable)
	}
	if s.cfg.Claim != nil {
		if err := s.cfg.Claim(); err != nil {
			return "", fmt.Errorf("claiming the %s table: %w", repl.ScheduleTable, err)
		}
	}
	meta, err := s.cfg.Catalog.CreateTable(MetaTable)
	if err != nil {
		return "", fmt.Errorf("opening %s: %w", MetaTable, err)
	}
	if err := stampMeta(meta, s.cfg.Trust, s.now()); err != nil {
		return "", err
	}
	s.foreign = ""
	s.loaded = false
	s.loadLocked()
	// Nothing runs at the moment of adoption: each adopted schedule's next run is one interval
	// later, so an administrator who adopts in order to inspect or drop rows has that interval to
	// do it in.
	now := s.now()
	unusable := 0
	for _, e := range s.entries {
		if e.broken != "" {
			unusable++
			continue
		}
		if due := now.Add(e.def.Every); e.nextDue.Before(due) {
			e.nextDue = due
		}
	}
	s.log.Info("schedules adopted", "by", who, "schedules", len(s.entries), "unusable", unusable)
	return fmt.Sprintf("ADOPT SCHEDULES: %d schedule(s) in %s are now this scheduler's (%d unusable; "+
		"they keep their definitions and status, and each runs next one interval from now)",
		len(s.entries), repl.ScheduleTable, unusable), nil
}

// stampMeta writes the MetaTable record with a fresh token, keeping the creation time of a record
// already there, and makes the trust store hold that token. The store is written first, so a
// failure between the two leaves a record the store does not vouch for, never the reverse.
func stampMeta(meta *db.DB, trust *TrustStore, now time.Time) error {
	tok, err := newToken()
	if err != nil {
		return err
	}
	if err := trust.Set(tok); err != nil {
		return fmt.Errorf("recording the %s token: %w", MetaTable, err)
	}
	created := now
	if prev, ok := meta.LookupClassAd(metaKey); ok {
		if t := getTime(prev, AttrCreatedAt); !t.IsZero() {
			created = t
		}
	}
	m := classad.New()
	m.InsertAttr(AttrFormat, rowFormat)
	m.InsertAttrString("Table", repl.ScheduleTable)
	m.InsertAttrString(AttrToken, tok)
	putTime(m, AttrCreatedAt, created)
	tx := meta.Begin()
	tx.NewClassAd(metaKey, m)
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("recording the %s table in %s: %w", repl.ScheduleTable, MetaTable, err)
	}
	return nil
}

// ErrNotActive is returned by Create and Drop on a node that does not run schedules.
var ErrNotActive = fmt.Errorf("this node does not accept writes (a follower, or not the raft leader); " +
	"create and drop schedules on the leader")

// Create validates and stores a schedule. It runs at the next Tick.
func (s *Scheduler) Create(req Request, who string) (string, error) {
	if !s.active() {
		return "", ErrNotActive
	}
	s.mu.Lock()
	err := s.usableLocked()
	if err == nil {
		err = s.recheckForeignLocked()
	}
	s.mu.Unlock()
	if err != nil {
		return "", err
	}
	now := s.now()
	def, warn, err := s.define(req, who, now)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(); err != nil {
		return "", err
	}
	if e := s.findLocked(def.Name); e != nil {
		return "", fmt.Errorf("schedule %s already exists (DROP SCHEDULE %s first to change it)",
			e.def.Name, e.def.Name)
	}
	// One schedule owns one target. A rerun replaces whole rows, so two schedules writing one
	// table would each erase the columns the other wrote.
	for _, e := range s.entries {
		if equalFold(e.def.Target, def.Target) {
			return "", fmt.Errorf("schedule %s already writes %s; one schedule owns a target table, because a "+
				"rerun replaces whole rows and two schedules would overwrite each other's columns",
				e.def.Name, e.def.Target)
		}
	}
	if s.busy[Key(def.Target)] > 0 {
		return "", fmt.Errorf("a cancelled run on %s is still finishing; it does not stop mid-write, so "+
			"a new schedule on that table waits for it -- try again shortly", def.Target)
	}
	e := &entry{key: Key(def.Name), def: def}
	if err := s.persistLocked(e); err != nil {
		return "", fmt.Errorf("storing schedule %s: %w", def.Name, err)
	}
	s.entries[e.key] = e
	s.log.Info("schedule created", "name", def.Name, "every", def.EveryText, "target", def.Target,
		"source", def.Source, "by", who)
	note := fmt.Sprintf("CREATE SCHEDULE %s EVERY '%s' (writes %s from %s; first run within a few seconds)",
		def.Name, def.EveryText, def.Target, def.Source)
	if warn != "" {
		note += "\n" + warn
	}
	return note, nil
}

// Drop removes a schedule, cancelling its run if one is going. Rows it already wrote stay.
func (s *Scheduler) Drop(name string) (string, error) {
	if !s.active() {
		return "", ErrNotActive
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usableLocked(); err != nil {
		return "", err
	}
	if err := s.recheckForeignLocked(); err != nil {
		if class, _ := s.AdoptionState(); class != "" && class != NotAdoptedForeign {
			return s.dropHeldLocked(name)
		}
		return "", err
	}
	e := s.findLocked(name)
	if e == nil {
		return "", fmt.Errorf("no such schedule: %s", name)
	}
	tbl, err := s.tableLocked()
	if err != nil {
		return "", err
	}
	tx := tbl.Begin()
	tx.DestroyClassAd(e.key)
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("removing schedule %s: %w", name, err)
	}
	delete(s.entries, e.key)
	note := fmt.Sprintf("DROP SCHEDULE %s (the rows it wrote to %s stay)", e.def.Name, e.def.Target)
	if e.running {
		e.cancel()
		note += "; its run in progress cannot be stopped mid-write, so the server finishes it unrecorded and " +
			e.def.Target + " stays held until it has"
	}
	s.log.Info("schedule dropped", "name", e.def.Name)
	return note, nil
}

// dropHeldLocked removes a row from a schedules table that is held (recorded in MetaTable, not
// trusted) without adopting the table, so an administrator can discard rows before ADOPT
// SCHEDULES, or instead of it. Rows are matched by name, as DROP SCHEDULE matches; a table the
// scheduler did not keep may hold several rows of one name, and all of them are removed.
func (s *Scheduler) dropHeldLocked(name string) (string, error) {
	tbl, ok := s.cfg.Catalog.Table(repl.ScheduleTable)
	if !ok {
		return "", fmt.Errorf("no such schedule: %s", name)
	}
	var keys []string
	for _, k := range tbl.Keys() {
		if db.IsSystemKey(k) {
			continue
		}
		a, ok := tbl.LookupClassAd(k)
		if !ok {
			continue
		}
		n, _ := a.EvaluateAttrString(AttrName)
		if n == "" {
			n = k
		}
		if equalFold(n, name) {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return "", fmt.Errorf("no such schedule: %s", name)
	}
	tx := tbl.Begin()
	for _, k := range keys {
		tx.DestroyClassAd(k)
	}
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("removing schedule %s: %w", name, err)
	}
	s.log.Info("schedule dropped from the held schedules table", "name", name, "rows", len(keys))
	rows := "its row"
	if len(keys) > 1 {
		rows = fmt.Sprintf("its %d rows", len(keys))
	}
	return fmt.Sprintf("DROP SCHEDULE %s (%s removed from the %s table, which is still not adopted; "+
		"it never ran here)", name, rows, repl.ScheduleTable), nil
}

// Tick starts every schedule due at now.
func (s *Scheduler) Tick(now time.Time) {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return
	}
	if !s.active() {
		s.deactivate()
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.usableLocked() != nil {
		return
	}
	s.tickLocked(now)
}

func (s *Scheduler) tickLocked(now time.Time) {
	for _, key := range s.sortedKeysLocked() {
		e := s.entries[key]
		if e.broken != "" || (!e.nextDue.IsZero() && now.Before(e.nextDue)) {
			continue
		}
		if !e.running && s.busy[Key(e.def.Target)] > 0 {
			continue // a cancelled run on this target is still finishing
		}
		if e.running {
			e.status.Skips++
			e.nextDue = now.Add(e.def.Every)
			s.log.Warn("schedule skipped: its previous run is still going", "name", e.def.Name,
				"started", e.status.LastStart, "skips", e.status.Skips)
			s.persistOrLogLocked(e)
			continue
		}
		s.startLocked(e, now)
	}
}

// startLocked begins a run of e at now.
//
// The row is checked again first. A statement that no longer passes checkStored marks the
// schedule unusable. A target that no longer passes checkTarget (dropped, its key changed, now
// owned by a writer in the daemon) fails this run without executing anything, and the next
// interval checks again.
func (s *Scheduler) startLocked(e *entry, now time.Time) {
	st, names, err := checkStored(e.def)
	if err != nil {
		s.markBrokenLocked(e, err)
		return
	}
	e.status.LastStart = now
	e.status.Runs++
	e.nextDue = now.Add(e.def.Every)
	refuse := func(err error) {
		e.status.LastFinish = now
		e.status.LastDuration = 0
		e.status.Failures++
		e.status.LastError = err.Error()
		s.log.Error("schedule run refused", "name", e.def.Name, "err", err.Error())
		s.persistOrLogLocked(e)
	}
	if err := s.checkTarget(st.Table, names); err != nil {
		refuse(err)
		return
	}
	// Retention is checked again from the source's current configuration: it may have been
	// shortened since CREATE. A window that now clearly reaches past it is refused, as CREATE
	// would refuse it; one that cannot be shown safe runs, with the warning kept in the row.
	warn, err := s.checkRetention(st.Source.Table, st.Source.Where)
	if err != nil {
		e.status.RetentionWarning, e.status.RetentionExceeded = err.Error(), true
		refuse(fmt.Errorf("refused: %w", err))
		return
	}
	warn = strings.TrimPrefix(warn, "warning: ")
	if warn != "" && warn != e.status.RetentionWarning {
		s.log.Warn("schedule window cannot be shown to stay within the source's retention",
			"name", e.def.Name, "warning", warn)
	}
	e.status.RetentionWarning, e.status.RetentionExceeded = warn, false
	e.running = true
	e.status.InProgress = true
	s.persistOrLogLocked(e)

	runCtx, cancel := context.WithCancel(s.ctx)
	ctx := WithShutdown(runCtx, s.ctx)
	e.cancel = cancel
	def := e.def
	target := Key(def.Target)
	s.busy[target]++
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		rows, err := s.cfg.Run(ctx, def, st)
		// s.ctx is read as well as ctx: cancelling s.ctx closes its Done before it cancels
		// runCtx, so a runner that returned on the shutdown context can get here while ctx
		// still reports no error.
		s.finish(e, target, now, rows, err, ctx.Err() != nil || s.ctx.Err() != nil)
	}()
}

// finish records a run's outcome. A run whose schedule was dropped, or reloaded from the table
// after this node stopped and resumed running schedules, records nothing. A run Close cut short
// before it reached the server records only Resume, so the next load retries it at once and
// counts no failure; one that reached the server ran to the end and is recorded as usual.
func (s *Scheduler) finish(e *entry, target string, start time.Time, rows int, err error, cancelled bool) {
	end := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy[target]--; s.busy[target] <= 0 {
		delete(s.busy, target)
	}
	e.running = false
	e.cancel = nil
	if s.entries[e.key] != e {
		s.settleOrphanLocked(e, start)
		return
	}
	e.status.InProgress = false
	if s.closed && err != nil && cancelled {
		e.status.Resume = true
		s.persistOrLogLocked(e)
		return
	}
	e.status.Crashes = 0
	e.status.LastFinish = end
	e.status.LastDuration = end.Sub(start)
	if err != nil {
		e.status.Failures++
		e.status.LastError = err.Error()
		e.failStreak++
		if retry := end.Add(retryDelay(e.failStreak, e.def.Every)); retry.Before(e.nextDue) {
			e.nextDue = retry
		}
		s.log.Error("schedule run failed", "name", e.def.Name, "target", e.def.Target,
			"duration", e.status.LastDuration, "retry_at", e.nextDue, "err", err.Error())
	} else {
		e.failStreak = 0
		e.status.LastSuccess = end
		// Truncated to the second, the precision the row stores, so the value read back after
		// a restart is the value reported now -- and rounding down keeps the guarantee.
		e.status.CoveredThrough = start.Truncate(time.Second)
		e.status.LastRows = int64(rows)
		e.status.LastError = ""
		s.log.Info("schedule run finished", "name", e.def.Name, "target", e.def.Target,
			"rows", rows, "duration", e.status.LastDuration)
	}
	s.persistOrLogLocked(e)
}

// settleOrphanLocked remembers that a run whose entry was discarded while it ran -- the node
// stepped down -- did finish. A node that stepped down must not write, so its row still says
// RunInProgress; when this node next loads the schedules, the remembered finish keeps that from
// being read as a run the daemon died during (see dueAfterLoad). A dropped schedule has no row.
func (s *Scheduler) settleOrphanLocked(e *entry, start time.Time) {
	if cur, reloaded := s.entries[e.key]; reloaded && cur != e {
		return // reloaded already; the load has judged the row
	}
	s.settled[e.key] = start
}

// retryDelay is how long after the streak-th consecutive failure the next attempt comes:
// retryBase doubling per failure, never more than the interval.
func retryDelay(streak int, every time.Duration) time.Duration {
	d := retryBase
	for i := 1; i < streak && d < every; i++ {
		d *= 2
	}
	return min(d, every)
}

// deactivate forgets the live state on a node that has stopped running schedules, cancelling
// any run still going. The table keeps the definitions and status; a node that resumes
// reloads them.
func (s *Scheduler) deactivate() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.loaded {
		return
	}
	for _, e := range s.entries {
		if e.running {
			e.cancel()
		}
	}
	s.entries = map[string]*entry{}
	s.loaded = false
	s.log.Info("schedules paused: this node no longer accepts writes")
}

// usableLocked loads the table if needed and reports why schedules cannot be used here.
func (s *Scheduler) usableLocked() error {
	if s.closed {
		return ErrClosed
	}
	s.loadLocked()
	if s.disabled != "" {
		return fmt.Errorf("schedules are disabled on this daemon: %s", s.disabled)
	}
	return nil
}

// recheckForeignLocked looks again at a schedules table that was not adoptable, from CREATE and
// DROP: once its owner has dropped or emptied it, the scheduler claims it (Config.Claim) and
// carries on, with no restart. It returns why schedules still cannot be used.
func (s *Scheduler) recheckForeignLocked() error {
	if s.foreign == "" {
		return nil
	}
	if reason := s.Adoptable(); reason != "" {
		s.foreign = reason
		return fmt.Errorf("schedules are unavailable: %s", reason)
	}
	if s.cfg.Claim != nil {
		if err := s.cfg.Claim(); err != nil {
			return fmt.Errorf("schedules are unavailable: claiming the %s table: %w", repl.ScheduleTable, err)
		}
	}
	s.log.Info("the schedules table is free; schedules are enabled")
	s.foreign = ""
	s.loaded = false
	s.loadLocked()
	return nil
}

// findLocked returns the entry named name, whatever key its row has.
func (s *Scheduler) findLocked(name string) *entry {
	if e, ok := s.entries[Key(name)]; ok {
		return e
	}
	for _, e := range s.entries {
		if equalFold(e.def.Name, name) {
			return e
		}
	}
	return nil
}

// markBrokenLocked records that e's row will not be run, in memory and in the row.
func (s *Scheduler) markBrokenLocked(e *entry, err error) {
	e.broken = err.Error()
	e.brokenClass = UnusableStatement
	var ue *UnusableError
	if errors.As(err, &ue) {
		e.brokenClass = ue.Class
	}
	s.log.Error("schedule is unusable and will not run; DROP SCHEDULE removes it", "name", e.def.Name,
		"key", e.key, "reason", e.broken)
	s.persistOrLogLocked(e)
}

// loadLocked reads the schedule table once per activation. Every row is checked (checkStored);
// one that fails is kept as an unusable entry -- listed, holding its name and target, never
// run -- so it can be seen and dropped.
func (s *Scheduler) loadLocked() {
	if s.loaded {
		return
	}
	s.entries = map[string]*entry{}
	s.loaded = true
	if reason := s.Adoptable(); reason != "" {
		s.foreign = reason
		s.log.Warn("schedules are unavailable until the table is dropped or renamed", "reason", reason)
		return
	}
	tbl, ok := s.cfg.Catalog.Table(repl.ScheduleTable)
	if !ok {
		return
	}
	for _, key := range tbl.Keys() {
		if db.IsSystemKey(key) {
			continue
		}
		a, ok := tbl.LookupClassAd(key)
		if !ok {
			continue
		}
		def, st := fromAd(a)
		e := &entry{key: key, def: def, status: st}
		if def.Name == "" {
			e.def.Name = key
		}
		s.entries[key] = e
		if _, _, err := checkStored(def); err != nil {
			s.markBrokenLocked(e, err)
		} else {
			var changed bool
			if e.nextDue, changed = s.dueAfterLoad(e); changed {
				s.persistOrLogLocked(e)
			}
		}
	}
	clear(s.settled)
}

// dueAfterLoad is when a schedule read back from the table is next due, and whether it changed
// the status (which the caller then stores).
//
//   - Never started, or stopped by a clean shutdown before its request was sent (Resume): now.
//   - Its run never finished (InProgress, no Resume): the daemon died during it, or
//     leadership moved. That counts as a failure and is said in LastError. The first
//     such run is retried now; consecutive ones back off (retryDelay), so a run that takes the
//     daemon down with it does not take it down at every restart.
//   - Last run failed: after the first retry delay, or at the interval if that is sooner.
//   - Otherwise one interval after the last start -- but never more than one interval from
//     now, so a LastStart stamped by a clock that was running fast does not stall it.
func (s *Scheduler) dueAfterLoad(e *entry) (time.Time, bool) {
	st, now := e.status, s.now()
	switch {
	case st.LastStart.IsZero():
		return time.Time{}, false
	case st.Resume:
		e.status.Resume = false
		return time.Time{}, true
	case st.InProgress && s.settled[e.key].Equal(st.LastStart):
		// It finished while this node was not running schedules (settleOrphanLocked).
		e.status.InProgress = false
		return st.LastStart.Add(e.def.Every), true
	case st.InProgress:
		e.status.InProgress = false
		e.status.Crashes++
		e.status.Failures++
		e.status.LastFinish = now
		e.status.LastError = fmt.Sprintf("the daemon stopped during the run started at %s, before it "+
			"finished (%d run(s) in a row)", st.LastStart.UTC().Format(time.RFC3339), e.status.Crashes)
		e.failStreak = int(e.status.Crashes)
		s.log.Error("schedule run did not finish: the daemon stopped during it", "name", e.def.Name,
			"started", st.LastStart, "in_a_row", e.status.Crashes)
		if e.status.Crashes <= 1 {
			return time.Time{}, true
		}
		return now.Add(retryDelay(int(e.status.Crashes)-1, e.def.Every)), true
	}
	due := st.LastStart.Add(e.def.Every)
	if st.LastError != "" {
		e.failStreak = 1
		if retry := st.LastFinish.Add(retryDelay(1, e.def.Every)); retry.Before(due) {
			due = retry
		}
	}
	if limit := now.Add(e.def.Every); due.After(limit) {
		due = limit
	}
	return due, false
}

// tableLocked opens the schedule table, creating it on first use, and makes sure MetaTable
// records that the scheduler owns it. It is only reached once the table was adoptable.
func (s *Scheduler) tableLocked() (*db.DB, error) {
	meta, err := s.cfg.Catalog.CreateTable(MetaTable)
	if err != nil {
		return nil, fmt.Errorf("opening %s: %w", MetaTable, err)
	}
	// The record is (re)written with a fresh token whenever the trust store does not vouch for
	// the one there: this point is reached only once the schedules table was adoptable, so the
	// table is now the scheduler's whatever the record said before.
	if a, ok := meta.LookupClassAd(metaKey); !ok || !s.cfg.Trust.Trusts(a) {
		if err := stampMeta(meta, s.cfg.Trust, s.now()); err != nil {
			return nil, err
		}
	}
	tbl, ok := s.cfg.Catalog.Table(repl.ScheduleTable)
	if !ok {
		if tbl, err = s.cfg.Catalog.CreateTable(repl.ScheduleTable); err != nil {
			return nil, err
		}
	}
	return tbl, nil
}

func (s *Scheduler) persistLocked(e *entry) error {
	tbl, err := s.tableLocked()
	if err != nil {
		return err
	}
	row := ad(e.def, e.status)
	if e.broken != "" {
		row.InsertAttrString(AttrUnusable, e.broken)
	}
	tx := tbl.Begin()
	tx.NewClassAd(e.key, row)
	return tx.Commit()
}

// persistOrLogLocked writes e's row; a failure is logged and the in-memory status kept, so a
// run is never failed by the bookkeeping about it.
func (s *Scheduler) persistOrLogLocked(e *entry) {
	if err := s.persistLocked(e); err != nil {
		s.log.Error("writing schedule status", "name", e.def.Name, "err", err.Error())
	}
}

func (s *Scheduler) sortedKeysLocked() []string {
	keys := make([]string, 0, len(s.entries))
	for k := range s.entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// Start runs Tick every interval, with the wall clock, until Close.
func (s *Scheduler) Start(interval time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.loopDone != nil {
		return
	}
	done := make(chan struct{})
	s.loopDone = done
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		s.Tick(time.Now())
		for {
			select {
			case <-s.ctx.Done():
				return
			case now := <-t.C:
				s.Tick(now)
			}
		}
	}()
}

// Wait blocks until every run started so far has finished and recorded its outcome.
func (s *Scheduler) Wait() { s.wg.Wait() }

// Close stops the scheduler: nothing starts after it begins, the Start loop and the runs in
// progress are cancelled, and Close returns once all of them have -- including writing their
// outcomes, so every write the scheduler makes precedes Close's return. A run over a mutable
// table or a view returns at once (its server-side work stops with its connection); one over an
// archive that has reached the server is waited for (see LoopbackRunner), since that write
// lands either way. A run cut short here is retried at the next start, not counted as a
// failure.
func (s *Scheduler) Close() {
	s.mu.Lock()
	s.closed = true
	done := s.loopDone
	s.mu.Unlock()
	s.cancel()
	if done != nil {
		<-done
	}
	s.wg.Wait()
}

// Snapshot is one schedule's state, for metrics and tests.
type Snapshot struct {
	Definition
	Status
	Running bool
	// Unusable is why the stored row will not be run; empty on a usable schedule. UnusableClass
	// is the class of that reason (UnusableClasses).
	Unusable      string
	UnusableClass string
}

// Snapshots reports every schedule this node runs, by name. A node that is not running
// schedules reports none.
func (s *Scheduler) Snapshots() []Snapshot {
	if !s.active() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.usableLocked() != nil {
		return nil
	}
	out := make([]Snapshot, 0, len(s.entries))
	for _, key := range s.sortedKeysLocked() {
		e := s.entries[key]
		out = append(out, Snapshot{Definition: e.def, Status: e.status, Running: e.running,
			Unusable: e.broken, UnusableClass: e.brokenClass})
	}
	return out
}

func equalFold(a, b string) bool { return Key(a) == Key(b) }
