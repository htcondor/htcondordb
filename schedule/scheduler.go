package schedule

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/repl"
)

// Runner executes one schedule's statement and reports the rows it wrote.
type Runner func(ctx context.Context, def Definition) (int, error)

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
type Scheduler struct {
	cfg Config
	log *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	loaded  bool
	entries map[string]*entry // by Key(name)
}

// entry is one schedule's live state.
type entry struct {
	def     Definition
	status  Status
	nextDue time.Time // zero: due now
	running bool
	cancel  context.CancelFunc
}

// New builds a scheduler. Close it to stop its runs.
func New(cfg Config) *Scheduler {
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Scheduler{cfg: cfg, log: log, ctx: ctx, cancel: cancel, entries: map[string]*entry{}}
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

// ErrNotActive is returned by Create and Drop on a node that does not run schedules.
var ErrNotActive = fmt.Errorf("this node does not accept writes (a follower, or not the raft leader); " +
	"create and drop schedules on the leader")

// Create validates and stores a schedule. It runs at the next Tick.
func (s *Scheduler) Create(req Request, who string) (string, error) {
	if !s.active() {
		return "", ErrNotActive
	}
	now := s.now()
	def, warn, err := s.define(req, who, now)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadLocked(); err != nil {
		return "", err
	}
	if e, ok := s.entries[Key(def.Name)]; ok {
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
	e := &entry{def: def}
	if err := s.persistLocked(e); err != nil {
		return "", fmt.Errorf("storing schedule %s: %w", def.Name, err)
	}
	s.entries[Key(def.Name)] = e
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
	if err := s.loadLocked(); err != nil {
		return "", err
	}
	e, ok := s.entries[Key(name)]
	if !ok {
		return "", fmt.Errorf("no such schedule: %s", name)
	}
	tbl, err := s.tableLocked()
	if err != nil {
		return "", err
	}
	tx := tbl.Begin()
	tx.DestroyClassAd(Key(name))
	if err := tx.Commit(); err != nil {
		return "", fmt.Errorf("removing schedule %s: %w", name, err)
	}
	delete(s.entries, Key(name))
	note := fmt.Sprintf("DROP SCHEDULE %s (the rows it wrote to %s stay)", e.def.Name, e.def.Target)
	if e.running {
		e.cancel()
		note += "; its run in progress was cancelled"
	}
	s.log.Info("schedule dropped", "name", e.def.Name)
	return note, nil
}

// Tick starts every schedule due at now.
func (s *Scheduler) Tick(now time.Time) {
	if !s.active() {
		s.deactivate()
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadLocked(); err != nil {
		s.log.Error("loading schedules", "err", err.Error())
		return
	}
	for _, key := range s.sortedKeysLocked() {
		e := s.entries[key]
		if !e.nextDue.IsZero() && now.Before(e.nextDue) {
			continue
		}
		if e.running {
			e.status.Skips++
			for !now.Before(e.nextDue) {
				e.nextDue = e.nextDue.Add(e.def.Every)
			}
			s.log.Warn("schedule skipped: its previous run is still going", "name", e.def.Name,
				"started", e.status.LastStart, "skips", e.status.Skips)
			s.persistOrLogLocked(e)
			continue
		}
		s.startLocked(e, now)
	}
}

// startLocked begins a run of e at now.
func (s *Scheduler) startLocked(e *entry, now time.Time) {
	e.running = true
	e.status.LastStart = now
	e.status.Runs++
	e.nextDue = now.Add(e.def.Every)
	s.persistOrLogLocked(e)

	ctx, cancel := context.WithCancel(s.ctx)
	e.cancel = cancel
	def := e.def
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		rows, err := s.cfg.Run(ctx, def)
		s.finish(e, now, rows, err)
	}()
}

// finish records a run's outcome. A run whose schedule was dropped, or reloaded from the table
// after this node stopped and resumed running schedules, records nothing.
func (s *Scheduler) finish(e *entry, start time.Time, rows int, err error) {
	end := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	e.running = false
	e.cancel = nil
	if s.entries[Key(e.def.Name)] != e {
		return
	}
	e.status.LastFinish = end
	e.status.LastDuration = end.Sub(start)
	if err != nil {
		e.status.Failures++
		e.status.LastError = err.Error()
		s.log.Error("schedule run failed", "name", e.def.Name, "target", e.def.Target,
			"duration", e.status.LastDuration, "err", err.Error())
	} else {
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

// loadLocked reads the schedule table once per activation.
func (s *Scheduler) loadLocked() error {
	if s.loaded {
		return nil
	}
	s.entries = map[string]*entry{}
	if tbl, ok := s.cfg.Catalog.Table(repl.ScheduleTable); ok {
		for _, key := range tbl.Keys() {
			if db.IsSystemKey(key) {
				continue
			}
			a, ok := tbl.LookupClassAd(key)
			if !ok {
				continue
			}
			def, st := fromAd(a)
			if def.Name == "" || def.Every <= 0 {
				s.log.Error("schedule row is unusable; ignored", "key", key)
				continue
			}
			e := &entry{def: def, status: st}
			if !st.LastStart.IsZero() {
				e.nextDue = st.LastStart.Add(def.Every)
			}
			s.entries[Key(def.Name)] = e
		}
	}
	s.loaded = true
	return nil
}

// tableLocked opens the schedule table, creating it on first use.
func (s *Scheduler) tableLocked() (*db.DB, error) {
	if tbl, ok := s.cfg.Catalog.Table(repl.ScheduleTable); ok {
		return tbl, nil
	}
	return s.cfg.Catalog.CreateTable(repl.ScheduleTable)
}

func (s *Scheduler) persistLocked(e *entry) error {
	tbl, err := s.tableLocked()
	if err != nil {
		return err
	}
	tx := tbl.Begin()
	tx.NewClassAd(Key(e.def.Name), ad(e.def, e.status))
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

// Run calls Tick every interval until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	s.Tick(time.Now())
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			s.Tick(now)
		}
	}
}

// Wait blocks until every run started so far has finished and recorded its outcome.
func (s *Scheduler) Wait() { s.wg.Wait() }

// Close cancels the runs in progress and waits for them.
func (s *Scheduler) Close() {
	s.cancel()
	s.wg.Wait()
}

// Snapshot is one schedule's state, for metrics and tests.
type Snapshot struct {
	Definition
	Status
	Running bool
}

// Snapshots reports every schedule this node runs, by name. A node that is not running
// schedules reports none.
func (s *Scheduler) Snapshots() []Snapshot {
	if !s.active() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.loadLocked(); err != nil {
		return nil
	}
	out := make([]Snapshot, 0, len(s.entries))
	for _, key := range s.sortedKeysLocked() {
		e := s.entries[key]
		out = append(out, Snapshot{Definition: e.def, Status: e.status, Running: e.running})
	}
	return out
}

func equalFold(a, b string) bool { return Key(a) == Key(b) }
