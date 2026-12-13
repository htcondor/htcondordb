// Package leaderfollower implements htcondordb's "leader-follower" HA mode.
//
// The leader is an ordinary read/write htcondordb daemon. Each follower opens a
// DAEMON-level session to the leader and consumes its commit stream -- the same
// change feed the store's Watch produces -- for EVERY table, applying every upsert
// and delete to its own local catalog, so the follower converges to the leader's
// whole-catalog state. A follower persists a per-table stream cursor, so after a
// restart it resumes exactly where it left off and misses no change. If a table's
// cursor has fallen out of the leader's retention (it was down too long), the leader
// answers with a reset: the follower clears that table and the leader replays it.
//
// This mode gives no transactional/quorum safety -- replication is asynchronous and
// best-effort -- but it is cheap and lets a follower serve read-only queries from
// local state. Writes must go to the leader (a follower's server runs ForceReadOnly).
package leaderfollower

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/htcondordb/watchfeed"
)

// Dialer establishes a fresh DAEMON-level dbrpc client to the leader. The replicator
// owns the returned client and closes it when the connection ends.
type Dialer func(ctx context.Context) (*dbrpc.Client, error)

// ReplicatorConfig configures a follower's replicator.
type ReplicatorConfig struct {
	// Catalog is the follower's local catalog; the replicator is its sole writer,
	// mirroring every table the leader serves.
	Catalog *db.Catalog

	// Dial connects to the leader and returns a dbrpc client. Required.
	Dial Dialer

	// CursorDir, if set, persists each table's last-applied cursor (one file per
	// table) so a restart resumes without a full replay. Empty keeps cursors in
	// memory only (a restart then triggers a full resync per table).
	CursorDir string

	// ReconnectMin/ReconnectMax bound the exponential backoff between reconnection
	// attempts. Defaults: 500ms / 30s.
	ReconnectMin time.Duration
	ReconnectMax time.Duration

	// DiscoverInterval is how often, within a session, the follower re-lists the
	// leader's tables to start mirroring newly-created ones (default 5s).
	DiscoverInterval time.Duration

	// FlushInterval throttles cursor persistence (default 1s).
	FlushInterval time.Duration

	// Logger receives replication diagnostics. Defaults to slog.Default().
	Logger *slog.Logger

	// Order holds tables back: a table listed here starts replicating, in each session, only
	// after every table it names has caught up (its watch reported synced). A table whose
	// meaning depends on another -- a record that says how to read it -- then never reaches
	// this follower ahead of it. A named table the leader does not have is not waited for.
	Order map[string][]string

	// Skip, if set, names tables this follower never replicates, whatever the leader lists: the
	// leader's virtual catalog tables, which are computed per node and cannot be watched.
	Skip func(table string) bool

	// First lists tables every other table waits for, as if each named them in Order: the table
	// ACLs, so this follower never serves a table's rows before it holds the table's ACL.
	First []string

	// OnUpsert, if set, is called after each replicated row is applied, with the row as the
	// leader sent it. It is how a follower learns that a row came from the leader rather than
	// from local state (see schedule.TrustStore). An error is logged at ERROR and replication
	// goes on; a table in Replay hands its rows over again in the next session.
	OnUpsert func(table, key string, ad *classad.ClassAd) error

	// OnChange, if set, is called after each change applied to a local table -- an upsert, a
	// delete, a reset, or the rows a replay dropped -- on the replicating goroutine, before the
	// next event of that table. It is how a follower brings what derives from a table (its
	// table ACLs) up to date before rows that depend on it arrive.
	OnChange func(table string)

	// Replay lists tables read from the leader from the start in every session, their persisted
	// cursors ignored, so every row passes OnUpsert again. The local copy is not cleared first:
	// rows are replaced in place, and rows the leader no longer has are deleted once the replay
	// has caught up, so the table never passes through empty. It is not counted or logged as a
	// resync. It is for small tables whose rows OnUpsert must have seen, even when they arrived
	// before the hook existed (a follower upgraded after the leader).
	Replay []string
}

// Replicator streams the leader's per-table commits into the local catalog.
type Replicator struct {
	cfg       ReplicatorConfig
	log       *slog.Logger
	rmin      time.Duration
	rmax      time.Duration
	flushN    time.Duration
	discoverN time.Duration

	mu      sync.Mutex
	cursors map[string][]byte // table -> last applied cursor
	dirty   map[string]bool   // table -> cursor changed since last flush

	applied atomic.Uint64 // count of applied events (for status/tests)
	resets  atomic.Uint64 // count of full resyncs performed
}

// NewReplicator validates cfg and builds a Replicator, loading any persisted cursors.
func NewReplicator(cfg ReplicatorConfig) (*Replicator, error) {
	if cfg.Catalog == nil {
		return nil, errConfig("Catalog is required")
	}
	if cfg.Dial == nil {
		return nil, errConfig("Dial is required")
	}
	r := &Replicator{
		cfg:       cfg,
		log:       cfg.Logger,
		rmin:      orDur(cfg.ReconnectMin, 500*time.Millisecond),
		rmax:      orDur(cfg.ReconnectMax, 30*time.Second),
		flushN:    orDur(cfg.FlushInterval, time.Second),
		discoverN: orDur(cfg.DiscoverInterval, 5*time.Second),
		cursors:   map[string][]byte{},
		dirty:     map[string]bool{},
	}
	if r.log == nil {
		r.log = slog.Default()
	}
	r.loadCursors()
	return r, nil
}

// AppliedCount returns how many stream events have been applied (upserts + deletes +
// resets) across all tables. ResetCount returns how many full per-table resyncs occurred.
func (r *Replicator) AppliedCount() uint64 { return r.applied.Load() }
func (r *Replicator) ResetCount() uint64   { return r.resets.Load() }

// Run replicates until ctx is cancelled, reconnecting with exponential backoff.
func (r *Replicator) Run(ctx context.Context) error {
	defer r.flushCursors()
	stopFlush := r.startFlusher(ctx)
	defer stopFlush()

	backoff := r.rmin
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := r.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			r.log.Warn("replication session ended; will reconnect", "err", err.Error(), "backoff", backoff.String())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > r.rmax {
			backoff = r.rmax
		}
	}
}

// session runs one connection: dial, discover the leader's tables, watch each (and any
// that appear later) concurrently, and apply their events until any watcher fails or ctx
// is done. A single watcher failure tears down the session so Run reconnects.
func (r *Replicator) session(parent context.Context) error {
	client, err := r.cfg.Dial(parent)
	if err != nil {
		return err
	}
	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var wg sync.WaitGroup
	errOnce := make(chan error, 1)
	watching := map[string]bool{}
	caughtUp := map[string]chan struct{}{} // closed when that table's watch reports synced
	onLeader := map[string]bool{}          // the latest listing
	var wmu sync.Mutex
	syncedCh := func(table string) chan struct{} { // with wmu held
		ch, ok := caughtUp[table]
		if !ok {
			ch = make(chan struct{})
			caughtUp[table] = ch
		}
		return ch
	}

	var spawn func(table string)
	spawn = func(table string) {
		wmu.Lock()
		if watching[table] {
			wmu.Unlock()
			return
		}
		watching[table] = true
		synced := syncedCh(table)
		var waitFor []chan struct{}
		var deps []string
		order := r.cfg.Order[table]
		if !slices.Contains(r.cfg.First, table) {
			order = append(slices.Clone(r.cfg.First), order...)
		}
		for _, d := range order {
			if onLeader[d] && d != table {
				waitFor = append(waitFor, syncedCh(d))
				deps = append(deps, d)
			}
		}
		wmu.Unlock()
		for _, d := range deps {
			spawn(d)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, ch := range waitFor {
				select {
				case <-ch:
				case <-ctx.Done():
					return
				}
			}
			var once sync.Once
			onSynced := func() { once.Do(func() { close(synced) }) }
			if werr := r.watchTable(ctx, client, table, onSynced); werr != nil && ctx.Err() == nil {
				select {
				case errOnce <- werr:
				default:
				}
				cancel()
			}
		}()
	}

	tables, err := r.listTables(ctx, client)
	if err != nil {
		return err
	}
	r.log.Info("replication session established", "tables", len(tables))
	listed := func(ts []string) {
		wmu.Lock()
		for _, t := range ts {
			onLeader[t] = true
		}
		wmu.Unlock()
	}
	listed(tables)
	for _, t := range tables {
		spawn(t)
	}
	r.syncPrimaryKeys(ctx, client, tables)

	ticker := time.NewTicker(r.discoverN)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return sessionErr(errOnce, parent)
		case <-ticker.C:
			more, terr := r.listTables(ctx, client)
			if terr != nil {
				cancel()
				wg.Wait()
				return terr
			}
			listed(more)
			for _, t := range more {
				spawn(t)
			}
			r.syncPrimaryKeys(ctx, client, more)
		}
	}
}

// syncPrimaryKeys copies each table's PRIMARY KEY declaration from the leader.
//
// The declaration is table metadata, not a row, so the commit stream does not carry it; without
// this a follower's tables have none, and a promoted follower refuses every INSERT ... SELECT
// (and every schedule run) with "declares no primary key". It is re-read on every discovery
// pass, so an ALTER TABLE on the leader reaches the follower within DiscoverInterval.
//
// Like the leader's own ALTER, setting it rekeys nothing already stored. A leader too old to
// answer is logged and skipped: a missing declaration must not stop the rows replicating.
func (r *Replicator) syncPrimaryKeys(ctx context.Context, client *dbrpc.Client, tables []string) {
	for _, t := range tables {
		want, err := client.PrimaryKey(ctx, t)
		if err != nil {
			if ctx.Err() == nil {
				r.log.Debug("replication: leader did not report a primary key", "table", t, "err", err.Error())
			}
			continue
		}
		local, err := r.cfg.Catalog.CreateTable(t)
		if err != nil {
			continue // watchTable reports it
		}
		if slices.Equal(local.PrimaryKey(), want) {
			continue
		}
		if err := local.SetPrimaryKey(want); err != nil {
			r.log.Warn("replication: could not set the primary key", "table", t, "key", want, "err", err.Error())
			continue
		}
		r.log.Info("replication: primary key updated", "table", t, "key", want)
	}
}

// listTables is mutableTables less the tables Skip names.
func (r *Replicator) listTables(ctx context.Context, client *dbrpc.Client) ([]string, error) {
	tables, err := mutableTables(ctx, client)
	if err != nil || r.cfg.Skip == nil {
		return tables, err
	}
	return slices.DeleteFunc(tables, r.cfg.Skip), nil
}

// mutableTables is the leader's table listing with its append-only archives removed.
//
// Replication writes every discovered name through Catalog.CreateTable and applies watch
// events to it as a mutable table. An archive cannot be replicated that way: on a follower
// that has the same archive, CreateTable fails and takes the whole session down into a
// reconnect loop; on one that does not, it silently creates a mutable table of that name
// and fills it with history, after which the real archive can never be created. A daemon
// that lists archives alongside tables is therefore not a signal to replicate them.
func mutableTables(ctx context.Context, client *dbrpc.Client) ([]string, error) {
	tables, err := client.Tables(ctx)
	if err != nil {
		return nil, err
	}
	archives, err := client.ArchiveTables(ctx)
	if err != nil {
		return nil, err
	}
	return withoutArchives(tables, archives), nil
}

// withoutArchives is tables minus the names in archives.
func withoutArchives(tables, archives []string) []string {
	if len(archives) == 0 {
		return tables
	}
	skip := make(map[string]bool, len(archives))
	for _, n := range archives {
		skip[n] = true
	}
	out := tables[:0:0]
	for _, n := range tables {
		if !skip[n] {
			out = append(out, n)
		}
	}
	return out
}

func sessionErr(errOnce chan error, parent context.Context) error {
	select {
	case e := <-errOnce:
		return e
	default:
		return parent.Err()
	}
}

// watchTable streams one table's commits from the leader and applies them to the local
// table of the same name (created if absent), from that table's persisted cursor. onSynced is
// called when the watch reports its catch-up complete, after every event before it is applied.
func (r *Replicator) watchTable(ctx context.Context, client *dbrpc.Client, table string, onSynced func()) error {
	local, err := r.cfg.Catalog.CreateTable(table)
	if err != nil {
		return err
	}
	cursor := r.cursorFor(table)
	// replayed collects the keys a Replay table's catch-up delivers; nil for other tables.
	var replayed map[string]struct{}
	if slices.Contains(r.cfg.Replay, table) {
		cursor, replayed = nil, map[string]struct{}{}
	}
	events, stop, wireForm, err := watchfeed.Watch(ctx, client, table, cursor)
	if err != nil {
		return err
	}
	defer stop()
	r.log.Debug("replication feed open", "table", table, "wire", wireForm)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ev, ok := <-events:
			if !ok {
				return errStreamEnded
			}
			if replayed != nil {
				switch ev.Kind {
				case wkReset:
					// The local copy is replaced row by row, not cleared.
					r.setCursor(table, ev.Cursor)
					continue
				case wkUpsert:
					replayed[ev.Key] = struct{}{}
				case wkSynced:
					if err := dropUnreplayed(local, replayed); err != nil {
						return err
					}
					replayed = nil
					if r.cfg.OnChange != nil {
						r.cfg.OnChange(table)
					}
				}
			}
			if err := r.applyEvent(local, table, ev); err != nil {
				return err
			}
			if ev.Kind == wkSynced {
				onSynced()
			}
		}
	}
}

// applyEvent applies one watch event to a local table and records its cursor. The ad
// arrives decoded (see watchfeed), whichever transport carried it.
func (r *Replicator) applyEvent(local *db.DB, table string, ev watchfeed.Event) error {
	if ev.Err != nil {
		return ev.Err
	}
	switch ev.Kind {
	case wkReset:
		if err := clearTable(local); err != nil {
			return err
		}
		r.resets.Add(1)
		r.log.Info("full resync: cleared local table, replaying leader state", "table", table)
	case wkUpsert:
		tx := local.Begin()
		tx.NewClassAd(ev.Key, ev.Ad)
		if err := tx.CommitNondurable(); err != nil {
			return err
		}
		if r.cfg.OnUpsert != nil {
			if err := r.cfg.OnUpsert(table, ev.Key, ev.Ad); err != nil {
				r.log.Error("replication: upsert hook failed", "table", table, "key", ev.Key, "err", err.Error())
			}
		}
	case wkDelete:
		tx := local.Begin()
		tx.DestroyClassAd(ev.Key)
		if err := tx.CommitNondurable(); err != nil {
			return err
		}
	}
	r.applied.Add(1)
	r.setCursor(table, ev.Cursor)
	if r.cfg.OnChange != nil && (ev.Kind == wkReset || ev.Kind == wkUpsert || ev.Kind == wkDelete) {
		r.cfg.OnChange(table)
	}
	return nil
}

// dropUnreplayed deletes the local rows a replay did not deliver: rows the leader no longer has.
func dropUnreplayed(local *db.DB, replayed map[string]struct{}) error {
	var stale []string
	for _, k := range local.Keys() {
		if db.IsSystemKey(k) {
			continue
		}
		if _, ok := replayed[k]; !ok {
			stale = append(stale, k)
		}
	}
	if len(stale) == 0 {
		return nil
	}
	tx := local.Begin()
	for _, k := range stale {
		tx.DestroyClassAd(k)
	}
	return tx.CommitNondurable()
}

// clearTable removes every key from a table (for a full resync).
func clearTable(local *db.DB) error {
	keys := local.Keys()
	if len(keys) == 0 {
		return nil
	}
	tx := local.Begin()
	for _, k := range keys {
		tx.DestroyClassAd(k)
	}
	return tx.CommitNondurable()
}

// --- per-table cursor state ---

func (r *Replicator) cursorFor(table string) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c := r.cursors[table]; c != nil {
		return append([]byte(nil), c...)
	}
	return nil
}

func (r *Replicator) setCursor(table string, cur []byte) {
	r.mu.Lock()
	r.cursors[table] = append([]byte(nil), cur...)
	r.dirty[table] = true
	r.mu.Unlock()
}

func (r *Replicator) startFlusher(ctx context.Context) func() {
	if r.cfg.CursorDir == "" {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(r.flushN)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-t.C:
				r.flushCursors()
			}
		}
	}()
	return func() { close(done) }
}

// flushCursors persists each changed table cursor to CursorDir/<table>.cursor.
func (r *Replicator) flushCursors() {
	if r.cfg.CursorDir == "" {
		return
	}
	r.mu.Lock()
	pending := map[string][]byte{}
	for table, d := range r.dirty {
		if d {
			pending[table] = append([]byte(nil), r.cursors[table]...)
			r.dirty[table] = false
		}
	}
	r.mu.Unlock()
	if len(pending) == 0 {
		return
	}
	_ = os.MkdirAll(r.cfg.CursorDir, 0o750)
	for table, cur := range pending {
		path := filepath.Join(r.cfg.CursorDir, table+".cursor")
		tmp := path + ".tmp"
		if err := os.WriteFile(tmp, cur, 0o600); err != nil {
			r.log.Warn("could not persist replication cursor", "table", table, "err", err.Error())
			continue
		}
		if err := os.Rename(tmp, path); err != nil {
			r.log.Warn("could not commit replication cursor", "table", table, "err", err.Error())
		}
	}
}

// loadCursors reads any persisted per-table cursors at startup.
func (r *Replicator) loadCursors() {
	if r.cfg.CursorDir == "" {
		return
	}
	entries, err := os.ReadDir(r.cfg.CursorDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || filepath.Ext(name) != ".cursor" {
			continue
		}
		if data, err := os.ReadFile(filepath.Join(r.cfg.CursorDir, name)); err == nil && len(data) > 0 {
			r.cursors[name[:len(name)-len(".cursor")]] = data
		}
	}
}

func orDur(v, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return v
}
