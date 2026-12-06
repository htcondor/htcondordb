package federate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/db/replicate"

	"github.com/htcondor/htcondordb/cedarsync"
	"github.com/htcondor/htcondordb/dbad"
	"github.com/htcondor/htcondordb/syncstatus"
)

// Defaults for Config's durations.
const (
	DefaultDiscoverInterval = 60 * time.Second
	DefaultStateInterval    = 5 * time.Second
	DefaultFreshThreshold   = 60 * time.Second
	DefaultRetireAfter      = 7 * 24 * time.Hour
	// DefaultMissingTableRetry is how often a stream asks again for an optional table its spoke
	// does not have. A table appears on a spoke only when its configuration changes, so this is a
	// slow check rather than an error backoff.
	DefaultMissingTableRetry = 5 * time.Minute
)

// Source states, as federation_sources reports them.
const (
	StateFresh     = "fresh"
	StateStale     = "stale"
	StateAbsent    = "absent"
	StateUntrusted = "untrusted"
	StateRetiring  = "retiring"
)

// Config configures a Hub.
type Config struct {
	// Catalog is the hub's local catalog. The hub writes its federated tables in process.
	Catalog *db.Catalog
	// Tables are the spoke tables to federate (DefaultTables when empty). syncstatus is needed for
	// freshness: without it every source reads stale.
	Tables []string
	// Archive tunes the hub's archives.
	Archive ArchiveOptions
	// Discovery finds the AP set's spokes.
	Discovery Discoverer
	// Dial returns a cedarsync.Dial for a spoke address (a fresh authenticated DBSession per call).
	Dial func(address string) cedarsync.Dial
	// CursorDir holds the per-(source, table) resume cursors. Empty keeps them in memory only, so
	// a hub restart replays every source (correct -- the sinks reconcile and deduplicate -- but
	// expensive).
	CursorDir string

	DiscoverInterval time.Duration // DefaultDiscoverInterval when <= 0
	StateInterval    time.Duration // how often states and federation_sources are refreshed
	FlushInterval    time.Duration // cedarsync.DefaultFlushInterval when <= 0
	FreshThreshold   time.Duration // staleness at or under this is fresh
	RetireAfter      time.Duration // unseen (or unmatched) this long => rows deleted

	// MissingTableRetry is how often a stream asks again for an optional table (see
	// optionalTable) its spoke does not have; DefaultMissingTableRetry when <= 0.
	MissingTableRetry time.Duration

	Metrics *Metrics     // nil makes a private set
	Logger  *slog.Logger // nil discards
	Now     func() time.Time
}

// Hub fans the spokes of an AP set into one catalog. See the package documentation.
type Hub struct {
	cfg     Config
	log     *slog.Logger
	metrics *Metrics
	now     func() time.Time
	tables  []string

	ht *hubTables

	// Everything below is owned by the Run goroutine, except where noted.
	sources       map[string]*source
	emptyMatch    bool      // last pass found schedds but matched none of them
	discoveryDone bool      // a discovery pass with a known match set has completed in this run
	runStart      time.Time // when this Run started: unseen time accrues only while the hub runs
	runCtx        context.Context
	retireReq     chan retireReq
	discoverNow   chan struct{}
	exited        chan struct{} // closed when Run returns

	summary atomic.Pointer[dbad.Federation]

	resetMu    sync.Mutex
	resetTimes map[string]time.Time // schedd -> last Reset received (written by runner goroutines)

	// identities is the ceiling every archive sink's dedup identity set shares. Pooled rather than
	// per sink: see identityBudget.
	identities *identityBudget
	// probes bounds how many archive dedup probes run at once, across every sink (see probeGate).
	probes *probeGate
	// loads bounds identity-set loads apart from probes, so no probe waits behind one.
	loads *probeGate
}

// source is the hub's state for one schedd.
type source struct {
	schedd       string
	spokeAddress string
	spokeName    string
	// spokeVersion and spokeClassAdVersion are the spoke's build, as its last heartbeat reported
	// it. Empty for a spoke too old to send them -- which is itself the answer to "has this one
	// been upgraded", so they are written to the row only when known rather than as "".
	spokeVersion        string
	spokeClassAdVersion string
	static              bool // configured in HTCONDORDB_FEDERATE_SPOKES now
	droppedStatic       bool // was static, is no longer, and has not been matched since
	inSet               bool // matched by the last discovery with a known match set
	untrusted           string
	declined            string
	unverified          string   // why a restored spoke address is not dialed until discovery pairs it
	spellings           []string // every spelling of the name seen, for cursors kept by spelling
	lastCollectorSeen   time.Time
	lastContact         time.Time
	lastReset           time.Time
	retiringSince       time.Time
	rows                map[string]int64
	runners             map[string]*runnerHandle
	lastStable          *classad.ClassAd // the last written row without its volatile fields
	lastWrite           time.Time        // when it was written (hub clock)
	// The state and reason last reported for this source, so a change is logged once rather than
	// every pass. loggedState is "" until the first pass, which is what makes a start name every
	// source it knows.
	loggedState, loggedReason string
}

type runnerHandle struct {
	runner  *cedarsync.Runner
	address string
	cancel  context.CancelFunc
	done    chan struct{}

	// The runner status last observed by refreshState: a change in either means the spoke was
	// reached since, even if the session has dropped again by the time of the tick.
	seenSessions int
	seenEvent    time.Time
}

type retireReq struct {
	schedd string
	resp   chan error
}

// New validates cfg and builds a Hub. Run creates the tables and starts replicating.
func New(cfg Config) (*Hub, error) {
	if cfg.Catalog == nil || cfg.Discovery == nil || cfg.Dial == nil {
		return nil, errors.New("federate: Catalog, Discovery and Dial are required")
	}
	tables := cfg.Tables
	if len(tables) == 0 {
		tables = DefaultTables
	}
	for _, t := range tables {
		switch t {
		case TableJobs, TableHistory, TableEpochHistory, TableSyncStatus, TableJobMetrics:
		default:
			return nil, fmt.Errorf("federate: cannot federate table %q (want jobs, history, epoch_history, job_metrics, syncstatus)", t)
		}
	}
	h := &Hub{
		cfg: cfg, log: cfg.Logger, metrics: cfg.Metrics, now: cfg.Now, tables: tables,
		sources: map[string]*source{}, retireReq: make(chan retireReq), discoverNow: make(chan struct{}, 1),
		exited:     make(chan struct{}),
		resetTimes: map[string]time.Time{},
		identities: newIdentityBudget(defaultIdentityBudget),
		probes:     newProbeGate(defaultProbeConcurrency),
		loads:      newProbeGate(defaultLoadConcurrency),
	}
	if h.log == nil {
		h.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if h.metrics == nil {
		h.metrics = NewMetrics()
	}
	if h.now == nil {
		h.now = time.Now
	}
	if !containsTable(tables, TableSyncStatus) {
		h.log.Warn("federate: syncstatus is not federated; no source can be measured fresh", "tables", tables)
	}
	return h, nil
}

func containsTable(tables []string, t string) bool {
	for _, x := range tables {
		if x == t {
			return true
		}
	}
	return false
}

func orDur(v, def time.Duration) time.Duration {
	if v <= 0 {
		return def
	}
	return v
}

// Summary returns the latest source summary for the hub's collector ad (nil before the first
// state pass).
func (h *Hub) Summary() *dbad.Federation { return h.summary.Load() }

// Metrics returns the hub's metric set.
func (h *Hub) Metrics() *Metrics { return h.metrics }

// Retire deletes schedd's rows from the hub's mutable tables (jobs, syncstatus,
// federation_sources) and forgets its cursors. Archives are append-only and are left to age out.
// If the schedd is still in the AP set and its spoke still advertises, the next discovery adds it
// back and replays it from scratch.
func (h *Hub) Retire(ctx context.Context, schedd string) error {
	req := retireReq{schedd: schedd, resp: make(chan error, 1)}
	select {
	case h.retireReq <- req:
	case <-h.exited:
		return errors.New("the federation hub is not running")
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.resp:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Rediscover asks Run to run a discovery pass now instead of at the next interval.
func (h *Hub) Rediscover() {
	select {
	case h.discoverNow <- struct{}{}:
	default:
	}
}

// Run replicates until ctx is cancelled. It returns only after every runner and background index
// backfill has stopped, so the caller may close the catalog afterwards.
func (h *Hub) Run(ctx context.Context) error {
	defer close(h.exited)
	var wg sync.WaitGroup
	defer wg.Wait()
	ht, err := ensureTables(h.cfg.Catalog, h.tables, h.cfg.Archive, h.log, &wg)
	if err != nil {
		return err
	}
	h.ht = ht
	h.runCtx = ctx
	h.runStart = h.now()
	defer h.stopAll()

	h.loadSources()
	// Rewrite the restored rows before anything slower (revalidation dials spokes): a persisted row
	// says what the previous run's streams had reached, and <Table>Synced from it must not outlive
	// that run -- the table it vouched for may not even be the one this run opened.
	h.refreshState()
	h.revalidateRestored(ctx)
	for _, s := range h.sources {
		if s.retiringSince.IsZero() && s.spokeAddress != "" {
			h.startRunners(s)
		}
	}
	h.refreshState()

	discover := time.NewTicker(orDur(h.cfg.DiscoverInterval, DefaultDiscoverInterval))
	defer discover.Stop()
	state := time.NewTicker(orDur(h.cfg.StateInterval, DefaultStateInterval))
	defer state.Stop()

	h.discover(ctx)
	h.refreshState()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-discover.C:
			h.discover(ctx)
			h.refreshState()
		case <-h.discoverNow:
			h.discover(ctx)
			h.refreshState()
		case <-state.C:
			h.refreshState()
		case req := <-h.retireReq:
			req.resp <- h.retire(req.schedd, "admin request")
			h.refreshState()
		}
	}
}

// summarizeDiscovery reports what one pass saw. Discovery is otherwise
// silent, and a constraint matching nothing is not an error at any layer: the
// collector answers, the matched set comes back empty, and the hub federates
// nothing. The only outward symptom is a hub that looks entirely healthy and
// holds no jobs, so the counts are worth a line even when nothing changed.
func (h *Hub) summarizeDiscovery(snap Snapshot) {
	present, matched := len(snap.Present), len(snap.Matched)
	h.log.Debug("federate: discovery pass", "present", present, "matched", matched,
		"spokes", len(snap.Spokes), "rejected", len(snap.Rejected))

	// Schedds are advertising and the AP set is empty. A pool with schedds in
	// it and none of them wanted is not something anyone configures on
	// purpose, so say so -- on the transition, not every pass, or a wrong
	// constraint becomes a warning every minute forever.
	empty := snap.MatchKnown && snap.PresentKnown && matched == 0 && present > 0
	if empty == h.emptyMatch {
		return
	}
	h.emptyMatch = empty
	if !empty {
		h.log.Info("federate: the schedd constraint matches again", "matched", matched)
		return
	}
	args := []any{"schedds_present", present}
	// The constraint itself is the thing to look at, and it is worth quoting
	// back: the usual cause is an escape the ClassAd string literal consumed
	// before the regex engine saw it.
	if d, ok := h.cfg.Discovery.(*Discovery); ok && d.ScheddConstraint != "" {
		args = append(args, "constraint", d.ScheddConstraint)
	}
	h.log.Warn("federate: the schedd constraint matches none of the schedds advertising to the collector; the hub will federate nothing", args...)
}

// discover runs one discovery pass and applies it to the source set.
func (h *Hub) discover(ctx context.Context) {
	dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	snap, err := h.cfg.Discovery.Discover(dctx)
	if err != nil {
		h.log.Warn("federate: discovery failed; keeping the current source set", "err", err.Error())
		return
	}
	now := h.now()
	snap, names := foldSnapshot(snap)
	h.summarizeDiscovery(snap)
	for _, r := range snap.Rejected {
		h.metrics.RejectedSpokes.WithLabelValues(r.Reason).Inc()
		h.log.Warn("federate: spoke rejected", "schedd", r.Schedd, "spoke", r.SpokeName,
			"address", r.SpokeAddress, "reason", r.Reason, "detail", r.Detail)
	}

	// The static set is configuration, known on every pass: each source's Static flag is the
	// current configuration's (a schedd moved from the static list to the constraint is no longer
	// static, so a later collector outage cannot read as "removed from the static list").
	static := map[string]bool{}
	for schedd, sp := range snap.Spokes {
		if sp.Static {
			static[schedd] = true
		}
	}
	for schedd, s := range h.sources {
		if s.static && !static[schedd] {
			s.droppedStatic = true // left the static list; leaving the set unless the constraint matches it
		}
		s.static = static[schedd]
	}

	// Schedds in the AP set: the static spokes always, the constraint's matches when known.
	for key := range static {
		h.admit(key, names[key], snap, now)
	}
	if snap.MatchKnown {
		for key := range snap.Matched {
			if !static[key] {
				h.admit(key, names[key], snap, now)
			}
		}
		h.discoveryDone = true
	}

	// Members not in the AP set this pass.
	for schedd, s := range h.sources {
		if !snap.MatchKnown || snap.Matched[schedd] {
			continue
		}
		s.inSet = false
		leaving := s.droppedStatic || (snap.PresentKnown && snap.Present[schedd])
		if leaving && s.retiringSince.IsZero() {
			why := "the schedd no longer matches the constraint"
			if s.droppedStatic {
				why = "the static spoke was removed from HTCONDORDB_FEDERATE_SPOKES"
			}
			h.log.Warn("federate: source leaving the AP set; retiring", "schedd", schedd, "reason", why,
				"deleted_after", orDur(h.cfg.RetireAfter, DefaultRetireAfter).String())
			s.retiringSince = now
			h.stopRunners(s)
		}
	}
	h.countRows()
}

// admit applies one pass's view of a schedd in the AP set. key is its folded name (snap is folded)
// and schedd its spelling.
func (h *Hub) admit(key, schedd string, snap Snapshot, now time.Time) {
	s := h.source(schedd)
	s.noteSpelling(schedd)
	s.inSet = true
	s.droppedStatic = false
	s.lastCollectorSeen = now
	if !s.retiringSince.IsZero() {
		h.log.Info("federate: source matches again; no longer retiring", "schedd", schedd)
		s.retiringSince = time.Time{}
	}
	s.untrusted, s.declined = snap.Untrusted[key], snap.Declined[key]
	if sp, ok := snap.Spokes[key]; ok {
		s.static, s.spokeName = sp.Static, sp.SpokeName
		s.unverified = "" // paired by this pass
		if sp.Address != s.spokeAddress {
			if s.spokeAddress != "" {
				h.log.Info("federate: spoke address changed; restarting runners", "schedd", schedd,
					"from", s.spokeAddress, "to", sp.Address)
			}
			h.stopRunners(s)
			s.spokeAddress = sp.Address
		}
	}
	// A schedd whose spoke ad is missing, untrusted or declined keeps streaming from the last
	// validated address, if it has one: membership is sticky.
	if s.spokeAddress != "" {
		h.startRunners(s)
	}
}

// source returns (creating if needed) schedd's state. Schedd names are case-insensitive, as
// HTCondor's are: every spelling of one name is one source, which keeps the spelling it was first
// known by.
func (h *Hub) source(schedd string) *source {
	key := foldName(schedd)
	s, ok := h.sources[key]
	if !ok {
		s = &source{schedd: schedd, runners: map[string]*runnerHandle{}, rows: map[string]int64{}}
		h.sources[key] = s
		h.log.Info("federate: new source", "schedd", schedd)
	}
	return s
}

// noteSpelling records a spelling of s's name.
func (s *source) noteSpelling(name string) {
	if !slices.Contains(s.spellings, name) {
		s.spellings = append(s.spellings, name)
	}
}

// legacyCursorDirs are the cursor directories a hub before case folding kept for s's spellings.
func (h *Hub) legacyCursorDirs(s *source) []string {
	var out []string
	for _, n := range append([]string{s.schedd}, s.spellings...) {
		if d := h.legacyCursorDir(n); d != "" && !slices.Contains(out, d) {
			out = append(out, d)
		}
	}
	return out
}

// foldName is the case-folded schedd name the hub keys sources, federation_sources rows and cursor
// directories by.
func foldName(schedd string) string { return strings.ToLower(schedd) }

// foldSnapshot rekeys snap by folded schedd name, merging case variants of one name (the first
// spelling in sorted order wins, so the choice is stable), and returns the spelling of each key.
func foldSnapshot(snap Snapshot) (Snapshot, map[string]string) {
	names := map[string]string{}
	note := func(n string) string {
		k := foldName(n)
		if cur, ok := names[k]; !ok || n < cur {
			names[k] = n
		}
		return k
	}
	foldBool := func(m map[string]bool) map[string]bool {
		out := make(map[string]bool, len(m))
		for n, v := range m {
			if v {
				out[note(n)] = true
			}
		}
		return out
	}
	foldStr := func(m map[string]string) map[string]string {
		out := make(map[string]string, len(m))
		for n, v := range m {
			out[note(n)] = v
		}
		return out
	}
	out := snap
	out.Matched, out.Present = foldBool(snap.Matched), foldBool(snap.Present)
	out.Untrusted, out.Declined = foldStr(snap.Untrusted), foldStr(snap.Declined)
	out.Spokes = make(map[string]Spoke, len(snap.Spokes))
	spokeNames := make([]string, 0, len(snap.Spokes))
	for n := range snap.Spokes {
		spokeNames = append(spokeNames, n)
	}
	sort.Strings(spokeNames)
	for _, n := range spokeNames {
		k := note(n)
		// A static spoke wins over a discovered one for the same name; else the first spelling.
		if cur, ok := out.Spokes[k]; !ok || (snap.Spokes[n].Static && !cur.Static) {
			out.Spokes[k] = snap.Spokes[n]
		}
	}
	return out, names
}

// revalidateRestored checks each restored spoke address before anything dials it: the persisted
// row is only a record of an earlier pairing (made under an earlier configuration, or written by
// something other than the hub), and the hub streams its data under a real AP's name. An address
// that fails is kept but not dialed until a discovery pass pairs the schedd with a spoke again.
// Without a RestoreValidator nothing restored is dialed before discovery.
func (h *Hub) revalidateRestored(ctx context.Context) {
	v, _ := h.cfg.Discovery.(RestoreValidator)
	for _, s := range h.sources {
		if s.spokeAddress == "" || !s.retiringSince.IsZero() {
			continue
		}
		reason, ok := "no validator for persisted spoke addresses", false
		if v != nil {
			vctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			reason, ok = v.ValidateRestored(vctx, s.schedd, s.spokeAddress)
			cancel()
		}
		if !ok {
			s.unverified = "persisted spoke address " + s.spokeAddress + " not revalidated (" + reason + "); waiting for discovery"
			h.log.Warn("federate: not resuming a persisted spoke address until discovery pairs it again",
				"schedd", s.schedd, "spoke", s.spokeAddress, "reason", reason)
		}
	}
}

// startRunners starts any missing runner for s, one per federated table. A source whose address
// is unverified streams nothing.
func (h *Hub) startRunners(s *source) {
	if s.unverified != "" {
		return
	}
	for _, table := range h.tables {
		if rh, ok := s.runners[table]; ok && rh.address == s.spokeAddress {
			continue
		}
		if err := h.startRunner(s, table); err != nil {
			h.log.Error("federate: cannot start runner", "schedd", s.schedd, "table", table, "err", err.Error())
		}
	}
}

func (h *Hub) startRunner(s *source, table string) error {
	store, err := h.cursorStore(s, table)
	if err != nil {
		return err
	}
	schedd, key := s.schedd, foldName(s.schedd)
	onReset := func() {
		h.resetMu.Lock()
		h.resetTimes[key] = h.now()
		h.resetMu.Unlock()
	}
	ctx, cancel := context.WithCancel(h.runCtx)
	var sink replicate.Sink
	if isArchiveTable(table) {
		var as *archiveSink
		if as, err = newArchiveSink(ctx, h.ht.archives[table], table, schedd, store, h.metrics, h.log, onReset, h.identities); err == nil {
			as.gate, as.loadGate = h.probes, h.loads
			sink = as
		}
	} else {
		sink, err = newTableSink(h.ht.mutable[table], table, schedd, store, h.metrics, h.now, onReset)
	}
	if err != nil {
		cancel()
		return err
	}
	ccfg := cedarsync.Config{Source: table, Src: schedd, FlushInterval: h.cfg.FlushInterval}
	if optionalTable(table) {
		ccfg.MissingRetry = orDur(h.cfg.MissingTableRetry, DefaultMissingTableRetry)
	}
	r, err := cedarsync.NewRunner(h.cfg.Dial(s.spokeAddress), ccfg, sink, h.log)
	if err != nil {
		cancel()
		return err
	}
	rh := &runnerHandle{runner: r, address: s.spokeAddress, cancel: cancel, done: make(chan struct{})}
	s.runners[table] = rh
	go func() {
		defer close(rh.done)
		_ = r.Run(ctx)
	}()
	h.log.Info("federate: replicating", "schedd", schedd, "table", table, "spoke", s.spokeAddress)
	return nil
}

func (h *Hub) stopRunners(s *source) {
	for table, rh := range s.runners {
		rh.cancel()
		<-rh.done
		delete(s.runners, table)
	}
}

func (h *Hub) stopAll() {
	for _, s := range h.sources {
		h.stopRunners(s)
	}
}

// cursorDir is the per-schedd cursor directory: a readable prefix of the folded name plus a hash,
// so any schedd name maps to one safe directory, the same for every spelling of it.
func (h *Hub) cursorDir(schedd string) string {
	return h.cursorDirOf(foldName(schedd))
}

// legacyCursorDir is where a hub before case folding kept schedd's cursors: named by its spelling.
// "" when that is the folded directory.
func (h *Hub) legacyCursorDir(schedd string) string {
	if schedd == foldName(schedd) {
		return ""
	}
	return h.cursorDirOf(schedd)
}

func (h *Hub) cursorDirOf(schedd string) string {
	if h.cfg.CursorDir == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(schedd))
	var b strings.Builder
	for _, r := range schedd {
		if b.Len() >= 48 {
			break
		}
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return filepath.Join(h.cfg.CursorDir, b.String()+"-"+hex.EncodeToString(sum[:6]))
}

func (h *Hub) cursorStore(s *source, table string) (replicate.CursorStore, error) {
	schedd := s.schedd
	dir := h.cursorDir(schedd)
	if dir == "" {
		return &replicate.MemCursorStore{}, nil
	}
	// A source named with capitals has cursors under its spelling from before case folding. They
	// are dropped, not adopted: the rows they cover are stored under the earlier key encoding, and
	// only a full replay -- whose Reset sweep deletes what it does not re-deliver -- moves them.
	for _, legacy := range h.legacyCursorDirs(s) {
		if _, err := os.Stat(legacy); err == nil {
			h.log.Warn("federate: dropping cursors kept under a case-sensitive name; the source replays once",
				"schedd", schedd, "dir", legacy)
			if err := removeDirDurably(legacy); err != nil {
				return nil, err
			}
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return fileCursorStore{path: filepath.Join(dir, table+".cursor")}, nil
}

// retire deletes schedd's rows from the mutable tables and forgets it.
//
// The cursors go first, durably, and a failure to remove them fails the retirement with nothing
// deleted. In the other order a source whose cursors survived (a removal error, or a crash between
// the steps) would resume from them when rediscovered and never re-send the rows just deleted;
// in this order the worst case is rows kept with no cursor, which the next session's full replay
// reconciles.
//
// The federation_sources row goes before the data rows: while it stands with <Table>Synced true, a
// consumer reads an AP's row missing from that table as gone at the AP, and the AP's jobs must not
// all read as finished because they were retired.
func (h *Hub) retire(schedd, why string) error {
	key := foldName(schedd)
	s, known := h.sources[key]
	if known {
		h.stopRunners(s)
		schedd = s.schedd
	}
	// Every spelling's row (ScheddName == is case-insensitive), including rows a hub before case
	// folding keyed by spelling.
	hasRow := false
	if seq, err := h.ht.sources.Query(scheddConstraint(schedd)); err == nil {
		for range seq {
			hasRow = true
			break
		}
	}
	if !known && !hasRow {
		return fmt.Errorf("no federated source named %q", schedd)
	}
	dirs := []string{h.cursorDir(schedd), h.legacyCursorDir(schedd)}
	if known {
		dirs = append(dirs, h.legacyCursorDirs(s)...)
	}
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		if err := removeDirDurably(dir); err != nil {
			return fmt.Errorf("federate: retiring %s: removing its cursors (no rows deleted): %w", schedd, err)
		}
	}
	if hasRow {
		if _, err := h.ht.sources.DeleteWhere(scheddConstraint(schedd)); err != nil {
			return fmt.Errorf("federate: retiring %s: %w", schedd, err)
		}
		if known {
			s.lastStable = nil // a retirement that fails below leaves the source; rewrite its row
		}
	}
	deleted := map[string]int{}
	for table, d := range h.ht.mutable {
		n, err := d.DeleteWhere(scheddConstraint(schedd))
		if err != nil {
			return fmt.Errorf("federate: retiring %s: deleting its %s rows: %w", schedd, table, err)
		}
		deleted[table] = n
	}
	delete(h.sources, key)
	h.resetMu.Lock()
	delete(h.resetTimes, key)
	h.resetMu.Unlock()
	h.metrics.Retired.Inc()
	h.log.Warn("federate: source retired", "schedd", schedd, "reason", why, "deleted_rows", fmt.Sprint(deleted),
		"note", "archive rows are kept and age out with retention")
	return nil
}

// removeDirDurably removes dir and everything in it, then syncs its parent so the removal survives
// an OS crash. A dir that does not exist is already removed.
func removeDirDurably(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = parent.Close() }()
	return parent.Sync()
}

// staleness computes the upper bound on how far the hub's copy of an AP is behind its schedd,
// from the hub's syncstatus row for it, using only the hub's clock:
//
//	(hub_now - HubReceivedTime) + SpokeLagSeconds + HeartbeatIntervalSeconds
//
// ok is false with no heartbeat yet, or a heartbeat whose lag the spoke could not measure: unknown
// is never fresh.
func staleness(row *classad.ClassAd, now time.Time) (int64, bool) {
	if row == nil {
		return 0, false
	}
	recv, ok1 := row.EvaluateAttrInt(HubReceivedTimeAttr)
	lag, ok2 := row.EvaluateAttrInt(syncstatus.AttrSpokeLagSeconds)
	if !ok1 || !ok2 {
		return 0, false
	}
	if lag < 0 {
		return 0, false // a spoke never reports one; reading it as 0 would be fresh
	}
	iv, ok := row.EvaluateAttrInt(syncstatus.AttrHeartbeatInterval)
	if !ok || iv <= 0 {
		iv = int64(syncstatus.DefaultInterval / time.Second)
	}
	since := now.Unix() - recv
	if since < 0 {
		// Stamped by this hub's clock, so only a backward step of it gets here. "Received just
		// now" would read a dead spoke fresh for as long as the step: unknown instead.
		return 0, false
	}
	return min(since, maxStaleness) + min(lag, maxStaleness) + min(iv, maxStaleness), true
}

// unmeasuredReason says why staleness(row, now) is unknown, in the words a source's Reason uses.
//
// "No heartbeat" was the only reason given, and it was wrong whenever heartbeats were arriving on
// time without a lag in them: the spoke withholds SpokeLagSeconds while any of its sources has no
// measurable lag -- one not seen caught up since the spoke started, or one failing every read pass
// -- and the row says which. The result must not change from pass to pass while nothing changes:
// it is persisted, and a new reason rewrites the row.
func unmeasuredReason(row *classad.ClassAd, now time.Time) string {
	if row == nil {
		return "no heartbeat received yet"
	}
	recv, ok := row.EvaluateAttrInt(HubReceivedTimeAttr)
	if !ok {
		return "no live heartbeat received yet"
	}
	if lag, ok := row.EvaluateAttrInt(syncstatus.AttrSpokeLagSeconds); ok {
		if lag < 0 {
			return "the spoke's heartbeat carries a negative lag"
		}
		if now.Unix() < recv {
			return "the hub's clock is behind the last heartbeat's receipt time"
		}
		return ""
	}
	var parts []string
	for _, src := range []struct{ prefix, name string }{
		{syncstatus.Prefix("job_queue.log"), "job queue log"},
		{syncstatus.Prefix("history"), "history file"},
		{syncstatus.Prefix("job_epoch"), "epoch history file"},
	} {
		if present, ok := row.EvaluateAttrBool(src.prefix + syncstatus.SuffixFilePresent); ok && !present {
			if src.prefix == syncstatus.Prefix("job_queue.log") {
				parts = append(parts, "the job queue log does not exist")
			}
			continue
		}
		if _, ok := row.Lookup(src.prefix + syncstatus.SuffixCaughtUp); !ok {
			continue // not a source this spoke tails
		}
		if _, ok := row.EvaluateAttrInt(src.prefix + syncstatus.SuffixLagSeconds); ok {
			continue
		}
		if msg, ok := row.EvaluateAttrString(src.prefix + syncstatus.SuffixLastError); ok && msg != "" {
			parts = append(parts, "syncing the "+src.name+" fails: "+msg)
		} else {
			parts = append(parts, "the "+src.name+" has not been caught up since the spoke started")
		}
	}
	if len(parts) == 0 {
		return "the spoke's heartbeat carries no measured lag"
	}
	return "the spoke cannot measure its lag: " + strings.Join(parts, "; ")
}

// maxStaleness caps each term of staleness (about 100 years), so a nonsense spoke value cannot
// overflow the sum into a negative -- fresh -- staleness.
const maxStaleness = 100 * 365 * 24 * 3600

// refreshState recomputes every source's state, persists changed federation_sources rows, retires
// what is due, and publishes the summary and metrics.
func (h *Hub) refreshState() {
	now := h.now()
	retireAfter := orDur(h.cfg.RetireAfter, DefaultRetireAfter)
	fresh := int64(orDur(h.cfg.FreshThreshold, DefaultFreshThreshold) / time.Second)

	// Contact first: a spoke reached since the last tick is seen now, whatever retirement says.
	for _, s := range h.sources {
		if h.observeRunners(s) {
			s.lastContact = now
		}
	}

	// Retirement next, so a retired source is not written back. Nothing retires before this run's
	// first discovery pass: until then the hub knows only what it persisted.
	for schedd, s := range h.sources {
		switch {
		case !h.discoveryDone:
		case !s.retiringSince.IsZero() && now.Sub(s.retiringSince) >= retireAfter:
			_ = h.logRetire(schedd, fmt.Sprintf("retiring since %s", s.retiringSince.UTC().Format(time.RFC3339)))
		case !s.inSet && s.retiringSince.IsZero() && h.unseenFor(s, now) >= retireAfter && h.attempted(s):
			_ = h.logRetire(schedd, fmt.Sprintf("unseen since %s", lastSeen(s).UTC().Format(time.RFC3339)))
		}
	}

	sum := &dbad.Federation{Constraint: h.cfg.Discovery.Constraint()}
	byState := map[string]float64{StateFresh: 0, StateStale: 0, StateAbsent: 0, StateUntrusted: 0, StateRetiring: 0}
	known := map[string]float64{}
	var hb *classadLookup
	if d, ok := h.ht.mutable[TableSyncStatus]; ok {
		hb = &classadLookup{d.LookupClassAd}
	}
	h.resetMu.Lock()
	resets := make(map[string]time.Time, len(h.resetTimes))
	for k, v := range h.resetTimes {
		resets[k] = v
	}
	h.resetMu.Unlock()

	var rows []pendingRow
	streams := map[streamKey]cedarsyncStatus{}
	for schedd, s := range h.sources {
		if t, ok := resets[schedd]; ok && t.After(s.lastReset) {
			s.lastReset = t
		}
		var stale int64
		staleKnown := false
		var hbRow *classad.ClassAd
		if hb != nil {
			if row, ok := hb.lookup(HubKey(s.schedd, syncstatus.Key)); ok {
				hbRow = row
				stale, staleKnown = staleness(row, now)
				if v, ok := row.EvaluateAttrString(syncstatus.AttrSpokeVersion); ok {
					s.spokeVersion = v
				}
				if v, ok := row.EvaluateAttrString(syncstatus.AttrSpokeClassAdVersion); ok {
					s.spokeClassAdVersion = v
				}
			}
		}
		// One read of each stream's status per pass, so State and the per-table fields of the
		// row agree.
		statuses := make(map[string]cedarsync.Status, len(s.runners))
		for t, rh := range s.runners {
			st := rh.runner.Status()
			statuses[t] = st
			streams[streamKey{table: t, schedd: s.schedd}] = cedarsyncStatus{
				connected: st.Connected, synced: st.Synced, stalled: st.StalledSessions}
		}
		unmeasured := ""
		if !staleKnown {
			unmeasured = unmeasuredReason(hbRow, now)
		}
		state, reason := h.stateOf(s, statuses, stale, staleKnown, unmeasured, fresh)
		h.logSourceState(s, state, reason)
		byState[state]++
		sum.Total++
		switch state {
		case StateFresh:
			sum.Fresh++
		case StateStale:
			sum.Stale++
		case StateAbsent:
			sum.Absent++
		case StateUntrusted:
			sum.Untrusted++
		case StateRetiring:
			sum.Retiring++
		}
		if staleKnown && state != StateRetiring {
			known[s.schedd] = float64(stale)
			if !sum.MaxStalenessKnown || stale > sum.MaxStaleness {
				sum.MaxStaleness, sum.MaxStalenessKnown = stale, true
			}
		}
		rows = append(rows, pendingRow{s, statuses, state, reason, stale, staleKnown})
	}
	// Summary and metrics before the rows: a reader that sees a row change sees a summary at least
	// as new.
	h.metrics.setStreams(streams)
	for st, n := range byState {
		h.metrics.SourcesByState.WithLabelValues(st).Set(n)
	}
	h.metrics.setStaleness(known)
	h.summary.Store(sum)
	for _, r := range rows {
		h.writeSourceRow(r.s, r.statuses, r.state, r.reason, r.stale, r.staleKnown, now)
	}
}

type pendingRow struct {
	s             *source
	statuses      map[string]cedarsync.Status // by table
	state, reason string
	stale         int64
	staleKnown    bool
}

// logSourceState reports a source's state and WHY, once per change.
//
// The reason is computed on every pass and persisted to the source's federation_sources row, and
// that was the only place it went: an operator reading the hub saw sources{state="absent"} = 7 and
// had no way to learn whether those APs had left the pool, were refusing the hub, or simply had no
// htcondordb to federate from -- three very different problems that the row distinguishes and the
// metric does not. The row needs a read of the hub to see, which is exactly what is hard to do
// about a hub you are already unsure of.
//
// Logged on change rather than per pass, so a steady federation is silent, and on the first pass
// for every source, so a start says what it found.
func (h *Hub) logSourceState(s *source, state, reason string) {
	if s.loggedState == state && s.loggedReason == reason {
		return
	}
	was := s.loggedState
	s.loggedState, s.loggedReason = state, reason
	fields := []any{"schedd", s.schedd, "state", state}
	if was != "" {
		fields = append(fields, "was", was)
	}
	if reason != "" {
		fields = append(fields, "reason", reason)
	}
	// Fresh is the state nothing is wrong with; everything else is worth an operator's eye.
	if state == StateFresh {
		h.log.Info("federate: source state", fields...)
		return
	}
	h.log.Warn("federate: source state", fields...)
}

func (h *Hub) logRetire(schedd, why string) error {
	if err := h.retire(schedd, why); err != nil {
		h.log.Error("federate: retirement failed", "schedd", schedd, "err", err.Error())
		return err
	}
	return nil
}

type classadLookup struct {
	lookup func(string) (*classad.ClassAd, bool)
}

// observeRunners reports whether s's spoke was reached since the last call: a session open now,
// or one opened or an event applied since -- a session that connected and dropped between two
// ticks is contact too.
func (h *Hub) observeRunners(s *source) bool {
	reached := false
	for _, rh := range s.runners {
		st := rh.runner.Status()
		if st.Connected || st.Sessions != rh.seenSessions || !st.LastEvent.Equal(rh.seenEvent) {
			reached = true
		}
		rh.seenSessions, rh.seenEvent = st.Sessions, st.LastEvent
	}
	return reached
}

// unseenFor is how long s has gone unseen while this hub was running. Time the hub was down does
// not count: the hub could not see anything then, and a source seen last before a long hub outage
// is not thereby gone (its spoke may be up and reachable, and the collector restarting empty).
func (h *Hub) unseenFor(s *source, now time.Time) time.Duration {
	since := lastSeen(s)
	if since.Before(h.runStart) {
		since = h.runStart
	}
	return now.Sub(since)
}

// attempted reports whether every runner of s has tried its spoke at least once in this run, so a
// reachable spoke has had its chance to count as contact before s can be retired as unseen.
func (h *Hub) attempted(s *source) bool {
	for _, rh := range s.runners {
		st := rh.runner.Status()
		if st.Sessions == 0 && st.LastErrorTime.IsZero() {
			return false
		}
	}
	return true
}

func lastSeen(s *source) time.Time {
	if s.lastContact.After(s.lastCollectorSeen) {
		return s.lastContact
	}
	return s.lastCollectorSeen
}

// stateOf decides a source's state. Precedence: retiring, then absent (not in the AP set), then a
// restored address not yet revalidated (untrusted), then absent/untrusted for a schedd with no
// paired spoke, then stale by measured staleness, then stale while a mutable table's stream is not
// caught up (see notCaughtUp), else fresh. unmeasured is why staleness is unknown, when it is.
func (h *Hub) stateOf(s *source, statuses map[string]cedarsync.Status, stale int64, staleKnown bool, unmeasured string, fresh int64) (string, string) {
	switch {
	case !s.retiringSince.IsZero():
		return StateRetiring, "left the AP set; rows are deleted when the retirement delay passes"
	case h.discoveryDone && !s.inSet:
		return StateAbsent, "not in the AP set at the last discovery; rows kept"
	case s.unverified != "":
		return StateUntrusted, s.unverified
	case s.spokeAddress == "" && s.untrusted != "":
		return StateUntrusted, s.untrusted
	case s.spokeAddress == "" && s.declined != "":
		return StateAbsent, s.declined
	case s.spokeAddress == "":
		return StateAbsent, "no spoke advertises MirroredScheddName for this schedd"
	case !staleKnown:
		if unmeasured == "" {
			unmeasured = "no heartbeat received yet"
		}
		return StateStale, unmeasured
	case stale > fresh:
		// No number that moves every pass: the reason is persisted, and only a change of state or
		// reason rewrites the row. StalenessSeconds carries the amount.
		return StateStale, fmt.Sprintf("staleness exceeds %ds", fresh)
	}
	if why := h.notCaughtUp(statuses); why != "" {
		return StateStale, why
	}
	return StateFresh, ""
}

// notCaughtUp names the first federated mutable table (jobs, syncstatus) whose stream, by statuses,
// has not reached Synced in its current session, or "" if every one has.
//
// Staleness is measured on the syncstatus stream alone, and says how far behind the hub's copy is
// only if the other streams are live too. A jobs stream that is replaying -- into a table that may
// hold none of the AP's rows yet (a new or retired-and-rediscovered source, a rebuilt hub table) --
// or not connected at all, is not bounded by the heartbeat; calling the source fresh then would let
// a consumer read a job missing from a partial replay as gone. Archive streams do not count: a
// history replay can take hours, and the job queue is what fresh vouches for. Their own
// <Table>Synced flags are published for consumers that need them.
func (h *Hub) notCaughtUp(statuses map[string]cedarsync.Status) string {
	for _, t := range h.tables {
		if isArchiveTable(t) {
			continue
		}
		st, ok := statuses[t]
		if !ok {
			return "the " + t + " stream is not running"
		}
		switch {
		case st.Synced:
		case !st.Connected:
			return "the " + t + " stream is not connected"
		default:
			return "the " + t + " stream is catching up"
		}
	}
	return ""
}

// Table attribute prefixes in federation_sources.
func tablePrefix(table string) string {
	switch table {
	case TableJobs:
		return "Jobs"
	case TableHistory:
		return "History"
	case TableEpochHistory:
		return "EpochHistory"
	case TableSyncStatus:
		return "SyncStatus"
	case TableJobMetrics:
		return "JobMetrics"
	}
	return table
}

// optionalTable reports whether a spoke may legitimately lack table: job_metrics exists only with
// HTCONDORDB_JOB_METRICS on, epoch_history only with an epoch history file to sync. A spoke without
// one is reported as <Table>Missing, not as a failing stream. Every spoke running schedd sync has
// jobs, history and syncstatus, so a missing one is an ordinary fault.
func optionalTable(table string) bool {
	return table == TableJobMetrics || table == TableEpochHistory
}

// missingTableError is <Table>LastError for a spoke that has no such table.
func missingTableError(table string) string {
	msg := "the spoke has no " + table + " table"
	switch table {
	case TableJobMetrics:
		msg += " (HTCONDORDB_JOB_METRICS is not enabled on it)"
	case TableEpochHistory:
		msg += " (it does not sync an epoch history file)"
	}
	return msg
}

// sourceRowRefresh bounds how often a federation_sources row is rewritten for its volatile fields
// alone (StalenessSeconds, LastSeen, LastCollectorSeen, LastContact): they move on every state pass for a connected source, and rewriting every
// row every few seconds sent each watcher an event per source per pass. A change to any other field
// -- State, Reason, a stream connecting, failing or reaching Synced, row counts -- is written at
// the next state pass. The collector-ad summary and /metrics carry the live values.
const sourceRowRefresh = time.Minute

// writeSourceRow persists s's federation_sources row when a stable field changed, or its volatile
// fields when the row is older than sourceRowRefresh.
func (h *Hub) writeSourceRow(s *source, statuses map[string]cedarsync.Status, state, reason string, stale int64, staleKnown bool, now time.Time) {
	tables := append([]string(nil), h.tables...)
	sort.Strings(tables)
	build := func(volatile bool) *classad.ClassAd {
		ad := classad.New()
		putTime := func(name string, t time.Time) {
			if !t.IsZero() {
				ad.InsertAttr(name, t.Unix())
			}
		}
		ad.InsertAttrString(ScheddNameAttr, s.schedd)
		ad.InsertAttrString("State", state)
		if reason != "" {
			ad.InsertAttrString("Reason", reason)
		}
		if volatile { // sourceVolatile
			if staleKnown {
				ad.InsertAttr("StalenessSeconds", stale)
			}
			putTime("LastSeen", lastSeen(s))
			putTime("LastCollectorSeen", s.lastCollectorSeen)
			putTime("LastContact", s.lastContact)
		}
		putTime("LastReset", s.lastReset)
		putTime("RetiringSince", s.retiringSince)
		if s.spokeAddress != "" {
			ad.InsertAttrString("SpokeAddress", s.spokeAddress)
		}
		if s.spokeName != "" {
			ad.InsertAttrString("SpokeName", s.spokeName)
		}
		if s.spokeVersion != "" {
			ad.InsertAttrString(syncstatus.AttrSpokeVersion, s.spokeVersion)
		}
		if s.spokeClassAdVersion != "" {
			ad.InsertAttrString(syncstatus.AttrSpokeClassAdVersion, s.spokeClassAdVersion)
		}
		ad.InsertAttrBool("Static", s.static)
		for _, t := range tables {
			p := tablePrefix(t)
			st := statuses[t]
			ad.InsertAttrBool(p+"Connected", st.Connected)
			// Stable, so a consumer sees the transition at the next state pass: an AP's row
			// missing from this table means "gone at the AP" only while this is true.
			ad.InsertAttrBool(p+"Synced", st.Synced)
			putTime(p+"SyncedAt", st.SyncedAt)
			switch {
			case st.SourceMissing:
				// Not a failure: the spoke does not keep this (optional) table. Asked again
				// periodically, so it streams once the spoke turns it on.
				ad.InsertAttrBool(p+"Missing", true)
				ad.InsertAttrString(p+"LastError", missingTableError(t))
			case st.LastError != "":
				// The error, not its time: a stream retrying against a down spoke fails anew
				// every backoff, and only a different error is news.
				ad.InsertAttrString(p+"LastError", st.LastError)
			}
			if n, ok := s.rows[t]; ok {
				ad.InsertAttr(p+"Rows", n)
			}
		}
		return ad
	}
	stable := build(false)
	if s.lastStable != nil && s.lastStable.Equal(stable) && now.Sub(s.lastWrite) < sourceRowRefresh &&
		now.Sub(s.lastWrite) >= 0 {
		return
	}
	tx := h.ht.sources.Begin()
	tx.NewClassAd(foldName(s.schedd), build(true))
	if err := tx.Commit(); err != nil {
		h.log.Warn("federate: writing federation_sources row failed", "schedd", s.schedd, "err", err.Error())
		return
	}
	s.lastStable, s.lastWrite = stable, now
}

// loadSources restores the persisted source set, so a hub restarting while the collector is empty
// still knows every member, its last validated spoke address and when it was last seen.
//
// Rows are keyed by folded name. A hub before case folding keyed them by spelling, so one schedd
// may have several: they are merged into one source (its latest times win) and the rows under
// other keys are deleted when it is written back.
func (h *Hub) loadSources() {
	var spellings []string
	h.ht.sources.ForEach(func(ad *classad.ClassAd) bool {
		name, _ := ad.EvaluateAttrString(ScheddNameAttr)
		if name == "" {
			return true
		}
		if name != foldName(name) {
			spellings = append(spellings, name)
		}
		s := &source{schedd: name, runners: map[string]*runnerHandle{}, rows: map[string]int64{}}
		s.spokeAddress, _ = ad.EvaluateAttrString("SpokeAddress")
		s.spokeName, _ = ad.EvaluateAttrString("SpokeName")
		s.static, _ = ad.EvaluateAttrBool("Static")
		getTime := func(n string) time.Time {
			if v, ok := ad.EvaluateAttrInt(n); ok && v > 0 {
				return time.Unix(v, 0)
			}
			return time.Time{}
		}
		s.lastCollectorSeen = getTime("LastCollectorSeen")
		s.lastContact = getTime("LastContact")
		s.lastReset = getTime("LastReset")
		s.retiringSince = getTime("RetiringSince")
		if seen := getTime("LastSeen"); seen.After(lastSeen(s)) {
			s.lastCollectorSeen = seen
		}
		for _, t := range h.tables {
			if n, ok := ad.EvaluateAttrInt(tablePrefix(t) + "Rows"); ok {
				s.rows[t] = n
			}
		}
		key := foldName(name)
		s.noteSpelling(name)
		if prev, ok := h.sources[key]; ok {
			spellings := append(prev.spellings, name)
			s = mergeRestored(prev, s)
			s.spellings = spellings
		}
		h.sources[key] = s
		return true
	})
	if len(spellings) > 0 {
		tx := h.ht.sources.Begin()
		for _, n := range spellings {
			tx.DestroyClassAd(n) // rewritten under the folded key by the next state pass
		}
		if err := tx.Commit(); err != nil {
			h.log.Warn("federate: removing case-variant federation_sources rows", "err", err.Error())
		}
	}
	if len(h.sources) > 0 {
		h.log.Info("federate: restored persisted sources", "count", len(h.sources))
	}
}

// mergeRestored merges two persisted rows of one schedd (case variants from before case folding):
// the later of each time, and the pairing from the more recently contacted.
func mergeRestored(a, b *source) *source {
	keep, other := a, b
	if b.lastContact.After(a.lastContact) {
		keep, other = b, a
	}
	later := func(x, y time.Time) time.Time {
		if y.After(x) {
			return y
		}
		return x
	}
	keep.lastCollectorSeen = later(keep.lastCollectorSeen, other.lastCollectorSeen)
	keep.lastReset = later(keep.lastReset, other.lastReset)
	if keep.retiringSince.IsZero() || other.retiringSince.IsZero() {
		keep.retiringSince = time.Time{}
	}
	keep.static = keep.static || other.static
	return keep
}

// countRows refreshes per-source row counts where an index can answer them cheaply. A count the
// index cannot answer is left out rather than computed by a scan.
func (h *Hub) countRows() {
	for schedd, s := range h.sources {
		c := scheddConstraint(schedd)
		for table, d := range h.ht.mutable {
			if n, ok := d.CountConstraint(c); ok {
				s.rows[table] = int64(n)
			}
		}
		for table, a := range h.ht.archives {
			if n, ok := a.CountConstraint(c); ok {
				s.rows[table] = int64(n)
			}
		}
	}
}
