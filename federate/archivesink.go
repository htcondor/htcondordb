package federate

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/db/replicate"

	"github.com/htcondor/htcondordb/cedarsync"
)

// archiveSink replicates one spoke's archive (history, epoch_history, job_metrics) into the hub's
// archive of the same name. Unlike replicate.NewArchiveSink it does not re-append what the hub already holds:
//
//   - every record gets ScheddName overwritten from the source's identity;
//   - from session start until Synced -- which covers both a Reset replay of the spoke's whole
//     retained archive and the at-least-once overlap a cursor resume re-delivers -- records are
//     checked against what the hub archive held BEFORE the catch-up;
//   - a Reset replay checks each record by identity (see recordIdentity) and by count: an identity
//     is not unique (one run instance writes a CHECKPOINT epoch record per checkpoint, a COMMON one
//     per common-files group), so if the hub held k records of an identity, the first k replayed
//     records of it are dropped and the rest appended. Records this catch-up appends never count as
//     already held. The count of an identity is read when the catch-up first meets it -- before it
//     can have appended any -- by an exact query (a probe: see probe);
//   - a Reset replay runs that check per record until probeBudget queries are spent and then loads
//     every identity count this schedd has in the hub archive once (one projected scan of the
//     schedd's rows, bounded by maxLoadedIdentities) and checks the rest in memory. Nothing about
//     a full replay is a prefix of what the hub holds -- the hub may hold a middle of it, having
//     been added to the federation late or having evicted the oldest -- so there is no boundary to
//     find and every record has to be checked;
//   - a resume's catch-up skips by batch instead (see drainBatch): it re-delivers the records
//     since the committed cursor in append order, so the ones the hub already holds are a PREFIX of
//     it, and only the boundary has to be found. Records are buffered up to catchupBatchBytes (or
//     catchupDrainAge) and the LAST of each batch is probed: if the hub holds it the whole batch is
//     prefix and is dropped unprobed, and once a batch's last record is missing, the boundary is
//     found in it by strides (narrowBoundary) and then record by record, asking whether the hub
//     holds that record -- its identity and timestamp, not a count (see resumeHeld) -- and
//     everything after the first miss is new;
//   - a resume after a session that committed the cursor of everything it handled re-delivers
//     nothing the hub holds, and is not checked at all (see cleanResume);
//   - during a Reset replay into a capped archive that has reached its cap, a record older than
//     the oldest the hub still holds for this schedd (by floorAttr: EnteredHistoryTime,
//     EpochWriteDate for epochs, SampleTime for job_metrics) is skipped: the cap already dropped it, and re-appending it would make it the newest
//     data in the archive, evicting other APs' recent records at the next rotation -- on every
//     spoke restart;
//   - live-tail records are new by construction and are appended without a probe;
//   - a record with no identity is appended and counted (it cannot be deduplicated).
//
// Every check is a query over the hub's archive, and on a hub whose archives no longer fit in
// memory each one reads index and column pages from disk, so the sinks of one hub run only a few at
// once (probeGate), and each one's cost is in the dedup_probe_* metrics.
//
// Appends are not transactional, so a flush only commits the cursor -- after the appends it
// covers, which is what makes a crash between the two a re-delivery (deduplicated) rather than a
// loss. Archives are append-only at the spoke too, so deletes are ignored and a Reset needs no
// sweep.
type archiveSink struct {
	arch    *db.ArchiveTable
	table   string
	schedd  string
	store   replicate.CursorStore
	metrics *Metrics
	log     *slog.Logger
	onReset func()

	catchup bool
	nextCur []byte
	// failed is the error that stopped this session. Until the next BeginSession the sink commits
	// no cursor (see tableSink.failed).
	failed error
	// appended is set by an append since the last flush.
	appended bool
	// syncData makes every append so far durable; Flush calls it once, before committing the
	// cursor. See archiveSync. A seam for the ordering test.
	syncData func() error
	full     bool // this catch-up is a Reset replay of everything the spoke retains
	probes   int  // exact probes made this catch-up
	// remaining maps an identity digest to how many records of it the hub held before this
	// catch-up that the catch-up has not yet matched. An identity absent from it has not been
	// looked up yet -- unless setLoaded, when it was loaded and the hub held none.
	remaining map[[16]byte]int
	setLoaded bool // remaining holds every identity of this schedd (a long catch-up)
	setGaveUp bool // the identity set did not fit its budget; this catch-up probes instead
	setLoads  int  // identity-set loads since the sink was made (for tests)
	// skipAhead is on while a resume's catch-up is buffering batches to skip the prefix the hub
	// already holds; batch holds that buffer and batchBytes approximates its memory.
	skipAhead   bool
	batch       []replicate.Change
	batchBytes  int
	batchProbes int // batch-tail probes made this catch-up (for tests)
	// batchLimit is catchupBatchBytes. A seam: the test that shows the bound holds drives it at a
	// size a test can fill.
	batchLimit int
	// budget is the hub-wide ceiling on identity sets (see identityBudget); identityHeld is what
	// this sink has reserved from it and identityChunk how much it takes at a time. Seams: a test
	// gives the sink a budget and a chunk it can fill.
	budget        *identityBudget
	identityHeld  int
	identityChunk int
	// pastBoundary is set once a resume's catch-up has met a record the hub does not hold. Every
	// record after it is new, and is appended without a probe -- see drainBatch.
	pastBoundary bool
	// batchCur is the newest cursor that arrived while records were buffered. It covers them, so it
	// is not committed until they are drained (it becomes nextCur then). batchSince is when the
	// oldest buffered record arrived, and drainAge how long a flush leaves a batch to fill before
	// draining it anyway (see flush). now is the clock; a seam.
	batchCur   []byte
	batchSince time.Time
	drainAge   time.Duration
	now        func() time.Time
	// Whether a resume can have an overlap at all (see cleanResume). Upserts are numbered as they
	// arrive (recv); handled is the number of the last one handled or buffered, and nextCurRecv,
	// batchCurRecv and committedRecv the number of the last upsert nextCur, batchCur and the
	// committed cursor cover. frontier is set once this process has seen where the hub's copy of
	// the stream ends: the end of a catch-up (Synced), or a resume's boundary.
	recv          uint64
	handled       uint64
	nextCurRecv   uint64
	batchCurRecv  uint64
	committedRecv uint64
	frontier      bool
	cleanResumes  int // sessions that resumed with nothing to deduplicate (for tests)
	// gate is the hub-wide bound on concurrent probes, and loadGate the separate one on identity-set
	// loads, so a point probe never waits behind a scan of a whole AP; nil admits everything (tests).
	gate     *probeGate
	loadGate *probeGate
	// window remembers the twin keys of recently handled records (see twinWindow); batchRecv holds
	// the arrival number of each buffered record, for it.
	window    twinWindow
	batchRecv []uint64
	buffered  bool // the upsert being applied went to the batch
	// appendAd appends one record (the archive's AppendDeferred); a seam for failure tests.
	appendAd func(*classad.ClassAd) error
	// floor is the oldest floorAttr value the hub holds for this schedd, read when a Reset begins;
	// floorOK only when the archive is capped and at its cap (see retentionDropped).
	floor   float64
	floorOK bool

	// ctx is the runner's: cancelled when the runner stops, which is how the hub stops. The
	// catch-up's dedup queries check it, because one Apply can run for minutes -- an identity
	// set of millions of rows, or a probe that plans across every segment -- and the hub's wind
	// down waits for the runner before the store can close.
	ctx context.Context
	// cancelEvery is how many rows a dedup query reads between checks of ctx. A seam: a test
	// checks at every row.
	cancelEvery int

	mu  sync.Mutex
	cur []byte
}

var _ cedarsync.UndecodableSink = (*archiveSink)(nil)

// dedupCancelEvery is cancelEvery's default: often enough that a stop waits for a few thousand
// rows at most, rarely enough that the check costs nothing next to the rows.
const dedupCancelEvery = 4096

func newArchiveSink(ctx context.Context, arch *db.ArchiveTable, table, schedd string, store replicate.CursorStore, m *Metrics, log *slog.Logger, onReset func(), budget *identityBudget) (*archiveSink, error) {
	cur, err := store.Load()
	if err != nil {
		return nil, err
	}
	if budget == nil {
		budget = newIdentityBudget(defaultIdentityBudget)
	}
	s := &archiveSink{arch: arch, table: table, schedd: schedd, store: store, metrics: m, log: log, onReset: onReset,
		syncData: archiveSync(arch), cur: cur, batchLimit: catchupBatchBytes, budget: budget,
		identityChunk: identityReserveChunk, ctx: ctx, cancelEvery: dedupCancelEvery,
		drainAge: catchupDrainAge, now: time.Now, appendAd: arch.AppendDeferred}
	s.startCatchup() // a sink starts in catch-up, as after BeginSession
	return s, nil
}

// archiveSync returns the durability step Flush runs before it commits a cursor. Appends are
// deferred (db.ArchiveTable.AppendDeferred), so this is what makes them durable: the archive's
// Flush returns once every append before it is on disk. Committing the cursor only after it
// keeps the cursor from getting ahead of the archive across a crash, and a catch-up pays one
// sync per flush instead of one per record.
func archiveSync(arch *db.ArchiveTable) func() error { return arch.Flush }

// probeBudget is how many records of a Reset replay are checked by exact query before the sink
// loads the identity set instead.
const probeBudget = 256

// catchupBatchBytes is how much memory a resume's catch-up may hold in its skip-ahead buffer, per
// (schedd, table) sink.
//
// The bound is bytes, not records: 256 buffered history ads and 256 buffered job_metrics samples
// are very different amounts of memory, and memory is what has to stay bounded. A history ad of
// ~110 attributes costs about 15 KiB decoded and a job_metrics sample under 2 KiB, so 4 MiB is a
// batch of roughly 270 of the former or 2000 of the latter: an overlap of 150k history records
// costs about 550 probes, well under a second, where a probe per record costs 150k queries at
// about a millisecond each -- two and a half minutes, repeated on every hub restart for an AP
// whose cursor is stuck. Raising it buys less and less, and the memory is held by every sink
// catching up at once (three archive tables per AP).
//
// The buffered ads are not copies. The stream allocated them to deliver them and the archive would
// have taken them a moment later; buffering holds them past the point where they would otherwise
// be collected. approxAdBytes measures them (approximately, and deliberately on the high side).
const catchupBatchBytes = 4 << 20

// catchupDrainAge is how long a resume's catch-up may hold a partly filled batch across flushes.
//
// A flush commits the cursor, and a cursor may not cover a buffered record, so a flush that drained
// the batch every time -- once a second -- also probed its tail once a second. A catch-up slower
// than a batch a second then cost a probe per second per stream instead of one per batch: on a hub
// where a probe is slow, twelve APs catching up kept the probes running back to back. A flush now
// commits only the cursor of what has been drained, and drains a batch only once it has waited this
// long, so the cursor still advances on a slow stream and a catch-up costs one probe per batch or
// per this interval, whichever is fewer. A session's end drains whatever is left (EndSession).
const catchupDrainAge = 30 * time.Second

// bytesPerIdentity is what one entry of the identity set costs, measured by
// BenchmarkJobMetricsIdentitySet: 73 MiB at a million entries and 276 MiB at five million, i.e.
// 58-77 bytes per entry for the map alone.
const bytesPerIdentity = 80

// BeginSession starts from the committed cursor: a cursor a failed session left uncommitted is
// discarded, since the session re-delivers what it covers. (appended is kept: those appends still
// need their sync before any cursor that follows them.)
func (s *archiveSink) BeginSession() {
	s.nextCur, s.nextCurRecv, s.failed = nil, s.committedRecv, nil
	s.startCatchup()
	// The records past the committed cursor are re-delivered; their twins are counted as they come.
	s.window.forgetAfter(s.committedRecv)
	if s.cleanResume() {
		// Nothing past the committed cursor is in the hub: no record of the resume is held.
		s.skipAhead, s.pastBoundary = false, true
		s.cleanResumes++
		return
	}
	// A session that probes has to find the frontier again. The one this process saw is stale:
	// records handled since -- by a session that failed with appends its cursor does not cover --
	// lie past the cursor, and a later session that ends short of them, committing a cursor that
	// covers everything IT handled, must not leave the session after it judged clean.
	s.frontier = false
}

// cleanResume reports whether a resume from the committed cursor can re-deliver nothing the hub
// holds, so its catch-up needs no dedup at all.
//
// It can when this process has seen where the hub's copy of the stream ends (frontier) and the
// committed cursor covers every record it has handled since. The frontier must have been seen in
// an unbroken run of clean sessions: a session that is not clean clears it (BeginSession). A resume delivers exactly the records
// after the cursor (each catch-up record carries the cursor just past it); this sink is the only
// writer of its AP's records into its archive; and every record it appended or found held lies at
// or before the cursor. A record past it is therefore one nobody has appended -- unless an earlier
// process appended it, which is what frontier rules out: the boundary it found, or the Synced it
// reached, is past everything an earlier process left.
//
// This is the common reconnect: the session ended, its final flush committed the cursor of the
// last record, and the next session starts there. Without it the first batch of every reconnect
// cost a tail probe that missed, then a probe of its first record without the timestamp that lets
// zone maps prune -- the most expensive probe the sink makes -- to find a boundary that is the
// cursor itself.
//
// Anything else falls back to the probes: a spoke too old to put cursors on catch-up records, a
// session that failed with appends its cursor does not cover, a Reset replay not yet finished, and
// every stream's first session after the hub starts.
func (s *archiveSink) cleanResume() bool {
	return s.frontier && s.handled <= s.committedRecv
}

// EndSession drains what the session left buffered, makes it durable and commits the cursor that
// covers it, then drops the catch-up state. The runner flushes before it calls EndSession, but a
// flush leaves a young batch buffered (see catchupDrainAge), and dropping it would throw the work
// away for the next session to repeat. A failure here commits nothing: the next session re-delivers.
func (s *archiveSink) EndSession() {
	if s.failed == nil && len(s.batch) > 0 {
		if err := s.flushDrained(true); err != nil {
			_ = s.fail(err)
			s.log.Warn("federate: draining a catch-up batch at the end of a session",
				"table", s.table, "schedd", s.schedd, "err", err)
		}
	}
	s.endCatchup()
}

// fail records err as the session's failure and drops the uncommitted cursor.
func (s *archiveSink) fail(err error) error {
	s.nextCur = nil
	if s.failed == nil {
		s.failed = err
	}
	return err
}

// startCatchup arms the catch-up checks. It starts in skip-ahead: a session begins by resuming
// from the committed cursor, and only a Reset that arrives afterwards turns it into a full replay.
func (s *archiveSink) startCatchup() {
	s.releaseIdentities()
	s.catchup, s.full, s.probes, s.remaining, s.setLoaded = true, false, 0, map[[16]byte]int{}, false
	s.setGaveUp, s.floorOK = false, false
	s.skipAhead, s.pastBoundary = true, false
	s.batch, s.batchBytes, s.batchProbes, s.batchCur, s.batchRecv = nil, 0, 0, nil, nil
}

// endCatchup drops the catch-up state. Any records still buffered are dropped with it, so every
// caller drains the batch first (the drain is what appends them, and no cursor covering them is
// committed until it has: see flush).
func (s *archiveSink) endCatchup() {
	s.releaseIdentities()
	s.catchup, s.full, s.probes, s.remaining, s.setLoaded = false, false, 0, nil, false
	s.setGaveUp, s.floorOK = false, false
	s.skipAhead, s.pastBoundary = false, false
	s.batch, s.batchBytes, s.batchCur, s.batchRecv = nil, 0, nil, nil
}

func (s *archiveSink) Apply(c replicate.Change) error {
	if s.failed != nil {
		return fmt.Errorf("federate: %s from %s: an earlier change failed this session: %w", s.table, s.schedd, s.failed)
	}
	if err := s.apply(c); err != nil {
		return s.fail(err)
	}
	return nil
}

func (s *archiveSink) apply(c replicate.Change) error {
	if err := s.applyChange(c); err != nil {
		return err
	}
	// A record handled now (not buffered) joins the twin window; a buffered one joins when its
	// batch is drained.
	if c.Kind == replicate.KindUpsert && !s.buffered {
		if key, _, ok := twinKey(s.table, c.Ad); ok {
			s.window.add(key, s.recv)
		}
	}
	return nil
}

func (s *archiveSink) applyChange(c replicate.Change) error {
	s.buffered = false
	if c.Kind == replicate.KindUpsert {
		// Numbered on arrival, and counted as handled at once: a record only buffered so far is
		// one no committed cursor covers either, which is what cleanResume has to know.
		s.recv++
		s.handled = s.recv
	}
	switch c.Kind {
	case replicate.KindUpsert:
		if c.Ad == nil { // undecodable: nothing to append
			s.metrics.Undecodable.WithLabelValues(s.table, s.schedd).Inc()
			break
		}
		c.Ad.InsertAttrString(ScheddNameAttr, s.schedd)
		if s.full && s.floorOK {
			if v, ok := c.Ad.EvaluateAttrNumber(floorAttr(s.table)); ok && v < s.floor {
				s.metrics.BelowRetention.WithLabelValues(s.table, s.schedd).Inc()
				break
			}
		}
		if s.skipAhead {
			s.buffer(c)
			if s.batchBytes >= s.batchLimit {
				if err := s.drainBatch(); err != nil {
					return err
				}
			}
			break
		}
		if s.catchup && !s.pastBoundary {
			var held, decided bool
			var err error
			if s.full {
				held, _, err = s.held(c)
			} else { // a resume past its skip-ahead: see resumeHeld
				held, decided, err = s.resumeHeld([]replicate.Change{c})
			}
			if err != nil {
				return err
			}
			if held {
				s.metrics.DedupHits.WithLabelValues(s.table, s.schedd).Inc()
				break
			}
			if decided {
				s.pastBoundary, s.frontier = true, true
			}
		}
		if err := s.appendRecord(c.Ad); err != nil {
			return err
		}
	case replicate.KindReset:
		if err := s.flushDrained(true); err != nil {
			return err
		}
		s.frontier = false // until the replay reaches Synced
		s.window.reset()   // the replay starts the stream over
		if err := clearCursor(s.store, &s.mu, &s.cur); err != nil {
			return err
		}
		s.startCatchup() // a replay of everything retained: all of it may already be here
		s.full = true
		// A full replay is not a prefix of what the hub holds, so there is no boundary to skip to
		// and every record is checked (by probe, then by the identity set).
		s.skipAhead = false
		if err := s.loadFloor(); err != nil {
			return err
		}
		s.metrics.Resets.WithLabelValues(s.table, s.schedd).Inc()
		if s.onReset != nil {
			s.onReset()
		}
	case replicate.KindSynced:
		if err := s.drainBatch(); err != nil { // before endCatchup drops what is buffered
			return err
		}
		s.endCatchup()
		s.frontier = true // everything up to here is held or appended, and the live tail is new
	case replicate.KindDelete, replicate.KindGap:
		// append-only: nothing to remove
	}
	if len(c.Cursor) > 0 {
		// A cursor covers every change before it, so while records are buffered it waits for them
		// to be drained (drainBatch promotes it).
		if len(s.batch) > 0 {
			s.batchCur, s.batchCurRecv = c.Cursor, s.recv
		} else {
			s.nextCur, s.nextCurRecv = c.Cursor, s.recv
		}
	}
	if c.Kind == replicate.KindSynced {
		return s.flush()
	}
	return nil
}

// ApplyUndecodable takes an upsert whose ad could not be decoded (cedarsync.UndecodableSink): it is
// counted and skipped.
func (s *archiveSink) ApplyUndecodable(c replicate.Change, _ error) error {
	c.Kind, c.Ad = replicate.KindUpsert, nil
	return s.Apply(c)
}

// held reports whether c's record matches one the hub held before this catch-up that no earlier
// record of the catch-up matched, and consumes that match. decided is false for a record with no
// identity: nothing can be said about it, so it is appended, and it says nothing about where a
// resume's boundary is either.
func (s *archiveSink) held(c replicate.Change) (held, decided bool, err error) {
	id, ok := archiveIdentity(s.table, c.Ad)
	if !ok {
		s.metrics.MissingIdentity.WithLabelValues(s.table, s.schedd).Inc()
		s.log.Debug("federate: archive record has no identity; appended without dedup",
			"table", s.table, "schedd", s.schedd, "key", c.Key)
		return false, false, nil
	}
	d := id.digest()
	n, known := s.remaining[d]
	if !known && !s.setLoaded {
		if s.full && s.probes >= probeBudget && !s.setGaveUp {
			if err := s.loadIdentities(); err != nil {
				return false, true, err
			}
		}
		if s.setLoaded {
			n = s.remaining[d]
		} else {
			s.probes++
			if n, err = s.countHeld(id); err != nil {
				return false, true, err
			}
		}
	}
	if n == 0 {
		s.remaining[d] = 0
		return false, true, nil
	}
	s.remaining[d] = n - 1
	return true, true, nil
}

// appendRecord appends one record and counts it.
func (s *archiveSink) appendRecord(ad *classad.ClassAd) error {
	if err := s.appendAd(ad); err != nil {
		// A record nested deeper than the archive can hold is refused the same way on every
		// replay, so failing the session on it would wedge this source at that record. A spoke
		// on the same storage could not have stored it either; this guards a spoke that can.
		if errors.Is(err, db.ErrTooDeep) {
			s.metrics.TooDeep.WithLabelValues(s.table, s.schedd).Inc()
			return nil
		}
		return err
	}
	s.appended = true
	s.metrics.EventsApplied.WithLabelValues(s.table, s.schedd, "upsert").Inc()
	return nil
}

// buffer holds c for the skip-ahead batch.
func (s *archiveSink) buffer(c replicate.Change) {
	if len(s.batch) == 0 {
		s.batchSince = s.now()
	}
	s.batch = append(s.batch, c)
	s.batchRecv = append(s.batchRecv, s.recv)
	s.buffered = true
	s.batchBytes += changeOverheadBytes + len(c.Key) + len(c.Cursor) + approxAdBytes(c.Ad)
}

// changeOverheadBytes is what one buffered replicate.Change costs beyond its ad: the struct in the
// slice and the headers of the key and cursor it carries.
const changeOverheadBytes = 160

// drainBatch decides what to do with the records a resume's catch-up has buffered, and is where
// the skip-ahead happens.
//
// What makes one probe stand for a whole batch: an archive is append-only, which forces it into a
// SINGLE shard (collections/retention.go, collections/watch.go and collections/parallel_ordered.go
// in the classad module all take that as given), so a catch-up streams its records in append order
// with no interleaving between shards, and the spoke's planCatchup resets the session with
// WatchResetRetention when the cursor has fallen below the spoke's append floor rather than
// silently skipping the gap. The records the hub already holds are therefore a PREFIX of what the
// resume delivers, and finding the boundary is the whole job: if the hub holds the LAST record of
// a batch it holds everything before it too, and the batch can be dropped without a probe for any
// other record of it. (The spoke's own history tailer recovers on the same argument: "once a
// record is NOT present every later record is new" -- see scheddsync.HistorySync.)
//
// The holes in that prefix are holes that have to stay holes. A record the hub refused as too
// deeply nested, or could not decode, is skipped permanently and would be refused again. A record
// the hub's retention evicted must not be re-appended -- re-appending it would make the oldest
// data the newest and evict other APs at the next rotation, which is exactly what the Reset path's
// BelowRetention floor prevents. A transient append error cannot leave a hole: it returns, fails
// the session, and the uncommitted cursor has the whole range re-delivered.
//
// Repeated identities: an identity is not unique, and a dropped batch's records are never counted
// against the hub's copies of them. That is right for the dropped records themselves -- the whole
// batch is prefix, so all of them are held, and counting them could only have dropped them -- but
// it means a LATER record of an identity whose earlier occurrences were dropped would be matched
// against copies the prefix already accounts for. That is why nothing after the boundary is probed
// at all: by the prefix property every record after it is new, so probing there would be not
// merely wasteful but wrong. For the same reason the records up to the boundary are not checked by
// count either: a count would include the copies of an identity in dropped batches and before the
// cursor (the CHECKPOINT and COMMON epoch records of a run instance straddling either), and drop a
// new record on them. They are checked for presence instead, by identity and timestamp (see
// resumeHeld), and the first one the hub does not hold ends the probing for good.
func (s *archiveSink) drainBatch() error {
	buf, recvs, cur, curRecv := s.batch, s.batchRecv, s.batchCur, s.batchCurRecv
	s.batch, s.batchBytes, s.batchCur, s.batchRecv = nil, 0, nil, nil
	if len(buf) == 0 {
		return nil
	}
	if err := s.drain(buf); err != nil {
		return err
	}
	// Only now: while the batch is probed its own records are counted from the batch.
	for i, c := range buf {
		if key, _, ok := twinKey(s.table, c.Ad); ok {
			s.window.add(key, recvs[i])
		}
	}
	if len(cur) > 0 {
		s.nextCur, s.nextCurRecv = cur, curRecv
	}
	return nil
}

func (s *archiveSink) drain(buf []replicate.Change) error {
	// The probe point is the last buffered record that can be probed exactly (holdsTail). It is
	// normally the last record of the batch; a trailing record that cannot be probed leaves the
	// few records after the probe point to the exact path rather than giving up the skip.
	probe := len(buf) - 1
	for probe >= 0 && !probeable(s.table, buf[probe].Ad) {
		probe--
	}
	exactFrom := 0
	if probe >= 0 {
		s.batchProbes++
		held, err := s.holdsTail(buf[:probe+1])
		if err != nil {
			return err
		}
		if held {
			s.metrics.DedupHits.WithLabelValues(s.table, s.schedd).Add(float64(probe + 1))
			exactFrom = probe + 1
		} else {
			// The hub does not hold the probe point, so the boundary is at or before it and
			// nothing later in this catch-up is held either.
			s.skipAhead = false
			if exactFrom, err = s.narrowBoundary(buf[:probe]); err != nil {
				return err
			}
		}
	}
	for i := exactFrom; i < len(buf); i++ {
		c := buf[i]
		if !s.pastBoundary {
			held, decided, err := s.resumeHeld(buf[:i+1])
			if err != nil {
				return err
			}
			if held {
				s.metrics.DedupHits.WithLabelValues(s.table, s.schedd).Inc()
				continue
			}
			// A record with no identity says nothing about where the boundary is: append it, but
			// keep checking the ones that follow.
			if decided {
				s.pastBoundary, s.skipAhead, s.frontier = true, false, true
			}
		}
		if err := s.appendRecord(c.Ad); err != nil {
			return err
		}
	}
	return nil
}

// boundarySteps are the strides narrowBoundary walks a boundary batch in, coarse then fine.
var boundarySteps = []int{32, 4}

// narrowBoundary finds, in the records of a batch before a probe point the hub does not hold,
// where the boundary falls, and returns where the exact per-record path has to start: every record
// before it is held and has been dropped.
//
// It applies the batch's own argument at a finer grain. The held records are a prefix, so if the
// hub holds the last probeable record of a stride it holds the whole stride, which is dropped on
// one probe; the first stride whose last record is missing holds the boundary, and is walked again
// at the next, finer stride. Without this the exact path started at the top of the batch and probed
// every held record before the boundary one at a time, with a probe that cannot be narrowed by
// timestamp (it counts an identity's occurrences at any time) and so consults every segment's
// index: a batch of a few hundred history records, or a couple of thousand samples, cost that many
// of the most expensive probe there is. Now it costs about len/32 + 8 tail probes and at most 4
// exact ones.
//
// The stride probes are tail probes, wrong only in the same direction as the batch probe and for
// the same reason. Each stride walks forward, so it probes at most one point past the boundary.
func (s *archiveSink) narrowBoundary(buf []replicate.Change) (int, error) {
	start, end := 0, len(buf)
	for _, step := range boundarySteps {
		for start+step < end {
			p := start + step - 1
			for p >= start && !probeable(s.table, buf[p].Ad) {
				p--
			}
			if p < start {
				break // nothing here to probe: leave it to the finer stride, then the exact path
			}
			s.batchProbes++
			held, err := s.holdsTail(buf[:p+1])
			if err != nil {
				return 0, err
			}
			if !held {
				end = p // the boundary is at or before p
				break
			}
			s.metrics.DedupHits.WithLabelValues(s.table, s.schedd).Add(float64(p + 1 - start))
			start = p + 1
		}
	}
	return start, nil
}

// holdsTail reports whether the hub already holds the last record of upto, the probe point of a
// skip-ahead batch (or of a stride of one) -- the one probe that condemns or spares every record
// before it.
//
// It may only be wrong in one direction. Saying "not held" of a record the hub holds costs the
// batch its skip: its records go through the exact per-record path, which is what they would have
// got anyway. Saying "held" of a record the hub does NOT hold drops every record before it,
// including new ones past the boundary, and nothing re-delivers them. So the probe asks for more
// than the identity: narrowed by the record's retention timestamp, a false "held" needs a held
// record matching on identity AND timestamp -- a record indistinguishable from this one, not
// merely a sibling of it. Two CHECKPOINT records of one run instance share an identity but not,
// as a rule, the second they were written in.
//
// When they do, the batch itself says so: if k records up to and including the probe point are
// indistinguishable from it, the hub holds the probe point only if it holds k of them -- one held
// twin is not enough. Twins on either side of a batch boundary, or of the committed cursor, are
// beyond what the batch can see: the hub cannot tell which of two identical records it holds.
//
// Only presence matters, so the probe stops once it has found k. The archive is read newest first,
// and the record at the tail of a held batch is normally recent -- the overlap is what the last
// session appended -- so the matches come early and the older segments, which a full count would
// go on to consult one by one, are never touched.
func (s *archiveSink) holdsTail(upto []replicate.Change) (bool, error) {
	return s.holdsAt(probeTail, upto)
}

// resumeHeld reports whether the hub holds the last record of upto, a resume's record before its
// boundary, the records before it in upto being the rest of its batch. decided is false for a
// record with no identity, as for held.
//
// A resume asks whether the hub holds THIS record, which is not what held answers. held counts an
// identity's copies in the hub and drops a record while the count lasts: right for a full replay,
// which re-delivers every copy the hub was ever sent, and wrong for a resume, which starts at the
// committed cursor -- the copies before the cursor are counted and never re-delivered to use the
// count up. A run instance's CHECKPOINT epoch records share one identity, so a crash committing
// the cursor between two of them made the restarted hub drop the second as held. A resume's check
// is holdsAt's instead: the record's identity and timestamp, with its twins in the batch counted.
// Only a record with no timestamp to narrow by falls back to held.
func (s *archiveSink) resumeHeld(upto []replicate.Change) (held, decided bool, err error) {
	c := upto[len(upto)-1]
	if !probeable(s.table, c.Ad) {
		return s.held(c)
	}
	h, err := s.holdsAt(probeRecord, upto)
	return h, true, err
}

// holdsAt is holdsTail for a probe of the given kind.
func (s *archiveSink) holdsAt(kind string, upto []replicate.Change) (bool, error) {
	c := upto[len(upto)-1]
	id, ok := archiveIdentity(s.table, c.Ad)
	if !ok {
		return false, nil
	}
	term, ok := retentionTerm(s.table, c.Ad)
	if !ok {
		return false, nil
	}
	lead := term
	if id.pins(floorAttr(s.table)) {
		lead = "" // the identity already pins it (job_metrics' SampleTime)
	}
	// The probe point's twins: those handled before this batch, and those in it up to the point.
	key, _, _ := twinKey(s.table, c.Ad)
	want, d := s.window.count(key), id.digest()
	for _, o := range upto {
		if o.Ad == nil {
			continue
		}
		if oterm, ok := retentionTerm(s.table, o.Ad); !ok || oterm != term {
			continue
		}
		if oid, ok := archiveIdentity(s.table, o.Ad); ok && oid.digest() == d {
			want++
		}
	}
	n, err := s.probe(kind, id.probeConstraint(s.schedd, lead), want)
	return n >= want, err
}

// probeable reports whether a record can be probed exactly enough to skip a batch on: it needs an
// identity and the retention timestamp that narrows the probe. A spoke old enough to write epoch
// records without EpochWriteDate has none, and its records are checked one at a time as before.
func probeable(table string, ad *classad.ClassAd) bool {
	if ad == nil {
		return false
	}
	if _, ok := archiveIdentity(table, ad); !ok {
		return false
	}
	_, ok := retentionTerm(table, ad)
	return ok
}

// retentionTerm is the constraint term pinning a record's floorAttr value (EnteredHistoryTime,
// EpochWriteDate for epochs, SampleTime for samples), for the narrowed batch-tail probe. A record
// without that attribute has no term, and does not get skipped by batch.
func retentionTerm(table string, ad *classad.ClassAd) (string, bool) {
	attr := floorAttr(table)
	v, ok := ad.EvaluateAttrNumber(attr)
	if !ok {
		return "", false
	}
	return attr + " == " + numberLit(v), true
}

// numberLit writes v as a ClassAd literal, as an integer when it is one: the attribute is a
// timestamp, the hub stores it as the spoke wrote it, and an integer literal compares equal to it
// either way (ClassAd == promotes). A value that is not exactly an integer keeps full precision.
func numberLit(v float64) string {
	if v == math.Trunc(v) && math.Abs(v) < 1<<53 {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// countHeld counts the hub's records of id for this schedd.
func (s *archiveSink) countHeld(id recordIdentity) (int, error) {
	return s.probe(probeRecord, id.constraint(s.schedd), 0)
}

// Kinds of dedup probe, for the metrics.
const (
	probeTail        = "tail"
	probeRecord      = "record"
	probeIdentitySet = "identity_set"
)

// probe counts the hub's records matching constraint, stopping at limit (0 for no limit), and
// accounts for the query in the dedup probe metrics.
//
// It waits for one of the hub's probe slots first (see probeGate). It reads a single numeric
// column of each match rather than decoding whole ads: the count is all it needs, and a whole ad
// from a columnar segment is rebuilt from every one of its block's streams.
func (s *archiveSink) probe(kind, constraint string, limit int) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	asked := time.Now()
	if err := s.gate.acquire(s.ctx); err != nil {
		return 0, err
	}
	defer s.gate.release()
	start := time.Now()
	var st collections.ScanStats
	n, err := s.scan(constraint, []string{floorAttr(s.table)}, &st, nil, limit)
	s.observeProbe(kind, start.Sub(asked), time.Since(start), &st)
	return n, err
}

// scan runs a projected query, handing each row to fn (when set; false stops the scan), and
// returns how many rows it read, stopping after limit rows when limit > 0. It checks the runner's
// context every cancelEvery rows.
func (s *archiveSink) scan(constraint string, attrs []string, st *collections.ScanStats, fn func([]classad.Value) bool, limit int) (int, error) {
	seq, err := s.arch.QueryProjectStats(constraint, attrs, st)
	if err != nil {
		return 0, err
	}
	n := 0
	for vals := range seq {
		n++
		if (fn != nil && !fn(vals)) || (limit > 0 && n >= limit) {
			break
		}
		if n%s.cancelEvery == 0 {
			if err := s.ctx.Err(); err != nil {
				return n, err
			}
		}
	}
	return n, nil
}

// observeProbe adds one probe to the dedup probe metrics.
func (s *archiveSink) observeProbe(kind string, wait, took time.Duration, st *collections.ScanStats) {
	m := s.metrics
	m.DedupProbes.WithLabelValues(s.table, s.schedd, kind).Inc()
	m.DedupProbeSeconds.WithLabelValues(s.table, s.schedd, kind).Add(took.Seconds())
	m.DedupProbeWaitSeconds.WithLabelValues(s.table, s.schedd, kind).Add(wait.Seconds())
	m.DedupProbeSegments.WithLabelValues(s.table, s.schedd, kind).Add(float64(segmentsTouched(st)))
	m.DedupProbeRecords.WithLabelValues(s.table, s.schedd, kind).Add(float64(st.RecordsVisited))
}

// segmentsTouched is how many segments a scan actually reached: those whose index it consulted or
// that it walked. An indexed scan counts every segment its zone maps leave as "scanned" before it
// starts, so for one that stops early -- a tail probe at its first match -- that count says what it
// might have read, not what it did.
func segmentsTouched(st *collections.ScanStats) int {
	if n := st.SegmentsIndexed + st.SegmentsIndexSkipped + st.SegmentsUnindexed; n > 0 {
		return n
	}
	return st.SegmentsScanned
}

// loadIdentities counts every identity this schedd has in the hub archive, for the identities
// this catch-up has not met yet. One it has met keeps its running count: the scan would also see
// the records the catch-up appended, and those are not "held before".
//
// The scan counts straight into s.remaining and the identities already met are set aside first.
// There are at most probeBudget of those (the replay probes one record at a time until the budget
// is spent), so setting them aside is cheap, and the sink never holds a second copy of the whole
// set to copy out of.
//
// The load is bounded by the hub-wide identityBudget, reserved a chunk at a time as the set grows.
// When the budget refuses, the set is abandoned -- what this sink reserved is returned,
// s.remaining goes back to what it was, and the replay returns to one query per record for this
// catch-up -- rather than grown until the daemon is killed.
func (s *archiveSink) loadIdentities() error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	// The load is the largest scan a sink makes, minutes on a big AP. It takes a slot of its own
	// gate, not a probe slot: a probe -- an EndSession drain's among them -- never waits behind it.
	asked := time.Now()
	if err := s.loadGate.acquire(s.ctx); err != nil {
		return err
	}
	start := time.Now()
	met := s.remaining
	loaded := make(map[[16]byte]int, len(met))
	s.remaining = loaded
	gaveUp := false
	var st collections.ScanStats
	_, err := s.scan(scheddConstraint(s.schedd), identityAttrs(s.table), &st, func(vals []classad.Value) bool {
		id, ok := identityFromValues(s.table, vals)
		if !ok {
			return true
		}
		loaded[id.digest()]++
		if len(loaded) > s.identityHeld && !s.reserveIdentities() {
			gaveUp = true
			return false
		}
		return true
	}, 0)
	s.loadGate.release()
	s.observeProbe(probeIdentitySet, start.Sub(asked), time.Since(start), &st)
	if err != nil || gaveUp {
		// Stopping, or over the budget: put back what the replay had.
		s.releaseIdentities()
		s.remaining = met
		if err != nil {
			return err
		}
		s.setGaveUp = true
		s.log.Warn("federate: the hub's identity budget cannot hold this AP's set; probing the replay instead",
			"table", s.table, "schedd", s.schedd, "loaded", len(loaded),
			"budget_identities", s.budget.limit, "approx_bytes_per_identity", bytesPerIdentity)
		return nil
	}
	for d, n := range met {
		loaded[d] = n
	}
	s.setLoaded = true
	s.setLoads++
	s.log.Info("federate: catch-up is a full replay; loaded the hub's identities for it",
		"table", s.table, "schedd", s.schedd, "identities", len(loaded))
	return nil
}

// reserveIdentities takes another chunk of the hub's budget for this sink's set.
func (s *archiveSink) reserveIdentities() bool {
	if !s.budget.reserve(s.identityChunk) {
		return false
	}
	s.identityHeld += s.identityChunk
	return true
}

// releaseIdentities returns this sink's whole reservation. Idempotent: the sink's set is dropped
// at both ends of a catch-up and on give-up, and only the first call gives anything back.
func (s *archiveSink) releaseIdentities() {
	s.budget.release(s.identityHeld)
	s.identityHeld = 0
}

// floorAttr is the time attribute a replayed record is compared to the hub's retained floor by.
func floorAttr(table string) string {
	switch table {
	case TableEpochHistory:
		return "EpochWriteDate"
	case TableJobMetrics:
		return "SampleTime"
	}
	return "EnteredHistoryTime"
}

// loadFloor reads, when the archive's cap has dropped data, the oldest floorAttr value the hub
// holds for this schedd.
func (s *archiveSink) loadFloor() error {
	s.floorOK = false
	if !retentionDropped(s.arch) {
		return nil
	}
	attr := floorAttr(s.table)
	rows, err := s.arch.Aggregate(scheddConstraint(s.schedd), nil, []db.AggSpec{{Func: db.AggMin, Arg: attr}})
	if err != nil {
		return fmt.Errorf("federate: reading the oldest retained %s of %s: %w", attr, s.schedd, err)
	}
	if len(rows) == 0 || len(rows[0].Values) == 0 {
		return nil
	}
	v, err := strconv.ParseFloat(rows[0].Values[0], 64)
	if err != nil {
		return nil // undefined: the hub holds nothing of this schedd's to compare with
	}
	s.floor, s.floorOK = v, true
	s.log.Info("federate: replaying into a capped archive; records older than the hub retains are skipped",
		"table", s.table, "schedd", s.schedd, "attr", attr, "floor", v)
	return nil
}

// retentionDropped reports whether an archive's retention has (or may have) dropped records: it is
// capped by segment count or bytes and occupies the band a rotation leaves it in, or it is capped
// by age, which drops whatever ages out.
func retentionDropped(a *db.ArchiveTable) bool {
	r := a.Retention()
	if r.MaxAge > 0 {
		return true
	}
	st := a.Stats()
	if st.Segments == 0 {
		return false
	}
	if r.MaxSegments > 0 && st.Segments >= r.MaxSegments {
		return true
	}
	if r.MaxBytes <= 0 {
		return false
	}
	// A size pass is triggered by the ceiling but frees down to the low mark, so an archive that
	// has evicted sits anywhere in [TargetBytes, MaxBytes] rather than parked against the cap.
	// Occupancy alone therefore no longer says which side of its first eviction an archive is on,
	// and the test has to take the whole band. That over-reports only while an archive grows
	// through the band for the first time, and over-reporting costs at most a replayed record
	// older than anything the hub holds for that AP being skipped rather than appended.
	low := r.TargetBytes
	if low <= 0 || low > r.MaxBytes {
		low = r.MaxBytes
	}
	return st.UsedBytes+st.UsedBytes/int64(st.Segments) > low
}

// Flush makes the appends since the last flush durable (once, not per record) and only then
// commits the cursor of the last applied change, so a committed cursor never covers an append a
// crash could lose. A failed sync drops the cursor and commits none for the rest of the session.
func (s *archiveSink) Flush() error {
	if s.failed != nil {
		return s.failed
	}
	if err := s.flush(); err != nil {
		return s.fail(err)
	}
	return nil
}

func (s *archiveSink) flush() error { return s.flushDrained(false) }

// flushDrained is flush, draining the skip-ahead batch first when force is set or the batch has
// waited catchupDrainAge. A batch left buffered is not lost: the cursor committed here never covers
// it (see apply), so a crash re-delivers it.
func (s *archiveSink) flushDrained(force bool) error {
	if len(s.batch) > 0 && (force || s.now().Sub(s.batchSince) >= s.drainAge) {
		if err := s.drainBatch(); err != nil {
			return err
		}
	}
	if s.appended {
		if err := s.syncData(); err != nil {
			return fmt.Errorf("federate: syncing %s appends from %s: %w", s.table, s.schedd, err)
		}
		s.appended = false
	}
	if len(s.nextCur) == 0 {
		return nil
	}
	cur := s.nextCur
	s.nextCur = nil
	if err := s.Commit(cur); err != nil {
		return err
	}
	s.committedRecv = s.nextCurRecv
	return nil
}

func (s *archiveSink) Commit(cursor []byte) error {
	if len(cursor) == 0 {
		return nil
	}
	if err := s.store.Save(cursor); err != nil {
		return err
	}
	s.mu.Lock()
	s.cur = append([]byte(nil), cursor...)
	s.mu.Unlock()
	return nil
}

func (s *archiveSink) Cursor() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]byte(nil), s.cur...)
}
