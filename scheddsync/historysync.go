package scheddsync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
)

// EnteredHistoryAttr is stamped on every archived record with the Unix time (seconds) the
// job entered the schedd's history file -- its terminal-status transition (EnteredCurrentStatus),
// falling back to CompletionDate, then the ingest clock (see enteredHistoryTime). This is the
// job's own "when did it leave the queue into history" time, not when htcondordb read it, so
// it survives a backlog drain or re-sync. It is always overwritten on ingest, since the
// schedd lets a user set any non-system attribute. It is a zone-mapped index on the archive (see the
// ArchiveConfig in cmd/htcondordb), so a time-range query such as
// `WHERE EnteredHistoryTime > <now-86400>` prunes whole segments instead of scanning.
const EnteredHistoryAttr = "EnteredHistoryTime"

// bannerPrefix terminates each record in an HTCondor history file: a line like
// "*** Offset = N ClusterId = C ProcId = P ...". The attributes of the completed job
// precede it as old-ClassAd "Attr = Value" lines.
var bannerPrefix = []byte("*** ")

// HistorySync tails a schedd history file and appends each completed job to an archive
// table. It follows the file across rotation (HTCondor renames the current history file
// aside and starts a fresh one), holding the open file which survives the rename, draining
// it, then switching to the new file (detected via os.SameFile).
//
// It resumes durably across restarts: after each batch it records how far into which file it
// read. On restart it re-reads from there and DEDUPS against the archive itself -- an
// appended job is one entry per (ClusterId, ProcId), so any record already present is
// skipped, and once a record is NOT present every later record is new (history is appended
// chronologically), so the dedup check turns off. This makes recovery robust even when the
// file rotated while we were down: it re-walks the rotation chain and simply skips what the
// archive already holds, never missing or duplicating a job.
type HistorySync struct {
	filename string
	archive  *db.ArchiveTable
	interval time.Duration
	// idleMax caps the backoff applied while the file is not moving.
	idleMax time.Duration
	// noNotify disables the filesystem watch, leaving the tailer purely timer-driven.
	noNotify bool
	log      *slog.Logger
	store    PositionStore
	now      func() time.Time // ingest-time clock; overridable in tests

	// The tailer is source-parameterized so the same append-only-file machinery
	// (offset resume, rotation chain, recovery dedup) serves both the completed-job
	// history file and the epoch (per-run-instance) file. Defaults are the history
	// behavior; NewJobEpochSync overrides them.
	kind          string                                // SyncStatus Kind: "history" | "job_epoch"
	keyConstraint func(*classad.ClassAd) (string, bool) // archive-query constraint uniquely identifying a record
	eventTime     func(*classad.ClassAd) (int64, bool)  // the record's event time (for EnteredHistoryTime); ok=false -> ingest clock

	file         *os.File    // current open handle (survives a rename of filename)
	fi           os.FileInfo // its FileInfo, for SameFile rotation detection
	offset       int64       // bytes consumed from file
	head         string      // fingerprint of file's first headLen bytes, saved with the position
	headLen      int64       // bytes head covers; recomputed until it reaches headFingerprintMax
	partial      []byte      // buffered bytes of an incomplete trailing record
	dedup        bool        // while true, skip records the archive already holds (recovery)
	started      bool        // whether restore() has run this process
	warnedNoFile bool        // whether we have logged that the history file is absent (log once)
	onResync     func(ResyncEvent)

	// lastArchiveCount is the archive's record count observed at the end of the previous
	// Poll. A drop to zero while it was non-zero means the archive was emptied under us -- an
	// admin `.truncate history` (from-scratch re-sync) or a manual wipe -- which triggers a
	// re-read of the history file from its head (see resyncFromTruncate). Touched only by the
	// single sync goroutine.
	lastArchiveCount int

	// resyncs / lastResync accumulate durability-gap events for the status snapshot; status
	// holds the latest published snapshot read lock-free by Status(). All written only from the
	// sync goroutine.
	resyncs    int64
	lastResync time.Time
	status     atomic.Pointer[SyncStatus]

	// tooDeep counts records skipped because a value in them nests deeper than the archive can
	// hold (db.ErrTooDeep). Published as SyncStatus.TooDeep.
	tooDeep atomic.Int64

	// resyncReq, when set (via Resync), makes the next Poll re-read the current history file from
	// its head, deduping against the archive -- so anything the archive is missing is back-filled
	// without duplicating or dropping the records it already retains (the archive commonly keeps
	// far more than the aggressively-rotated history files still hold).
	resyncReq atomic.Bool

	// truncReq hands an operator truncate (Truncate) to the Run goroutine, which performs it
	// between polls and closes the carried channel when done. exited is closed when Run returns,
	// so a Truncate against a stopped syncer fails instead of waiting.
	truncReq chan chan struct{}
	exited   chan struct{}
}

// Resync requests that the next Poll re-read the current history file from its head, deduping
// against the archive (missing records are appended; the archive's richer retained set is kept).
// Distinct from a `.truncate history` wipe. Safe to call from another goroutine.
func (s *HistorySync) Resync() { s.resyncReq.Store(true) }

// ResyncEvent reports that a durability gap was detected on restart: the history file the
// syncer was last reading has rotated out of retention entirely, so any completed jobs that
// finished after the last sync but before the oldest record still on disk are permanently
// lost from the source. It fires once, during recovery, so an operator can alert or trigger a
// fuller reconciliation from another source. The syncer still recovers everything that
// remains on disk (deduping against the archive) -- the event flags only the unrecoverable
// hole.
type ResyncEvent struct {
	// Reason is a short, machine-stable code for the gap.
	Reason string
	// OldestAvailableCompletion is the CompletionDate (Unix seconds) of the oldest record
	// still present on disk after the rotation, or 0 if it could not be read. Completed jobs
	// with a CompletionDate before this that were not yet synced are lost.
	OldestAvailableCompletion int64
}

// HistorySyncConfig configures a HistorySync.
type HistorySyncConfig struct {
	Filename     string        // path to the history file (required)
	PollInterval time.Duration // default 200ms
	// IdleMaxInterval caps the backoff applied while the file is not moving (default 2s).
	// Set equal to PollInterval to poll at a fixed rate.
	IdleMaxInterval time.Duration
	// DisableNotify turns off the filesystem watch that lets an idle tailer react before its
	// next scheduled poll. Polling is unaffected.
	DisableNotify bool
	Logger        *slog.Logger // default slog.Default()
	// Store, if set, durably records the resume position so a restart resumes instead of
	// re-appending the whole file, recovering across rotation via archive dedup.
	Store PositionStore
	// OnResync, if set, is called once during recovery when the history file the syncer was
	// last reading has rotated out of retention entirely (a durability gap -- completed jobs
	// were lost from the source). Recovery still proceeds against whatever remains on disk.
	OnResync func(ResyncEvent)
}

// historyPos is HistorySync's persisted resume point.
//
// Dev+Ino alone do not identify a file across a restart. Once retention deletes the saved file,
// the next file created on that filesystem can reuse its inode (a small dedicated history
// filesystem does this almost immediately), and resuming at Offset in the new file lands
// mid-record. Head is the SHA-256 (hex) of the file's first HeadLen bytes (at most
// headFingerprintMax), taken when the position was saved; restore trusts the position only if
// the file at that inode still starts with those bytes. Head is empty in positions saved before
// it existed.
type historyPos struct {
	File    fileIdentity `json:"file"`
	Offset  int64        `json:"offset"`
	Head    string       `json:"head,omitempty"`
	HeadLen int64        `json:"head_len,omitempty"`
}

// headFingerprintMax is how many leading bytes of a history file its fingerprint covers. Its
// first records name cluster/proc ids and timestamps, which no other history file repeats.
const headFingerprintMax = 4096

// boundaryWindow is how far before a saved offset restore looks for the banner line that must
// end there. A banner is one short line; a window holding no newline at all is not one.
const boundaryWindow = 16 << 10

// readHead returns up to n leading bytes of r (fewer if the file is shorter).
func readHead(r io.ReaderAt, n int64) ([]byte, error) {
	buf := make([]byte, n)
	m, err := r.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:m], nil
}

func fingerprint(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// headMatches reports whether the file at path starts with the HeadLen bytes fingerprinted as
// head. A file now shorter than HeadLen does not match.
func headMatches(path, head string, headLen int64) (bool, error) {
	f, err := os.Open(path) //nolint:gosec // operator-controlled history path
	if err != nil {
		return false, err
	}
	defer f.Close() //nolint:errcheck
	b, err := readHead(f, headLen)
	if err != nil {
		return false, err
	}
	return int64(len(b)) == headLen && fingerprint(b) == head, nil
}

// recordBoundaryProblem returns why off is not a place a history file can be resumed from, or ""
// if it is. A saved offset is 0 or just past a record's banner line (checkpoint saves the end of
// the last complete record), so the byte before it is a newline ending a "*** " line, and it is
// within the file.
func recordBoundaryProblem(path string, off int64) string {
	if off < 0 {
		return "negative offset"
	}
	if off == 0 {
		return ""
	}
	f, err := os.Open(path) //nolint:gosec // operator-controlled history path
	if err != nil {
		return err.Error()
	}
	defer f.Close() //nolint:errcheck
	fi, err := f.Stat()
	if err != nil {
		return err.Error()
	}
	if off > fi.Size() {
		return fmt.Sprintf("offset is beyond the end of the file (%d bytes)", fi.Size())
	}
	start := max(off-boundaryWindow, 0)
	buf := make([]byte, off-start)
	if _, err := f.ReadAt(buf, start); err != nil {
		return err.Error()
	}
	if buf[len(buf)-1] != '\n' {
		return "the byte before the offset is not a newline"
	}
	line := buf[:len(buf)-1]
	if i := bytes.LastIndexByte(line, '\n'); i >= 0 {
		line = line[i+1:]
	} else if start > 0 {
		return "the line ending at the offset is too long to be a record banner"
	}
	if !bytes.HasPrefix(line, bannerPrefix) {
		return "the line ending at the offset is not a record banner"
	}
	return ""
}

// NewHistorySync creates a syncer that appends completed jobs from cfg.Filename to
// archive. The file need not exist yet.
func NewHistorySync(archive *db.ArchiveTable, cfg HistorySyncConfig) *HistorySync {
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
	s := &HistorySync{
		filename: cfg.Filename, archive: archive, interval: interval, idleMax: idleMax,
		noNotify: cfg.DisableNotify, log: logger,
		store: cfg.Store, onResync: cfg.OnResync, now: time.Now,
		kind:          "history",
		keyConstraint: historyKeyConstraint,
		eventTime:     historyEventTime,
		truncReq:      make(chan chan struct{}),
		exited:        make(chan struct{}),
	}
	// Advertise the source from construction (see the note in NewJobSync) so History* attributes
	// appear in the first collector ad. NewJobEpochSync re-publishes after overriding kind.
	s.publishStatus(false)
	return s
}

// historyKeyConstraint identifies a completed-job record: one per (ClusterId, ProcId)
// in a schedd's history.
func historyKeyConstraint(ad *classad.ClassAd) (string, bool) {
	cid, ok1 := ad.EvaluateAttrInt("ClusterId")
	pid, ok2 := ad.EvaluateAttrInt("ProcId")
	if !ok1 || !ok2 {
		return "", false
	}
	return fmt.Sprintf("ClusterId == %d && ProcId == %d", cid, pid), true
}

// historyEventTime is the completed job's entry into history: its terminal-status
// transition, falling back to its completion time.
func historyEventTime(ad *classad.ClassAd) (int64, bool) {
	if v, ok := ad.EvaluateAttrInt("EnteredCurrentStatus"); ok && v > 0 {
		return v, true
	}
	if v, ok := ad.EvaluateAttrInt("CompletionDate"); ok && v > 0 {
		return v, true
	}
	return 0, false
}

// Truncate empties the archive and rewinds the syncer to the head of the current history file,
// so the next poll rebuilds the archive from the file: the operator's from-scratch re-sync. The
// wipe and the rewind both run on the Run goroutine between polls, so no record read from the
// old position can be appended after the wipe (a truncate from outside the syncer races the tail:
// an append landing between the wipe and the next poll hides the empty archive from it, and the
// history is never re-read).
//
// It blocks until Run has performed it. It fails, having truncated nothing, when ctx ends first
// (Run is busy, e.g. in its initial catch-up) or Run is not running.
func (s *HistorySync) Truncate(ctx context.Context) error {
	done := make(chan struct{})
	select {
	case s.truncReq <- done:
	case <-s.exited:
		return fmt.Errorf("the %s syncer is not running", s.kind)
	case <-ctx.Done():
		return fmt.Errorf("the %s syncer did not take the truncate (busy?); nothing was truncated: %w", s.kind, ctx.Err())
	}
	<-done // accepted: Run performs it without further waiting
	return nil
}

// truncateAndRewind is Truncate's body, on the Run goroutine.
func (s *HistorySync) truncateAndRewind() {
	s.archive.Truncate()
	s.log.Warn("scheddsync: archive truncated by operator; re-reading from the start", "kind", s.kind, "file", s.filename)
	s.rewindToHead(false) // the archive is empty: nothing to dedup against
}

// Run polls until ctx is cancelled, starting immediately.
func (s *HistorySync) Run(ctx context.Context) error {
	defer close(s.exited)
	if err := s.Poll(ctx); err != nil {
		s.log.Warn("history initial poll failed", "err", err.Error())
	}
	// Back off while the file is quiet, snapping back to the base interval the moment it
	// moves -- see JobSync.Run. Completed jobs arrive in bursts separated by long silences,
	// so an idle history tailer polling at the busy rate is almost all of its lifetime.
	//
	// As in JobSync.Run, a filesystem watch only makes a poll happen earlier and is never
	// what makes a change get noticed. It matters more here than for the job log: the
	// history file is silent for long stretches, so a completed job would otherwise wait
	// out a fully backed-off interval.
	watcher := newWatcher(s.filename, s.noNotify, s.log)
	defer watcher.Close()

	delay := s.interval
	timer := time.NewTimer(delay)
	defer timer.Stop()
	// time.Now, deliberately not s.now: that clock stamps ingest times on records and tests
	// pin it to a fixed instant, which would freeze this pacing. This is wall-clock rate
	// limiting and has nothing to do with what timestamp a record gets.
	lastPoll := time.Now()
	for {
		select {
		case <-ctx.Done():
			s.close()
			return ctx.Err()
		case <-watcher.Changed():
			// Held to the polling interval so the watch cannot raise the poll rate above
			// what polling alone allows; see JobSync.Run.
			if wait := s.interval - time.Since(lastPoll); wait > 0 {
				timer.Reset(wait)
				continue
			}
		case done := <-s.truncReq:
			s.truncateAndRewind()
			close(done)
			// Fall through to poll: the rebuild starts now rather than after an idle interval.
		case <-timer.C:
		}
		before := s.offset
		if err := s.Poll(ctx); err != nil {
			s.log.Warn("history poll failed", "err", err.Error())
		}
		lastPoll = time.Now()
		delay = nextDelay(delay, s.interval, s.idleMax, s.offset != before)
		timer.Reset(delay)
	}
}

// Poll reads any newly-completed jobs and appends them, and publishes the outcome as the status's
// LastError. Exported for tests.
func (s *HistorySync) Poll(ctx context.Context) error {
	err := s.poll(ctx)
	noteResult(&s.status, err)
	return err
}

func (s *HistorySync) poll(ctx context.Context) error {
	if !s.started {
		if err := s.restore(); err != nil {
			return err
		}
		s.started = true
	} else if s.resyncReq.Swap(false) {
		// Operator-requested resync: re-read the current file from the head, keeping dedup so the
		// archive's retained records survive and only missing ones are back-filled.
		s.log.Info("scheddsync: history resync requested; re-reading history file from the start (dedup against the archive)", "file", s.filename)
		s.rewindToHead(true)
	} else if s.archive.Count() == 0 && s.lastArchiveCount > 0 {
		// The archive was emptied under a live syncer -- an admin `.truncate history`
		// (from-scratch re-sync) or a manual wipe -- while our read position is well past the
		// file head. A plain tail would never re-append the dropped history, so rewind and
		// re-read the current history file from its head to rebuild the archive.
		s.resyncFromTruncate()
	}
	// Detect rotation: the path now names a different file than our open handle.
	if s.file != nil {
		if pathFI, err := os.Stat(s.filename); err == nil && !os.SameFile(s.fi, pathFI) {
			s.drainToEOF() // finish the rotated-away file (still readable via the handle)
			s.close()
		}
	}
	if s.file == nil {
		if err := s.openCurrent(0); err != nil {
			if os.IsNotExist(err) {
				// Absent history file is common (no jobs have completed yet, or HISTORY points
				// at the wrong path). Say so once, at info, so a misconfiguration is diagnosable
				// rather than a silent no-op -- the primary cause of "history isn't syncing".
				if !s.warnedNoFile {
					s.warnedNoFile = true
					s.log.Info("scheddsync: history file not present yet; waiting", "file", s.filename)
				}
				return nil // not created yet
			}
			return err
		}
		s.warnedNoFile = false // re-arm so a later disappearance is reported again
	}
	err := s.drainToEOF()
	if ferr := s.flushArchive(); err == nil {
		err = ferr
	}
	s.lastArchiveCount = s.archive.Count()
	return err
}

// resyncFromTruncate rewinds the syncer to the head of the current history file after the
// archive was emptied out from under it, so the next drain rebuilds the archive from the
// file. It also rewinds the durable resume position to the file head, so a crash before the
// re-read completes still resumes from the start rather than the stale post-EOF offset. This
// mirrors a restart-time first-run resync (rotated-away files are not back-filled, exactly as
// a fresh start would behave).
func (s *HistorySync) resyncFromTruncate() {
	s.log.Warn("scheddsync: history archive emptied under the syncer; re-reading history from the start", "file", s.filename)
	s.rewindToHead(false) // the archive is empty: nothing to dedup against
}

// rewindToHead resets the reader to the head of the current history file so the next drain
// re-reads it from the start. dedup controls whether records the archive already holds are
// skipped: true for an operator resync (the archive commonly retains more than the shrinking
// history files, so keep it and only back-fill what is missing), false when the archive was
// emptied. It also rewinds the durable resume position to the head so a crash mid-re-read still
// restarts there (rotated-away files are not back-filled, exactly as a fresh start would behave).
func (s *HistorySync) rewindToHead(dedup bool) {
	s.dedup = dedup
	s.lastArchiveCount = s.archive.Count()
	if s.file != nil {
		// Persist a resume point at the file head before dropping the handle, then reopen from
		// the head on the next Poll (s.file == nil path).
		s.offset, s.partial = 0, nil
		s.checkpoint()
		s.close()
	} else if s.store != nil {
		// No open handle to anchor a head position: clear the store so a restart is a
		// first-run (the current file, if any, is opened at its head by Poll).
		if err := s.store.Save(nil); err != nil {
			s.log.Warn("scheddsync: clearing history position failed", "err", err.Error())
		}
	}
}

// savedPosVerdict is what restore concludes about a saved position from the files on disk.
type savedPosVerdict int

const (
	posNone      savedPosVerdict = iota // no saved position
	posTrusted                          // the saved file is on disk and the offset is a record boundary in it
	posGone                             // the saved file is no longer on disk (rotated out of retention)
	posUntrusted                        // cannot tell where the offset points: re-derive from the archive
)

// checkSavedPosition locates pos's file in the chain and decides whether restore may resume from
// pos.Offset in it. start is the file's index when the verdict is posTrusted.
//
// The file at the saved (dev, ino) is the saved file only if it still starts with the
// fingerprinted bytes; if not, retention deleted the saved file and a newer one reused the inode,
// which is posGone. A matching file must also have a record boundary at the offset; one that does
// not was truncated or rewritten in place (posUntrusted). A position with no fingerprint (saved by
// an older release) is never trusted: if its offset is not a record boundary of the file now at
// its inode, that inode was reused (posGone), else posUntrusted.
func (s *HistorySync) checkSavedPosition(files []historyEntry, pos historyPos) (start int, verdict savedPosVerdict) {
	idx := -1
	for i, f := range files {
		if sameFileIdentity(f.id, pos.File) {
			idx = i
			break
		}
	}
	if idx < 0 {
		return 0, posGone
	}
	path := files[idx].path
	attrs := []any{"kind", s.kind, "file", path, "dev", pos.File.Dev, "ino", pos.File.Ino, "offset", pos.Offset}
	legacy := pos.Head == ""
	if !legacy {
		ok, err := headMatches(path, pos.Head, pos.HeadLen)
		if err != nil {
			s.log.Warn("scheddsync: cannot verify the saved position's file; re-deriving the resume point from the archive",
				append(attrs, "err", err.Error())...)
			return 0, posUntrusted
		}
		if !ok {
			s.log.Warn("scheddsync: saved position rejected: its inode was reused by a different file (the saved file was deleted)",
				attrs...)
			return 0, posGone
		}
	}
	if problem := recordBoundaryProblem(path, pos.Offset); problem != "" {
		if legacy {
			s.log.Warn("scheddsync: saved position rejected: its offset is not a record boundary in the file now at its inode; treating the inode as reused",
				append(attrs, "reason", problem)...)
			return 0, posGone
		}
		s.log.Warn("scheddsync: saved position rejected: its offset is not a record boundary (file truncated or rewritten?); re-deriving the resume point from the archive",
			append(attrs, "reason", problem)...)
		return 0, posUntrusted
	}
	if legacy {
		s.log.Warn("scheddsync: saved position rejected: it has no content fingerprint (saved by an older release); re-deriving the resume point from the archive",
			attrs...)
		return 0, posUntrusted
	}
	return idx, posTrusted
}

// restore positions the syncer on startup, deduping against the archive so nothing is missed
// or duplicated, and leaves the current file open at the right offset for live tailing. It has
// four cases (checkSavedPosition decides which applies to a saved position):
//
//   - Trusted position (the saved file is still in the chain and the offset is a record
//     boundary in it): drain from it forward -- the fast, common path.
//   - Saved file rotated out of retention (including when a newer file reused its inode): a
//     data-loss gap. Fire a resync event and recover whatever remains on disk.
//   - No usable position but the archive holds prior history (the position store was lost --
//     state dir cleared, format change -- or the saved position cannot be trusted): re-derive
//     the frontier from the ARCHIVE by walking the chain, skipping files the archive already
//     holds in full. This makes the position store a fast-path hint rather than a hard
//     dependency.
//   - No usable position and an empty archive: a genuine first run -- tail the current file
//     from its head (the archive is empty, so dedup trips off on the first record); rotated
//     history is not back-filled.
func (s *HistorySync) restore() error {
	s.dedup = true // recovery runs with dedup on until the first record the archive lacks
	if s.store == nil {
		s.dedup = false
		return nil
	}
	blob, ok, err := s.store.Load()
	if err != nil {
		return err
	}
	var pos historyPos
	havePos := false
	if ok {
		if jerr := json.Unmarshal(blob, &pos); jerr == nil {
			havePos = true
		} else {
			s.log.Warn("scheddsync: unreadable saved history position; recovering from the archive", "err", jerr.Error())
		}
	}

	files, ferr := s.historyChain()
	if ferr != nil {
		return ferr
	}
	start, verdict := 0, posNone
	if havePos {
		start, verdict = s.checkSavedPosition(files, pos)
	}

	switch {
	case verdict == posTrusted:
		s.drainChain(files, start, pos.Offset)
	case verdict == posGone && len(files) > 0:
		s.reportRetentionGap(files)
		s.drainChain(files, 0, 0)
	case s.archiveNonEmpty():
		// No usable position, non-empty archive: re-derive the frontier from the archive.
		s.drainChain(files, 0, 0)
	default:
		return nil // genuine first run (or nothing on disk): Poll opens the current file at 0
	}

	// Open the current file for tailing. If the saved position IS the current file, resume at
	// its offset; else start at its head (dedup skips anything already archived).
	startOff := int64(0)
	if verdict == posTrusted && files[start].path == s.filename {
		startOff = pos.Offset
	}
	if oerr := s.openCurrent(startOff); oerr != nil && !os.IsNotExist(oerr) {
		return oerr
	}
	return nil
}

// drainChain replays rotated files [start, len) (the current file is tailed live by the
// caller). firstOffset is the byte offset for the file at index start (a resumed saved file);
// later files start at 0. While deduping, a rotated file whose LAST record the archive already
// holds is skipped WITHOUT scanning it: history is appended chronologically and synced in
// order, so if the last record is present every earlier one is too. This turns re-locating the
// frontier across a deep rotation chain from O(all records) into O(files) for the already-
// synced prefix -- the CompletionDate/last-record fast-skip.
func (s *HistorySync) drainChain(files []historyEntry, start int, firstOffset int64) {
	for i := start; i < len(files); i++ {
		if files[i].path == s.filename {
			continue // the current file is tailed live by the caller
		}
		off := int64(0)
		if i == start {
			off = firstOffset
		}
		if s.dedup && off == 0 && s.fileFullyArchived(files[i].path) {
			continue // entire file already in the archive; skip without scanning
		}
		if derr := s.drainRotatedFile(files[i].path, off); derr != nil {
			s.log.Warn("scheddsync: reading rotated history file failed", "file", files[i].path, "err", derr.Error())
		}
	}
}

// reportRetentionGap emits the resync event for a saved file that rotated out of retention:
// completed jobs after our last sync but before the oldest surviving record are lost.
func (s *HistorySync) reportRetentionGap(files []historyEntry) {
	s.resyncs++
	s.lastResync = nowFn()
	ev := ResyncEvent{Reason: "history-file-rotated-out-of-retention"}
	// Oldest-first, use the first file with a readable record -- skipping any sibling that
	// matched the history.* glob but is not a history file (e.g. a co-located position file).
	for _, f := range files {
		if cd, cok := firstCompletionDate(f.path); cok {
			ev.OldestAvailableCompletion = cd
			break
		}
	}
	s.log.Warn("scheddsync: saved history file rotated out of retention while down; some completed jobs may be missing",
		"oldest_available_completion", ev.OldestAvailableCompletion)
	if s.onResync != nil {
		s.onResync(ev)
	}
}

// archiveNonEmpty reports whether the archive already holds any records (prior history).
func (s *HistorySync) archiveNonEmpty() bool { return s.archive.Count() > 0 }

// fileFullyArchived reports whether a rotated file's LAST record is already in the archive --
// which, because history is appended chronologically and synced in order, means the whole file
// is. A file whose last record cannot be read (unparseable, or beyond the tail window) is
// treated as NOT fully archived, so it is scanned rather than wrongly skipped.
func (s *HistorySync) fileFullyArchived(path string) bool {
	ad, ok := lastRecordAd(path)
	if !ok {
		return false
	}
	return s.alreadyArchived(ad)
}

// historyEntry is one file in the rotation chain.
type historyEntry struct {
	path string
	id   fileIdentity
	mod  time.Time
}

// historyChain returns the current history file plus its rotated siblings (path.*), oldest
// first by modification time, so recovery replays them in append order.
func (s *HistorySync) historyChain() ([]historyEntry, error) {
	matches, _ := filepath.Glob(s.filename + ".*") // rotated files, e.g. history.20260722T...
	paths := append([]string{s.filename}, matches...)
	var out []historyEntry
	for _, p := range paths {
		fi, err := os.Stat(p)
		if err != nil {
			continue // gone between glob and stat, or the current file not created yet
		}
		out = append(out, historyEntry{path: p, id: identityFromInfo(fi), mod: fi.ModTime()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].mod.Before(out[j].mod) })
	return out, nil
}

// firstCompletionDate reads the first complete record of a history file and returns its
// CompletionDate (Unix seconds). Used to quantify a retention gap; ok is false if the file is
// empty, unreadable, or the record lacks the attribute.
func firstCompletionDate(path string) (int64, bool) {
	f, err := os.Open(path) //nolint:gosec // operator-controlled history path
	if err != nil {
		return 0, false
	}
	defer f.Close() //nolint:errcheck
	buf := make([]byte, 64*1024)
	n, _ := io.ReadFull(f, buf)
	data := buf[:n]
	end := bytes.Index(data, append([]byte("\n"), bannerPrefix...))
	if end < 0 {
		return 0, false // no complete record within the first read
	}
	ad, perr := classad.ParseOld(string(data[:end+1]))
	if perr != nil {
		return 0, false
	}
	cd, ok := ad.EvaluateAttrInt("CompletionDate")
	if !ok {
		return 0, false
	}
	return cd, true
}

// lastRecordAd parses the last complete record of a history file (reading only a tail window,
// so it is cheap on a large file). ok is false if the file is empty, the last record is
// unparseable, or a single record does not fit the window. Used to test whether a whole file
// is already archived via its final record.
func lastRecordAd(path string) (*classad.ClassAd, bool) {
	f, err := os.Open(path) //nolint:gosec // operator-controlled history path
	if err != nil {
		return nil, false
	}
	defer f.Close() //nolint:errcheck
	fi, err := f.Stat()
	if err != nil {
		return nil, false
	}
	const window = 256 << 10
	var start int64
	if fi.Size() > window {
		start = fi.Size() - window
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return nil, false
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false
	}
	needle := append([]byte("\n"), bannerPrefix...) // "\n*** " -- newline before a banner line
	lastNL := bytes.LastIndex(data, needle)         // newline before the final banner
	if lastNL < 0 {
		return nil, false
	}
	// The final record's attributes are the lines between the penultimate banner and the last.
	recStart := 0
	if prevNL := bytes.LastIndex(data[:lastNL], needle); prevNL >= 0 {
		bannerLine := prevNL + 1
		nl := bytes.IndexByte(data[bannerLine:], '\n')
		if nl < 0 {
			return nil, false
		}
		recStart = bannerLine + nl + 1
	} else if start > 0 {
		return nil, false // windowed and only one banner seen: cannot trust the record start
	}
	ad, perr := classad.ParseOld(string(data[recStart : lastNL+1]))
	if perr != nil {
		return nil, false
	}
	return ad, true
}

// drainRotatedFile reads a rotated (no-longer-current) file from off to EOF, appending its
// records; used only during restart recovery.
func (s *HistorySync) drainRotatedFile(path string, off int64) error {
	f, err := os.Open(path) //nolint:gosec // operator-controlled history path
	if err != nil {
		return err
	}
	defer f.Close() //nolint:errcheck
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			return err
		}
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	s.partial = nil
	s.processRecords(data)
	s.partial = nil // a rotated file ends at a record boundary; drop any trailing partial
	return nil
}

// openCurrent opens the current history file and seeks to off, resetting the tail state.
func (s *HistorySync) openCurrent(off int64) error {
	f, err := os.Open(s.filename) //nolint:gosec // operator-controlled history path
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if off > 0 {
		if _, err := f.Seek(off, io.SeekStart); err != nil {
			_ = f.Close()
			return err
		}
	}
	s.file, s.fi, s.offset, s.partial = f, fi, off, nil
	s.head, s.headLen = "", 0
	return nil
}

// drainToEOF reads all currently-available bytes from the open handle, appends any completed
// records, advances the offset, and checkpoints the position.
func (s *HistorySync) drainToEOF() error {
	data, err := io.ReadAll(s.file)
	if err != nil {
		return err
	}
	if len(data) > 0 {
		s.offset += int64(len(data))
		s.processRecords(data)
		s.checkpoint()
	}
	// A drain that read nothing still verified the mirror against the source, so it refreshes
	// LastSync exactly as one that read records does. Reporting freshness only when data arrives
	// makes an idle source indistinguishable from a stalled one. This runs only with the file
	// open, so a source whose file does not exist still reports no sync at all.
	s.publishStatus(true)
	return nil
}

// processRecords appends new bytes to the partial buffer and appends every complete record
// (terminated by a banner line) to the archive, keeping any incomplete trailing record.
func (s *HistorySync) processRecords(data []byte) {
	buf := append(s.partial, data...)
	var rec []byte
	lineStart, lastComplete := 0, 0
	for i := 0; i < len(buf); i++ {
		if buf[i] != '\n' {
			continue
		}
		line := buf[lineStart:i]
		lineStart = i + 1
		if bytes.HasPrefix(line, bannerPrefix) {
			s.appendRecord(rec)
			rec = rec[:0]
			lastComplete = lineStart
		} else {
			rec = append(rec, line...)
			rec = append(rec, '\n')
		}
	}
	// Retain everything after the last complete record (an incomplete trailing record,
	// including a partial final line the schedd has not finished writing).
	s.partial = append([]byte(nil), buf[lastComplete:]...)
}

// appendRecord parses one record's old-ClassAd text and appends it to the archive. During
// recovery it first skips records the archive already holds; the first record NOT present
// turns dedup off (everything after is new).
func (s *HistorySync) appendRecord(rec []byte) {
	if len(bytes.TrimSpace(rec)) == 0 {
		return
	}
	ad, err := classad.ParseOld(string(rec))
	if err != nil {
		s.log.Warn("history: skipping unparseable record", "err", err.Error())
		return
	}
	if s.dedup {
		if s.alreadyArchived(ad) {
			return // already synced before the crash; skip
		}
		s.dedup = false // first record the archive lacks: caught up, everything after is new
	}
	// Stamp when the job entered the history file so "when did this enter history" is
	// queryable and indexed. Always overwrite: HTCondor never writes this attribute and the
	// schedd does not protect it, so any value already on the record came from the user
	// (`+EnteredHistoryTime = 0` at submit, or condor_qedit) and would let a job misplace
	// itself in every time-windowed history query and break the zone map's ordering. The
	// value is derived from the record, so re-reading the same record stamps the same time.
	_ = ad.Set(EnteredHistoryAttr, s.enteredHistoryTime(ad))
	// Deferred: the record is durable at the next flushArchive, which runs before any
	// position covering it is persisted.
	if err := s.archive.AppendDeferred(ad); err != nil {
		// Skipped either way -- the tailer must not wedge on one record -- but a too-deep
		// refusal is permanent and data-shaped, so it is counted apart from a storage failure.
		if errors.Is(err, db.ErrTooDeep) {
			s.tooDeep.Add(1)
			id, _ := s.keyConstraint(ad)
			s.log.Warn("history: skipping record with a value that nests too deeply to store",
				"record", id, "err", err.Error())
			return
		}
		s.log.Warn("history: append failed", "err", err.Error())
	}
}

// flushArchive makes every record appended so far durable. It runs before a position is
// persisted, so after a crash the saved position is never ahead of what the archive
// holds (recovery resumes from it and would otherwise skip the lost records), and at the
// end of every poll, so records from a drain that saved no position still reach disk,
// and the archive's watchers, within one poll.
func (s *HistorySync) flushArchive() error {
	if err := s.archive.Flush(); err != nil {
		s.log.Warn("history: flushing the archive failed", "err", err.Error())
		return err
	}
	return nil
}

// enteredHistoryTime returns the Unix time (seconds) the job entered the history file: the
// schedd writes a job to history when it leaves the queue, i.e. at its terminal-status
// transition, so EnteredCurrentStatus is the faithful "entered history" time. It falls back
// to CompletionDate (set when a job completes normally), then to the ingest clock only when
// the record carries neither. Deriving from the record -- rather than stamping the ingest
// time -- makes the value correct across a backlog drain or a from-scratch re-sync (old
// records recover their real history-entry time), and keeps EnteredHistoryTime monotonic with
// append order so its zone map still prunes.
func (s *HistorySync) enteredHistoryTime(ad *classad.ClassAd) int64 {
	if v, ok := s.eventTime(ad); ok {
		return v
	}
	return s.now().Unix()
}

// alreadyArchived reports whether a record (keyed per the sync's source: (ClusterId,
// ProcId) for history, plus RunInstanceID/EpochAdType for epoch) is already in the
// archive.
func (s *HistorySync) alreadyArchived(ad *classad.ClassAd) bool {
	constraint, ok := s.keyConstraint(ad)
	if !ok {
		return false // no key to dedup on: treat as new
	}
	seq, err := s.archive.QueryLimit(constraint, 1)
	if err != nil {
		return false
	}
	for range seq {
		return true
	}
	return false
}

// checkpoint durably records how far into the current file we have consumed complete records.
// The records are flushed first; if that fails the position is not saved.
func (s *HistorySync) checkpoint() {
	if s.store == nil || s.fi == nil {
		return
	}
	if s.flushArchive() != nil {
		return
	}
	if s.headLen < headFingerprintMax {
		// Bytes a history file has are never rewritten, so once the fingerprint covers the full
		// headFingerprintMax it is final for this handle.
		if b, err := readHead(s.file, headFingerprintMax); err == nil {
			s.head, s.headLen = fingerprint(b), int64(len(b))
		} else {
			// Saved without a fingerprint, the position is re-derived from the archive on restart.
			s.log.Warn("scheddsync: fingerprinting history file failed", "kind", s.kind, "err", err.Error())
			s.head, s.headLen = "", 0
		}
	}
	pos := historyPos{
		File: identityFromInfo(s.fi), Offset: s.offset - int64(len(s.partial)),
		Head: s.head, HeadLen: s.headLen,
	}
	blob, err := json.Marshal(pos)
	if err != nil {
		return
	}
	if serr := s.store.Save(blob); serr != nil {
		s.log.Warn("scheddsync: saving history position failed", "err", serr.Error())
	}
}

func (s *HistorySync) close() {
	if s.file != nil {
		_ = s.file.Close()
		s.file, s.fi, s.offset, s.partial = nil, nil, 0, nil
		s.head, s.headLen = "", 0
	}
}
