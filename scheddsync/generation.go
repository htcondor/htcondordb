package scheddsync

import (
	"bytes"
	"context"
	"os"
	"strconv"

	"github.com/htcondor/golang-htcondor/classadlog"
)

// genPrintLen is how many bytes the tailer remembers at each end of what it has read of a log.
const genPrintLen = 64

// heldGen is the log file the tailer last read: an open descriptor on it, and a few of the bytes
// it read (the head of the file and the bytes just before the read position).
//
// The descriptor answers two questions the path cannot answer once the schedd has renamed a
// compacted log over it:
//
//   - Whether the bytes already read are still in place. The prober reports a compaction when the
//     mtime moved while the size did not, and only the content can say whether anything was
//     rewritten. A reconcile triggered by mistake replays the log without sampling it, so the
//     commits that land while it runs get no job_metrics samples.
//   - How long the replaced file finally grew. That says whether the schedd committed anything past
//     the tailer's position before it compacted, which a reconcile of the new file would apply
//     without sampling.
type heldGen struct {
	f  *os.File
	id fileIdentity

	// printed is set when head/tail hold the bytes of f up to end.
	printed bool
	end     int64
	headN   int
	tailN   int
	head    [genPrintLen]byte
	tail    [genPrintLen]byte
	scratch [genPrintLen]byte
}

// holdGeneration records the file the read pass that just finished read (s.curID) and the bytes
// up to the parser's position. Called after each read pass, with the parser closed. It reopens
// the path only when the file changed; otherwise it costs two small preads.
func (s *JobSync) holdGeneration() {
	if !s.haveID {
		return
	}
	g := &s.gen
	if g.f == nil || !sameFileIdentity(g.id, s.curID) {
		s.releaseGeneration()
		f, err := os.Open(s.parser.GetFilename())
		if err != nil {
			return
		}
		fi, err := f.Stat()
		if err != nil || !sameFileIdentity(identityFromInfo(fi), s.curID) {
			// The path already names another file: the one read was replaced after the read.
			_ = f.Close()
			return
		}
		g.f, g.id = f, s.curID
	}
	end := s.parser.GetNextOffset()
	n := min(end, genPrintLen)
	g.printed = false
	if _, err := g.f.ReadAt(g.head[:n], 0); err != nil {
		return
	}
	if _, err := g.f.ReadAt(g.tail[:n], end-n); err != nil {
		return
	}
	g.headN, g.tailN, g.end, g.printed = int(n), int(n), end, true
}

// releaseGeneration closes the held descriptor.
func (s *JobSync) releaseGeneration() {
	if s.gen.f != nil {
		_ = s.gen.f.Close()
	}
	s.gen = heldGen{}
}

// readBytesIntact reports whether the log path still names the file the tailer read, holding the
// bytes it read up to offset at the same positions. It is what tells a log whose mtime moved apart
// from one that was rewritten in place, which the prober's size-and-mtime test cannot.
func (s *JobSync) readBytesIntact(offset int64) bool {
	g := &s.gen
	if g.f == nil || !g.printed || g.end != offset {
		return false
	}
	cur, err := statIdentity(s.parser.GetFilename())
	if err != nil || !sameFileIdentity(cur, g.id) || cur.Size < offset {
		return false
	}
	if _, err := g.f.ReadAt(g.scratch[:g.headN], 0); err != nil || !bytes.Equal(g.scratch[:g.headN], g.head[:g.headN]) {
		return false
	}
	if _, err := g.f.ReadAt(g.scratch[:g.tailN], g.end-int64(g.tailN)); err != nil || !bytes.Equal(g.scratch[:g.tailN], g.tail[:g.tailN]) {
		return false
	}
	return true
}

// heldSize is the current size of the held file when it is the one the tailer last read, else -1.
// After a compaction renamed a new log over the path, this is the replaced file's final size.
func (s *JobSync) heldSize() int64 {
	g := &s.gen
	if g.f == nil || !s.haveID || !sameFileIdentity(g.id, s.curID) {
		return -1
	}
	fi, err := g.f.Stat()
	if err != nil {
		return -1
	}
	return fi.Size()
}

// logHead is the op-107 header of the log now at the path: its generation and the queue's
// creation timestamp, which compactions carry forward unchanged.
type logHead struct {
	seq, ts int64
	ok      bool
}

// maxMiddleGenerations bounds how many generations between the replaced log and the current one
// are read from saved copies before a reconcile; any further back are counted instead.
const maxMiddleGenerations = 16

// accountedGen records the log generation whose unread commits have already been sampled or
// counted, so a reconcile that fails and is retried does not read or count them again.
type accountedGen struct {
	ok  bool
	seq int64
	id  fileIdentity
}

// drainReplaced reads the commits the tailer had not reached in a log that a compaction replaced,
// before the reconcile that rebuilds from the new log. The reconcile takes no job_metrics samples,
// so without this those commits (a run's terminal commit among them) are applied but never
// sampled.
//
// The replaced log is read from the copy the schedd saves as <log>.<seq> before it compacts
// (MAX_JOB_QUEUE_LOG_ROTATIONS, default 1): a hard link to the file the tailer was reading, or a
// copy where linking failed. When head names a generation more than one past the replaced one,
// the generations between are read from their saved copies too. What cannot be read is counted
// (MetricsStatus.UnsampledBytes, or UnsampledUnknown when the amount is not known) and logged.
//
// When the unread bytes are over the drain limit (see skipDrain) nothing is read: they are
// counted as unsampled and left to the reconcile.
//
// It expects s.curID, s.curSeq and the parser's offset to still describe the replaced log.
func (s *JobSync) drainReplaced(ctx context.Context, head logHead) {
	if s.metrics == nil || !s.haveID {
		return
	}
	if !s.accountedFor() && s.skipDrain(head) {
		return
	}
	if !s.accountedFor() {
		s.drainCurrent(ctx, head)
		s.accounted = accountedGen{ok: true, seq: s.curSeq, id: s.curID}
	}
	if s.haveSeq && !head.ok {
		// The new log carries no generation, so how many were compacted away cannot be told.
		s.metrics.mUnsampledUnknown.Add(1)
		s.log.Warn("scheddsync: the new log has no sequence header; any generations between it and the "+
			"replaced one are applied without job_metrics samples")
		return
	}
	if !s.haveSeq || head.seq <= s.curSeq+1 {
		return
	}
	// Generations the tailer never saw: each is read from the start, its compacted state with
	// sampling held off (applying it brings the rows to that generation's state; it is not a
	// series of observations), and its later commits sampled as usual.
	liveSeq := s.curSeq
	for g := s.curSeq + 1; g < head.seq; g++ {
		if g-liveSeq > maxMiddleGenerations {
			s.metrics.mUnsampledUnknown.Add(head.seq - g)
			s.log.Warn("scheddsync: too many compactions to read back; their commits are applied without job_metrics samples",
				"from_seq", g, "to_seq", head.seq-1)
			break
		}
		s.curSeq, s.curTS = g, head.ts
		if end, ok := s.drainSaved(ctx, g, 0, -1, head, true); ok {
			s.log.Info("scheddsync: read a compacted log generation before rebuilding", "seq", g, "to", end)
		} else {
			s.metrics.mUnsampledUnknown.Add(1)
			s.log.Warn("scheddsync: a log generation was compacted away unread and has no saved copy; "+
				"its commits are applied without job_metrics samples", "seq", g)
		}
		s.accounted = accountedGen{ok: true, seq: g}
	}
}

// skipDrain decides whether the logs a compaction replaced are too large to read before the
// reconcile: their unread bytes (the rest of the replaced log, and the saved copies of any
// generations between it and head) are over behindLagThreshold and over drainMaxPercent of the
// new log's size. The reconcile reads the new log whatever happens, so reading them as well only
// buys their job_metrics samples. When it skips, it counts the bytes as unsampled, logs the
// trade, and marks every replaced generation accounted for.
func (s *JobSync) skipDrain(head logHead) bool {
	cur, err := statIdentity(s.parser.GetFilename())
	if err != nil {
		return false
	}
	offset := s.parser.GetNextOffset()
	final := s.heldSize()
	if final < 0 && s.haveSeq {
		// Not held open (a restart): the size of the saved copy of that generation.
		name := s.savedName(s.curSeq)
		if saved, serr := statIdentity(name); serr == nil {
			if seq, _, ok := readLogSequence(name, s.seqBuf); sameFileIdentity(saved, s.curID) || (ok && seq == s.curSeq) {
				final = saved.Size
			}
		}
	}
	unread := max(final-offset, 0)
	known := final >= 0
	var middle, missing int64
	if s.haveSeq && head.ok {
		for g := s.curSeq + 1; g < head.seq; g++ {
			if saved, serr := statIdentity(s.savedName(g)); serr == nil {
				middle += saved.Size
			} else {
				missing++
			}
		}
	}
	total := unread + middle
	limit := int64(behindLagThreshold)
	if s.drainMaxPercent > 0 {
		limit = max(limit, cur.Size*int64(s.drainMaxPercent)/100)
	}
	if total <= limit {
		return false
	}
	s.metrics.mUnsampledBytes.Add(total)
	if !known || missing > 0 {
		s.metrics.mUnsampledUnknown.Add(1)
	}
	s.log.Warn("scheddsync: the compacted log's unread remainder is over the drain limit; "+
		"reconciling from the new log without reading it, so its commits are applied "+
		"without job_metrics samples",
		"offset", offset, "unread_bytes", total, "new_log_bytes", cur.Size,
		"drain_max_percent", s.drainMaxPercent, "from_seq", s.curSeq, "to_seq", head.seq)
	last := s.curSeq
	if s.haveSeq && head.ok && head.seq-1 > last {
		last = head.seq - 1
	}
	s.accounted = accountedGen{ok: true, seq: last, id: s.curID}
	return true
}

// savedName is the path of the schedd's saved copy of log generation seq.
func (s *JobSync) savedName(seq int64) string {
	return s.parser.GetFilename() + "." + strconv.FormatInt(seq, 10)
}

// accountedFor reports whether the replaced log's unread commits were already sampled or counted.
func (s *JobSync) accountedFor() bool {
	a := s.accounted
	if !a.ok {
		return false
	}
	if s.haveSeq {
		return a.seq >= s.curSeq
	}
	return sameFileIdentity(a.id, s.curID)
}

// drainCurrent reads the rest of the log the tailer was reading when it was replaced.
func (s *JobSync) drainCurrent(ctx context.Context, head logHead) {
	offset := s.parser.GetNextOffset()
	final := s.heldSize()
	if final >= 0 && final <= offset {
		return // every commit in it had been read
	}
	end := offset
	if s.haveSeq {
		var ok bool
		if end, ok = s.drainSaved(ctx, s.curSeq, offset, final, head, false); ok {
			s.log.Info("scheddsync: read the rest of the compacted log before rebuilding",
				"seq", s.curSeq, "from", offset, "to", end)
			return
		}
		end = max(end, offset)
	}
	if final < 0 {
		s.metrics.mUnsampledUnknown.Add(1)
		s.log.Warn("scheddsync: the log was compacted and the rest of the old log could not be read; "+
			"commits after the tailer's position, if any, are applied without job_metrics samples",
			"offset", end)
		return
	}
	if final > end {
		s.metrics.mUnsampledBytes.Add(final - end)
		s.log.Warn("scheddsync: the log was compacted before the tailer read all of it; "+
			"those commits are applied without job_metrics samples",
			"offset", end, "unread_bytes", final-end)
	}
}

// drainSaved reads the schedd's saved copy of log generation seq from offset to its end through
// the ordinary read path, which samples. final is the replaced file's size when known (else -1).
// quiet holds sampling off until the copy's first transaction (its compacted state). It returns
// the offset reached and whether the copy was read to its end.
func (s *JobSync) drainSaved(ctx context.Context, seq, offset, final int64, head logHead, quiet bool) (int64, bool) {
	saved := s.savedName(seq)
	cur, err := statIdentity(saved)
	if err != nil {
		return offset, false
	}
	if quiet || !sameFileIdentity(cur, s.curID) {
		// Not a link to the file that was being read. A copy of the same generation of the same
		// queue is as good, provided it is at least as long as what is known to have been
		// written and holds the bytes the tailer read where it read them.
		got, ts, ok := readLogSequence(saved, s.seqBuf)
		if !ok || got != seq || (head.ok && ts != head.ts) || cur.Size < max(offset, final) ||
			(!quiet && !s.copyHoldsPrint(saved, offset)) {
			return offset, false
		}
	}
	live := s.parser
	s.parser = classadlog.NewParser(saved)
	s.parser.SetNextOffset(offset)
	s.quiet = quiet
	err = s.readAndApply(ctx, false)
	s.quiet = false
	end := s.parser.GetNextOffset()
	s.parser = live
	if err != nil {
		s.log.Warn("scheddsync: reading the saved copy of the compacted log failed",
			"file", saved, "err", err.Error())
		return end, false
	}
	return end, true
}

// copyHoldsPrint reports whether the file at path holds the bytes the tailer remembers reading,
// at the same positions, up to offset. With no remembered bytes for that position it reports true.
func (s *JobSync) copyHoldsPrint(path string, offset int64) bool {
	g := &s.gen
	if !g.printed || g.end != offset || !sameFileIdentity(g.id, s.curID) {
		return true
	}
	f, err := os.Open(path) //nolint:gosec // the schedd's own saved copy, next to the log
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	if _, err := f.ReadAt(g.scratch[:g.headN], 0); err != nil || !bytes.Equal(g.scratch[:g.headN], g.head[:g.headN]) {
		return false
	}
	_, err = f.ReadAt(g.scratch[:g.tailN], g.end-int64(g.tailN))
	return err == nil && bytes.Equal(g.scratch[:g.tailN], g.tail[:g.tailN])
}
