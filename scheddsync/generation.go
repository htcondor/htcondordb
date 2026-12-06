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

// drainReplaced reads the commits the tailer had not reached in a log that a compaction replaced,
// before the reconcile that rebuilds from the new log. The reconcile takes no job_metrics samples,
// so without this those commits (a run's terminal commit among them) are applied but never
// sampled.
//
// The replaced log is read from the copy the schedd saves as <log>.<seq> before it compacts
// (MAX_JOB_QUEUE_LOG_ROTATIONS, default 1): a hard link to the file the tailer was reading, or a
// copy where linking failed. When there is no such copy, what could not be sampled is counted
// (MetricsStatus.UnsampledBytes, or UnsampledUnknown when the size is not known) and logged.
//
// It expects s.curID, s.curSeq and the parser's offset to still describe the replaced log.
func (s *JobSync) drainReplaced(ctx context.Context) {
	if s.metrics == nil || !s.haveID {
		return
	}
	offset := s.parser.GetNextOffset()
	final := s.heldSize()
	if final >= 0 && final <= offset {
		return // every commit in it had been read
	}
	if s.haveSeq {
		if end, ok := s.drainSaved(ctx, s.curSeq, offset, final); ok {
			s.log.Info("scheddsync: read the rest of the compacted log before rebuilding",
				"seq", s.curSeq, "from", offset, "to", end)
			return
		}
	}
	if final < 0 {
		s.metrics.mUnsampledUnknown.Add(1)
		s.log.Warn("scheddsync: the log was compacted and the rest of the old log could not be read; "+
			"commits after the tailer's position, if any, are applied without job_metrics samples",
			"offset", offset)
		return
	}
	s.metrics.mUnsampledBytes.Add(final - offset)
	s.log.Warn("scheddsync: the log was compacted before the tailer read all of it; "+
		"those commits are applied without job_metrics samples",
		"offset", offset, "unread_bytes", final-offset)
}

// drainSaved reads the schedd's saved copy of log generation seq from offset to its end through
// the ordinary read path, which samples. final is the replaced file's size when known (else -1).
// It returns the offset reached and whether the copy was read to its end.
func (s *JobSync) drainSaved(ctx context.Context, seq, offset, final int64) (int64, bool) {
	saved := s.parser.GetFilename() + "." + strconv.FormatInt(seq, 10)
	cur, err := statIdentity(saved)
	if err != nil {
		return 0, false
	}
	if !sameFileIdentity(cur, s.curID) {
		// Not a link to the file that was being read. A copy of the same generation is as good,
		// provided it is at least as long as what is known to have been written.
		got, _, ok := readLogSequence(saved, s.seqBuf)
		if !ok || got != seq || cur.Size < max(offset, final) {
			return 0, false
		}
	}
	live := s.parser
	s.parser = classadlog.NewParser(saved)
	s.parser.SetNextOffset(offset)
	err = s.readAndApply(ctx, false)
	end := s.parser.GetNextOffset()
	s.parser = live
	if err != nil {
		s.log.Warn("scheddsync: reading the saved copy of the compacted log failed",
			"file", saved, "err", err.Error())
		return end, false
	}
	return end, true
}
