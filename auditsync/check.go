package auditsync

import (
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"fmt"
	"hash"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/golang-htcondor/audit"
)

// Types of the rows the collector writes about a stream, beside its records.
const (
	TypeChainBreak    = "audit.chain_break"
	TypeGap           = "audit.gap"
	TypeStreamChanged = "audit.stream_changed"
)

// Kinds of chain break, listed in a chain_break row's Breaks.
const (
	BreakUnparseable   = "unparseable"    // the line is not a record
	BreakHash          = "hash"           // PrevHash is not the SHA-256 of the previous line
	BreakSeq           = "seq"            // Seq does not follow the previous record's
	BreakStream        = "stream"         // StreamId changes without starting a new stream
	BreakRotationSeq   = "rotation_seq"   // RotationSeq skips or repeats
	BreakRotationRange = "rotation_range" // a closing rotation record's FirstSeq or LastSeq is wrong
	BreakFileHash      = "file_hash"      // a closing rotation record's FileHash is not the file's
)

// Gap reasons, in a gap row's Reason.
const (
	GapExpired    = "expired"     // the source no longer holds the records (the header's Gap)
	GapWriteError = "write_error" // the source lost them to a write error (an audit.discontinuity)
)

// Row attributes the collector adds.
const (
	AttrLineHash   = "LineHash"   // hex SHA-256 of the record's line, newline included
	AttrIngestTime = "IngestTime" // when the collector stored the row, Unix seconds
	AttrSource     = "Source"     // the audit_sources key of the stream's source
	AttrBreaks     = "Breaks"     // a chain_break row's kinds
	AttrDetail     = "Detail"     // a check row's explanation
	AttrRecordSeq  = "RecordSeq"  // the Seq the offending line carried
	AttrRecordType = "RecordType" // the Type the offending line carried
)

// State is what the checks carry from one line to the next. It is the source's resume cursor and
// is persisted as JSON after the rows it covers.
type State struct {
	StreamID string `json:"streamId,omitempty"`
	// NextSeq is the first Seq not yet applied; 0 before the first.
	NextSeq int64 `json:"nextSeq,omitempty"`
	// PrevHash is the hex SHA-256 of the last applied line; "" when unknown (before the first
	// line, or after a gap).
	PrevHash string `json:"prevHash,omitempty"`
	// RotationSeq is the last RotationSeq seen (0: none yet). ExpectStart is the RotationSeq the
	// next file must open with after a closing rotation record (0: none expected).
	RotationSeq int64 `json:"rotationSeq,omitempty"`
	ExpectStart int64 `json:"expectStart,omitempty"`
	// FileFirstSeq is the Seq of the current file's first record (0: not seen). FileHash is the
	// SHA-256 state of the current file's lines so far, nil when the file cannot be checked (its
	// start was not seen, or a discontinuity put lines into it that were not sent).
	FileFirstSeq int64  `json:"fileFirstSeq,omitempty"`
	FileHash     []byte `json:"fileHash,omitempty"`

	HeadSeq        int64 `json:"headSeq,omitempty"`   // the newest Seq the source has reported or sent
	OldestSeq      int64 `json:"oldestSeq,omitempty"` // the oldest it still retains, from the header
	LastRecordTime int64 `json:"lastRecordTime,omitempty"`

	Records       int64 `json:"records,omitempty"`
	Gaps          int64 `json:"gaps,omitempty"`
	GapRecords    int64 `json:"gapRecords,omitempty"`
	ChainBreaks   int64 `json:"chainBreaks,omitempty"`
	StreamChanges int64 `json:"streamChanges,omitempty"`
}

// AppliedSeq is the last Seq applied, 0 before the first.
func (s State) AppliedSeq() int64 { return max(s.NextSeq-1, 0) }

// Lag is the records the source holds past the applied Seq.
func (s State) Lag() int64 { return max(s.HeadSeq-s.AppliedSeq(), 0) }

// Identity is the source identity the collector verified. Its fields replace the record's own
// Host, Subsys and DaemonName; an empty field removes the record's.
type Identity struct {
	Source     string
	Host       string
	Subsys     string
	DaemonName string
}

// Checker runs the ingest checks of one source's stream and turns each line into rows. It is not
// safe for concurrent use.
type Checker struct {
	State State
	ID    Identity
	Now   func() time.Time // nil means time.Now
}

func (c *Checker) now() int64 {
	if c.Now != nil {
		return c.Now().Unix()
	}
	return time.Now().Unix()
}

func hashHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// Header applies the server's header. It returns the rows to write and whether the read must be
// restarted from the new State: the server named a different stream than the cursor's, so the
// records it is about to send are numbered in a stream the requested Seq does not belong to.
func (c *Checker) Header(h audit.Header) (rows []*classad.ClassAd, restart bool) {
	st := &c.State
	if h.StreamChanged && st.StreamID != "" && h.StreamID != st.StreamID {
		row := c.checkRow(TypeStreamChanged, h.StreamID, 1)
		row.InsertAttrString(audit.AttrPrevStreamID, st.StreamID)
		row.InsertAttr(AttrRecordSeq, st.AppliedSeq())
		row.InsertAttrString(AttrDetail, fmt.Sprintf("the source now serves stream %s; stream %s was applied to Seq %d",
			h.StreamID, st.StreamID, st.AppliedSeq()))
		c.newStream(h.StreamID)
		st.StreamChanges++
		st.HeadSeq, st.OldestSeq = h.HeadSeq, h.OldestSeq
		return []*classad.ClassAd{row}, true
	}
	if st.StreamID == "" {
		st.StreamID = h.StreamID
	}
	st.HeadSeq = max(st.HeadSeq, h.HeadSeq)
	st.OldestSeq = h.OldestSeq
	if h.Gap && h.GapLastSeq >= h.GapFirstSeq {
		rows = append(rows, c.gapRow(st.StreamID, h.GapFirstSeq, h.GapLastSeq, GapExpired,
			fmt.Sprintf("the source no longer holds Seq %d-%d (its oldest is %d)", h.GapFirstSeq, h.GapLastSeq, h.OldestSeq)))
		st.NextSeq = h.GapLastSeq + 1
		st.PrevHash = ""
		st.FileHash, st.FileFirstSeq = nil, 0
	}
	return rows, false
}

// newStream resets the state for a stream starting at Seq 1. Counts are kept.
func (c *Checker) newStream(id string) {
	st := &c.State
	st.StreamID, st.NextSeq, st.PrevHash = id, 1, ""
	st.RotationSeq, st.ExpectStart, st.FileFirstSeq, st.FileHash = 0, 0, 0, nil
	st.HeadSeq, st.OldestSeq = 0, 0
}

// Line checks one record line and returns the rows it becomes: the record (unless it repeats a
// Seq already applied) and any check rows. A failed check never stops the stream.
func (c *Checker) Line(raw []byte) []*classad.ClassAd {
	st := &c.State
	lineHash := hashHex(raw)
	ad, err := audit.ParseLine(raw)
	if err != nil {
		row := c.checkRow(TypeChainBreak, st.StreamID, max(st.NextSeq, 1))
		row.InsertAttrString(AttrLineHash, lineHash)
		_ = row.Set(AttrBreaks, []string{BreakUnparseable})
		row.InsertAttrString(AttrDetail, fmt.Sprintf("the line does not parse: %v", err))
		st.ChainBreaks++
		st.PrevHash = lineHash
		c.fileWrite(raw)
		return []*classad.ClassAd{row}
	}
	seq, _ := ad.EvaluateAttrInt(audit.AttrSeq)
	sid, _ := ad.EvaluateAttrString(audit.AttrStreamID)
	prevHash, _ := ad.EvaluateAttrString(audit.AttrPrevHash)
	typ, _ := ad.EvaluateAttrString(audit.AttrType)
	startsStream := seq == 1 && prevHash == hashHex([]byte(sid))

	var rows []*classad.ClassAd
	var breaks, details []string
	brk := func(kind, format string, args ...any) {
		breaks = append(breaks, kind)
		details = append(details, fmt.Sprintf(format, args...))
	}
	want := max(st.NextSeq, 1)

	switch {
	case st.StreamID != "" && sid != st.StreamID:
		if startsStream && typ == audit.TypeDiscontinuity {
			row := c.checkRow(TypeStreamChanged, sid, 1)
			row.InsertAttrString(audit.AttrPrevStreamID, st.StreamID)
			row.InsertAttr(AttrRecordSeq, st.AppliedSeq())
			row.InsertAttrString(AttrDetail, fmt.Sprintf("stream %s replaces %s after Seq %d", sid, st.StreamID, st.AppliedSeq()))
			rows = append(rows, row)
			st.StreamChanges++
		} else {
			brk(BreakStream, "StreamId changes from %s to %s at Seq %d without starting a new stream", st.StreamID, sid, seq)
		}
		c.newStream(sid)
		st.NextSeq = seq
		if startsStream {
			c.openFile(seq)
		}
	case seq < want:
		// A Seq already applied: storing it would give two rows one (StreamId, Seq).
		row := c.breakRow(sid, want, seq, typ, lineHash, []string{BreakSeq},
			[]string{fmt.Sprintf("Seq %d repeats or goes back; Seq %d was already applied", seq, want-1)})
		st.ChainBreaks++
		return []*classad.ClassAd{row}
	default:
		if st.StreamID == "" {
			st.StreamID = sid
		}
		expect := st.PrevHash
		if expect == "" && seq == 1 {
			expect = hashHex([]byte(sid))
		}
		if expect != "" && prevHash != expect {
			brk(BreakHash, "PrevHash %s does not match the previous line (%s)", prevHash, expect)
		}
		if seq != want {
			lf, okf := ad.EvaluateAttrInt(audit.AttrLostFirstSeq)
			ll, okl := ad.EvaluateAttrInt(audit.AttrLostLastSeq)
			if typ == audit.TypeDiscontinuity && okf && okl && lf == want && ll == seq-1 {
				rows = append(rows, c.gapRow(sid, lf, ll, GapWriteError, fmt.Sprintf("the source lost Seq %d-%d to a write error", lf, ll)))
			} else {
				brk(BreakSeq, "Seq %d follows %d", seq, want-1)
			}
		}
		if startsStream {
			c.openFile(seq)
		}
	}

	closing := c.rotation(ad, seq, typ, brk)

	if len(breaks) > 0 {
		rows = append(rows, c.breakRow(sid, seq, seq, typ, lineHash, breaks, details))
		st.ChainBreaks++
	}
	rows = append(rows, c.recordRow(ad, lineHash))
	if closing {
		c.openFile(0) // the next line opens the next file
	} else {
		c.fileWrite(raw)
	}
	st.PrevHash = lineHash
	st.NextSeq = seq + 1
	st.HeadSeq = max(st.HeadSeq, seq)
	st.Records++
	if t, ok := ad.EvaluateAttrInt(audit.AttrTime); ok {
		st.LastRecordTime = t
	}
	return rows
}

// rotation checks the journal's own records and updates the rotation state. It reports whether
// the line closes its file.
func (c *Checker) rotation(ad *classad.ClassAd, seq int64, typ string, brk func(kind, format string, args ...any)) (closing bool) {
	st := &c.State
	switch typ {
	case audit.TypeRotated:
		r, _ := ad.EvaluateAttrInt(audit.AttrRotationSeq)
		pos, _ := ad.EvaluateAttrString(audit.AttrPosition)
		switch pos {
		case audit.PositionEnd:
			if st.RotationSeq > 0 && r != st.RotationSeq+1 {
				brk(BreakRotationSeq, "RotationSeq %d follows %d", r, st.RotationSeq)
			}
			first, _ := ad.EvaluateAttrInt(audit.AttrFirstSeq)
			if st.FileFirstSeq > 0 && first != st.FileFirstSeq {
				brk(BreakRotationRange, "FirstSeq %d, but the file's first record is %d", first, st.FileFirstSeq)
			}
			if last, _ := ad.EvaluateAttrInt(audit.AttrLastSeq); last != seq {
				brk(BreakRotationRange, "LastSeq %d on record %d", last, seq)
			}
			if got, ok := c.fileSum(); ok {
				if want, _ := ad.EvaluateAttrString(audit.AttrFileHash); want != got {
					brk(BreakFileHash, "the file's lines hash to %s, not the rotation record's %s", got, want)
				}
			}
			st.RotationSeq, st.ExpectStart = r, r
			return true
		case audit.PositionStart:
			switch {
			case st.ExpectStart > 0 && r != st.ExpectStart:
				brk(BreakRotationSeq, "file opens rotation %d after a file closed by rotation %d", r, st.ExpectStart)
			case st.ExpectStart == 0 && st.RotationSeq > 0 && r != st.RotationSeq:
				brk(BreakRotationSeq, "file opens rotation %d after rotation %d", r, st.RotationSeq)
			}
			st.RotationSeq, st.ExpectStart = r, 0
			c.openFile(seq)
		}
	case audit.TypeDiscontinuity:
		if r, ok := ad.EvaluateAttrInt(audit.AttrRotationSeq); ok {
			st.RotationSeq = r
		}
		// Lines the server does not send (skipped bytes) may precede it in the file.
		st.FileHash = nil
	}
	return false
}

// openFile starts a new file whose first record is seq (0: not yet known).
func (c *Checker) openFile(seq int64) {
	h := sha256.New()
	b, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		c.State.FileHash = nil
		return
	}
	c.State.FileHash, c.State.FileFirstSeq = b, seq
}

// fileHasher restores the current file's hash state, or nil.
func (c *Checker) fileHasher() hash.Hash {
	if c.State.FileHash == nil {
		return nil
	}
	h := sha256.New()
	if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(c.State.FileHash); err != nil {
		return nil
	}
	return h
}

func (c *Checker) fileWrite(raw []byte) {
	h := c.fileHasher()
	if h == nil {
		c.State.FileHash = nil
		return
	}
	h.Write(raw)
	b, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		b = nil
	}
	c.State.FileHash = b
}

func (c *Checker) fileSum() (string, bool) {
	h := c.fileHasher()
	if h == nil {
		return "", false
	}
	return hex.EncodeToString(h.Sum(nil)), true
}

// stamp sets the verified identity and the collector's attributes on a row.
func (c *Checker) stamp(ad *classad.ClassAd) {
	for _, kv := range [][2]string{{audit.AttrHost, c.ID.Host}, {audit.AttrSubsys, c.ID.Subsys}, {audit.AttrDaemonName, c.ID.DaemonName}} {
		if kv[1] == "" {
			ad.Delete(kv[0])
		} else {
			ad.InsertAttrString(kv[0], kv[1])
		}
	}
	if c.ID.Source != "" {
		ad.InsertAttrString(AttrSource, c.ID.Source)
	}
	ad.InsertAttr(AttrIngestTime, c.now())
}

func (c *Checker) recordRow(ad *classad.ClassAd, lineHash string) *classad.ClassAd {
	c.stamp(ad)
	ad.InsertAttrString(AttrLineHash, lineHash)
	return ad
}

// checkRow is a row the collector writes about the stream at (stream, seq).
func (c *Checker) checkRow(typ, stream string, seq int64) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(audit.AttrType, typ)
	if stream != "" {
		ad.InsertAttrString(audit.AttrStreamID, stream)
	}
	ad.InsertAttr(audit.AttrSeq, seq)
	ad.InsertAttr(audit.AttrTime, time.Unix(c.now(), 0).UnixNano())
	c.stamp(ad)
	return ad
}

func (c *Checker) gapRow(stream string, first, last int64, reason, detail string) *classad.ClassAd {
	ad := c.checkRow(TypeGap, stream, first)
	ad.InsertAttr(audit.AttrFirstSeq, first)
	ad.InsertAttr(audit.AttrLastSeq, last)
	ad.InsertAttrString(audit.AttrReason, reason)
	ad.InsertAttrString(AttrDetail, detail)
	c.State.Gaps++
	c.State.GapRecords += last - first + 1
	return ad
}

func (c *Checker) breakRow(stream string, at, recordSeq int64, recordType, lineHash string, breaks, details []string) *classad.ClassAd {
	ad := c.checkRow(TypeChainBreak, stream, at)
	ad.InsertAttr(AttrRecordSeq, recordSeq)
	if recordType != "" {
		ad.InsertAttrString(AttrRecordType, recordType)
	}
	ad.InsertAttrString(AttrLineHash, lineHash)
	_ = ad.Set(AttrBreaks, breaks)
	ad.InsertAttrString(AttrDetail, strings.Join(details, "; "))
	return ad
}
