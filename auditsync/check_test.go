package auditsync

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/golang-htcondor/audit"
)

// chainGen writes journal lines as the journal's writer does: each line's PrevHash is the SHA-256
// of the line before (the stream's id for Seq 1), and rotations close a file with its hash and Seq
// range and open the next with the same RotationSeq.
type chainGen struct {
	sid       string
	seq       int64
	prev      []byte
	file      bytes.Buffer
	fileFirst int64
	lines     [][]byte
}

func newGen(sid string) *chainGen { return &chainGen{sid: sid} }

func (g *chainGen) line(typ string, set func(ad *classad.ClassAd)) []byte {
	g.seq++
	ad := classad.New()
	ad.InsertAttrString(audit.AttrStreamID, g.sid)
	ad.InsertAttr(audit.AttrSeq, g.seq)
	if g.prev == nil {
		ad.InsertAttrString(audit.AttrPrevHash, hashHex([]byte(g.sid)))
	} else {
		ad.InsertAttrString(audit.AttrPrevHash, hashHex(g.prev))
	}
	ad.InsertAttr(audit.AttrTime, time.Unix(1_800_000_000, 0).UnixNano()+g.seq)
	ad.InsertAttrString(audit.AttrType, typ)
	ad.InsertAttrString(audit.AttrHost, "claimed.example.org")
	ad.InsertAttrString(audit.AttrSubsys, "SCHEDD")
	ad.InsertAttrString(audit.AttrDaemonName, "claimed")
	if set != nil {
		set(ad)
	}
	raw := []byte(ad.String() + "\n")
	if g.file.Len() == 0 {
		g.fileFirst = g.seq
	}
	g.prev = raw
	g.lines = append(g.lines, raw)
	return raw
}

func (g *chainGen) records(n int) {
	for i := 0; i < n; i++ {
		raw := g.line("session.created", func(ad *classad.ClassAd) { ad.InsertAttrString(audit.AttrUser, "alice@pool") })
		g.file.Write(raw)
	}
}

// rotate closes the file as rotation r and opens the next.
func (g *chainGen) rotate(r int64) { g.rotateWith(r, nil) }

func (g *chainGen) rotateWith(r int64, edit func(ad *classad.ClassAd)) {
	sum := sha256.Sum256(g.file.Bytes())
	first := g.fileFirst
	g.line(audit.TypeRotated, func(ad *classad.ClassAd) {
		ad.InsertAttr(audit.AttrRotationSeq, r)
		ad.InsertAttrString(audit.AttrPosition, audit.PositionEnd)
		ad.InsertAttr(audit.AttrFirstSeq, first)
		ad.InsertAttr(audit.AttrLastSeq, g.seq)
		ad.InsertAttrString(audit.AttrFileHash, hex.EncodeToString(sum[:]))
		if edit != nil {
			edit(ad)
		}
	})
	g.file.Reset()
	raw := g.line(audit.TypeRotated, func(ad *classad.ClassAd) {
		ad.InsertAttr(audit.AttrRotationSeq, r)
		ad.InsertAttrString(audit.AttrPosition, audit.PositionStart)
	})
	g.file.Write(raw)
}

// feed runs lines through a checker and returns every row, and the check rows by Type.
func feed(t *testing.T, c *Checker, lines [][]byte) (rows []*classad.ClassAd, checks map[string][]*classad.ClassAd) {
	t.Helper()
	checks = map[string][]*classad.ClassAd{}
	for _, l := range lines {
		for _, row := range c.Line(l) {
			rows = append(rows, row)
			if typ, _ := row.EvaluateAttrString(audit.AttrType); typ == TypeChainBreak || typ == TypeGap || typ == TypeStreamChanged {
				checks[typ] = append(checks[typ], row)
			}
		}
	}
	return rows, checks
}

func breaksOf(row *classad.ClassAd) []string {
	v := row.EvaluateAttr(AttrBreaks)
	list, _ := v.ListValue()
	var out []string
	for _, e := range list {
		if s, err := e.StringValue(); err == nil {
			out = append(out, s)
		}
	}
	return out
}

func checker() *Checker {
	return &Checker{ID: Identity{Source: "SCHEDD/ap1", Host: "ap1.example.org", Subsys: "SCHEDD", DaemonName: "ap1.example.org"},
		Now: func() time.Time { return time.Unix(1_900_000_000, 0) }}
}

// A chain written as the journal writes it, across two rotations, passes every check, and each
// row carries the verified identity and the line's hash.
func TestCheckGoodChain(t *testing.T) {
	g := newGen("s1")
	g.records(5)
	g.rotate(1)
	g.records(3)
	g.rotate(2)
	g.records(2)
	c := checker()
	rows, checks := feed(t, c, g.lines)
	if len(checks) != 0 {
		t.Fatalf("check rows on a good chain: %v", checks)
	}
	if len(rows) != len(g.lines) || c.State.Records != int64(len(g.lines)) {
		t.Fatalf("%d rows, %d records for %d lines", len(rows), c.State.Records, len(g.lines))
	}
	st := c.State
	if st.NextSeq != g.seq+1 || st.RotationSeq != 2 || st.ChainBreaks != 0 || st.PrevHash != hashHex(g.prev) {
		t.Errorf("state %+v", st)
	}
	for i, row := range rows {
		host, _ := row.EvaluateAttrString(audit.AttrHost)
		name, _ := row.EvaluateAttrString(audit.AttrDaemonName)
		lh, _ := row.EvaluateAttrString(AttrLineHash)
		it, _ := row.EvaluateAttrInt(AttrIngestTime)
		if host != "ap1.example.org" || name != "ap1.example.org" || lh != hashHex(g.lines[i]) || it != 1_900_000_000 {
			t.Fatalf("row %d: Host %q DaemonName %q LineHash %q IngestTime %d", i, host, name, lh, it)
		}
	}
}

// An edited line breaks the chain at the next line, whose PrevHash no longer matches; the
// edited line's file also fails its rotation's file hash. Ingestion continues.
func TestCheckEditedLine(t *testing.T) {
	g := newGen("s1")
	g.records(5)
	g.rotate(1)
	g.records(2)
	lines := slices.Clone(g.lines)
	lines[2] = bytes.Replace(lines[2], []byte("alice@pool"), []byte("mallory@pool"), 1)
	c := checker()
	rows, checks := feed(t, c, lines)
	breaks := checks[TypeChainBreak]
	if len(breaks) != 2 {
		t.Fatalf("want 2 chain_break rows (the next line's hash, the file hash), got %d", len(breaks))
	}
	if seq, _ := breaks[0].EvaluateAttrInt(AttrRecordSeq); seq != 4 || !slices.Contains(breaksOf(breaks[0]), BreakHash) {
		t.Errorf("first break at Seq %d, kinds %v; want Seq 4, hash", seq, breaksOf(breaks[0]))
	}
	if !slices.Contains(breaksOf(breaks[1]), BreakFileHash) {
		t.Errorf("second break kinds %v; want file_hash", breaksOf(breaks[1]))
	}
	if c.State.ChainBreaks != 2 || c.State.Records != int64(len(lines)) || len(rows) != len(lines)+2 {
		t.Errorf("breaks %d, records %d, rows %d", c.State.ChainBreaks, c.State.Records, len(rows))
	}
}

// A removed line is a Seq break (and a hash break) at the line after it.
func TestCheckSkippedSeq(t *testing.T) {
	g := newGen("s1")
	g.records(6)
	lines := slices.Delete(slices.Clone(g.lines), 2, 3)
	c := checker()
	_, checks := feed(t, c, lines)
	breaks := checks[TypeChainBreak]
	if len(breaks) != 1 {
		t.Fatalf("want 1 chain_break row, got %d", len(breaks))
	}
	kinds := breaksOf(breaks[0])
	if !slices.Contains(kinds, BreakSeq) || !slices.Contains(kinds, BreakHash) {
		t.Errorf("break kinds %v; want seq and hash", kinds)
	}
	if c.State.NextSeq != 7 {
		t.Errorf("NextSeq %d after the break; ingestion should continue to 7", c.State.NextSeq)
	}
}

// A RotationSeq that skips is a break, with the hash chain intact.
func TestCheckSkippedRotationSeq(t *testing.T) {
	g := newGen("s1")
	g.records(2)
	g.rotate(1)
	g.records(2)
	g.rotate(3)
	g.records(1)
	_, checks := feed(t, checker(), g.lines)
	breaks := checks[TypeChainBreak]
	if len(breaks) != 1 || !slices.Equal(breaksOf(breaks[0]), []string{BreakRotationSeq}) {
		t.Fatalf("breaks %v; want one rotation_seq", checks)
	}
}

// A closing rotation record whose FirstSeq does not name the file's first record is a break.
func TestCheckRotationRange(t *testing.T) {
	g := newGen("s1")
	g.records(3)
	g.rotate(1)
	g.records(2)
	g.rotateWith(2, func(ad *classad.ClassAd) { ad.InsertAttr(audit.AttrFirstSeq, 1) })
	_, checks := feed(t, checker(), g.lines)
	breaks := checks[TypeChainBreak]
	if len(breaks) != 1 || !slices.Equal(breaksOf(breaks[0]), []string{BreakRotationRange}) {
		t.Fatalf("breaks %v; want one rotation_range", checks)
	}
}

// The header's Gap is a gap row naming the missing range, not a break; the first record after it
// cannot have its PrevHash checked and is not reported.
func TestCheckGap(t *testing.T) {
	g := newGen("s1")
	g.records(15)
	c := checker()
	rows, restart := c.Header(audit.Header{StreamID: "s1", OldestSeq: 11, HeadSeq: 15, Gap: true, GapFirstSeq: 1, GapLastSeq: 10})
	if restart || len(rows) != 1 {
		t.Fatalf("header: restart %t, %d rows", restart, len(rows))
	}
	if typ, _ := rows[0].EvaluateAttrString(audit.AttrType); typ != TypeGap {
		t.Fatalf("header row type %q", typ)
	}
	first, _ := rows[0].EvaluateAttrInt(audit.AttrFirstSeq)
	last, _ := rows[0].EvaluateAttrInt(audit.AttrLastSeq)
	reason, _ := rows[0].EvaluateAttrString(audit.AttrReason)
	if first != 1 || last != 10 || reason != GapExpired {
		t.Errorf("gap %d-%d %q", first, last, reason)
	}
	_, checks := feed(t, c, g.lines[10:])
	if len(checks) != 0 {
		t.Errorf("check rows after a gap: %v", checks)
	}
	if c.State.Gaps != 1 || c.State.GapRecords != 10 || c.State.NextSeq != 16 || c.State.Lag() != 0 {
		t.Errorf("state %+v", c.State)
	}
}

// A header naming a different stream resets the cursor to Seq 1 of it and asks for a restart; a
// stream-starting discontinuity in the lines does the same without one.
func TestCheckStreamChange(t *testing.T) {
	c := checker()
	c.State = State{StreamID: "old", NextSeq: 41, PrevHash: "abc", RotationSeq: 3}
	rows, restart := c.Header(audit.Header{StreamID: "new", StreamChanged: true, HeadSeq: 7})
	if !restart || len(rows) != 1 {
		t.Fatalf("restart %t, %d rows", restart, len(rows))
	}
	if typ, _ := rows[0].EvaluateAttrString(audit.AttrType); typ != TypeStreamChanged {
		t.Errorf("row type %q", typ)
	}
	if prev, _ := rows[0].EvaluateAttrString(audit.AttrPrevStreamID); prev != "old" {
		t.Errorf("PrevStreamId %q", prev)
	}
	if st := c.State; st.StreamID != "new" || st.NextSeq != 1 || st.PrevHash != "" || st.RotationSeq != 0 || st.StreamChanges != 1 {
		t.Errorf("state after the change %+v", st)
	}

	// In the lines: s1 runs to Seq 3, then s2 starts with a discontinuity naming it.
	a := newGen("s1")
	a.records(3)
	b := newGen("s2")
	b.line(audit.TypeDiscontinuity, func(ad *classad.ClassAd) { ad.InsertAttrString(audit.AttrPrevStreamID, "s1") })
	b.records(2)
	c = checker()
	_, checks := feed(t, c, append(slices.Clone(a.lines), b.lines...))
	if len(checks[TypeChainBreak]) != 0 || len(checks[TypeStreamChanged]) != 1 {
		t.Fatalf("checks %v; want one stream_changed and no break", checks)
	}
	if c.State.StreamID != "s2" || c.State.NextSeq != 4 {
		t.Errorf("state %+v", c.State)
	}
}

// A write_error discontinuity naming the Seq it lost is a gap; a Seq jump without one is a break.
func TestCheckWriteErrorGap(t *testing.T) {
	g := newGen("s1")
	g.records(3)
	g.seq += 2 // Seq 4 and 5 were lost
	g.line(audit.TypeDiscontinuity, func(ad *classad.ClassAd) {
		ad.InsertAttrString(audit.AttrFound, "write_error")
		ad.InsertAttr(audit.AttrLostFirstSeq, 4)
		ad.InsertAttr(audit.AttrLostLastSeq, 5)
	})
	g.records(2)
	c := checker()
	_, checks := feed(t, c, g.lines)
	if len(checks[TypeChainBreak]) != 0 || len(checks[TypeGap]) != 1 {
		t.Fatalf("checks %v; want one gap and no break", checks)
	}
	gap := checks[TypeGap][0]
	first, _ := gap.EvaluateAttrInt(audit.AttrFirstSeq)
	last, _ := gap.EvaluateAttrInt(audit.AttrLastSeq)
	reason, _ := gap.EvaluateAttrString(audit.AttrReason)
	if first != 4 || last != 5 || reason != GapWriteError {
		t.Errorf("gap %d-%d %q", first, last, reason)
	}
	if c.State.GapRecords != 2 || c.State.NextSeq != 9 {
		t.Errorf("state %+v", c.State)
	}

	// The same jump with no discontinuity explaining it.
	h := newGen("s1")
	h.records(3)
	h.seq += 2
	h.records(2)
	_, checks = feed(t, checker(), h.lines)
	if len(checks[TypeGap]) != 0 || len(checks[TypeChainBreak]) != 1 || !slices.Equal(breaksOf(checks[TypeChainBreak][0]), []string{BreakSeq}) {
		t.Fatalf("checks %v; want one seq break", checks)
	}
}

// A Seq already applied is reported and not stored again.
func TestCheckRepeatedSeq(t *testing.T) {
	g := newGen("s1")
	g.records(3)
	c := checker()
	feed(t, c, g.lines)
	rows := c.Line(g.lines[1])
	if len(rows) != 1 {
		t.Fatalf("%d rows for a repeated line", len(rows))
	}
	if typ, _ := rows[0].EvaluateAttrString(audit.AttrType); typ != TypeChainBreak {
		t.Errorf("row type %q", typ)
	}
	if c.State.NextSeq != 4 || c.State.Records != 3 {
		t.Errorf("state %+v", c.State)
	}
}

// The file hash state survives a cursor round trip, so a restart mid-file still checks it.
func TestCheckFileHashAcrossRestart(t *testing.T) {
	g := newGen("s1")
	g.records(2)
	g.rotate(1)
	g.records(3)
	g.rotate(2)
	c := checker()
	feed(t, c, g.lines[:5])
	b, err := json.Marshal(c.State)
	if err != nil {
		t.Fatal(err)
	}
	c2 := checker()
	if err := json.Unmarshal(b, &c2.State); err != nil {
		t.Fatal(err)
	}
	_, checks := feed(t, c2, g.lines[5:])
	if len(checks) != 0 {
		t.Errorf("checks after a restart: %v", checks)
	}
	if c2.State.RotationSeq != 2 {
		t.Errorf("RotationSeq %d", c2.State.RotationSeq)
	}
}
