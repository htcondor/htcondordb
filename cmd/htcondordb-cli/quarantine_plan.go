package main

// Choosing the segment files of a closed archive that hold nothing but copies of records other
// segments keep, by a record identity the application names as attributes.
//
// The store's own fields cannot do this. A segment rewritten under another dictionary or into
// columnar form holds the same records in different bytes, so bytes do not compare; one commit
// writes many ads at one sequence number, and an archive record has an empty key, so (seq, key)
// is not an identity either.

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
)

// maxRepeatExamples bounds the repeated identities quoted per segment.
const maxRepeatExamples = 3

// planSeg is one segment file as the scan found it, and the plan's verdict on it.
type planSeg struct {
	info collections.SegmentInfo
	// clean: the segment read whole -- no error, no damage. Only a clean segment's records count
	// as copies another segment may rely on.
	clean bool
	// delivered is how many records the scan passed for this segment.
	delivered int
	// ids is the identity of each record that has a complete one, in file order, repeats
	// included.
	ids []uint32

	recErr, nonAd, system, superseded int
	missing, nonLiteral               []int // per identity attribute
	repeated                          int
	repeatExamples                    []string

	// The verdict.
	remove bool
	reason string
}

// copyPlanner is the scan's state and the plan made from it. Identities are interned: each
// identity attribute's values are numbered (an integer is carried inline), an identity is the
// concatenated uvarints of those numbers, and each distinct identity gets a dense uint32.
type copyPlanner struct {
	attrs  []string
	groupN int // leading identity attributes the per-group summary groups by

	vals []map[string]uint64 // per attribute: interned non-inline values
	ids  map[string]uint32
	buf  []byte

	// Per identity.
	cover   []uint32 // clean segments holding it, as scanned
	lastSeg []int32  // the last segment it was seen in, to find repeats within one
	groupOf []uint32

	groups      map[string]uint32
	groupLabels [][]string

	segs []*planSeg
	cur  int32

	// keeper[id] is a clean kept segment holding id, or -1; set by verify.
	keeper []int32
}

func newCopyPlanner(attrs []string) *copyPlanner {
	p := &copyPlanner{
		attrs:  attrs,
		groupN: min(2, len(attrs)),
		vals:   make([]map[string]uint64, len(attrs)),
		ids:    map[string]uint32{},
		groups: map[string]uint32{},
		cur:    -1,
	}
	for i := range p.vals {
		p.vals[i] = map[string]uint64{}
	}
	return p
}

// visit is the ScanSegments callback.
func (p *copyPlanner) visit(seg collections.SegmentInfo, rec *collections.SegmentRecord) error {
	if rec == nil {
		ps := &planSeg{
			info:       seg,
			clean:      seg.Err == nil && !seg.Damaged && seg.DamagedRecords == 0,
			missing:    make([]int, len(p.attrs)),
			nonLiteral: make([]int, len(p.attrs)),
		}
		p.segs = append(p.segs, ps)
		p.cur = int32(len(p.segs) - 1)
		return nil
	}
	if p.cur < 0 {
		return fmt.Errorf("segment scan passed a record before its segment")
	}
	ps := p.segs[p.cur]
	ps.delivered++
	switch {
	case rec.Err != nil:
		ps.recErr++
		return nil
	case rec.Kind != collections.SegmentAd || rec.Ad == nil:
		ps.nonAd++
		return nil
	case rec.System:
		ps.system++
		return nil
	case rec.SupersededBy != 0:
		ps.superseded++
		return nil
	}
	if len(p.ids) >= math.MaxUint32 {
		return fmt.Errorf("more than %d distinct identities", uint32(math.MaxUint32))
	}
	id, ok := p.identity(ps, rec.Ad)
	if !ok {
		return nil
	}
	if p.lastSeg[id] == p.cur {
		ps.repeated++
		if len(ps.repeatExamples) < maxRepeatExamples {
			ps.repeatExamples = append(ps.repeatExamples, p.render(rec.Ad))
		}
	} else {
		p.lastSeg[id] = p.cur
		if ps.clean {
			p.cover[id]++
		}
	}
	ps.ids = append(ps.ids, id)
	return nil
}

// literal is the value of an identity attribute's expression when the expression is a literal:
// a string, integer, real or boolean literal, or a minus sign directly on an integer or real
// literal (how a negative number is written). Nothing is evaluated: an expression that would
// evaluate to a constant, such as 1+1 or time(), is not a literal.
func literal(e ast.Expr) (classad.Value, bool) {
	switch x := e.(type) {
	case *ast.StringLiteral:
		return classad.NewStringValue(x.Value), true
	case *ast.IntegerLiteral:
		return classad.NewIntValue(x.Value), true
	case *ast.RealLiteral:
		return classad.NewRealValue(x.Value), true
	case *ast.BooleanLiteral:
		return classad.NewBoolValue(x.Value), true
	case *ast.UnaryOp:
		if x.Op != "-" {
			return classad.Value{}, false
		}
		switch y := x.Expr.(type) {
		case *ast.IntegerLiteral:
			if y.Value == math.MinInt64 {
				return classad.Value{}, false
			}
			return classad.NewIntValue(-y.Value), true
		case *ast.RealLiteral:
			return classad.NewRealValue(-y.Value), true
		}
	}
	return classad.Value{}, false
}

// renderAttr writes an attribute's expression for a report: its literal value, or the
// expression as written.
func renderAttr(ad *classad.ClassAd, name string) string {
	expr, ok := ad.Lookup(name)
	if !ok {
		return "(absent)"
	}
	if v, ok := literal(expr.AST()); ok {
		return v.String()
	}
	return expr.String()
}

// identity interns ad's identity, or reports on ps why it has none: an identity attribute is
// absent, or its expression is not a literal (see literal).
func (p *copyPlanner) identity(ps *planSeg, ad *classad.ClassAd) (uint32, bool) {
	p.buf = p.buf[:0]
	complete := true
	groupLen := 0
	for i, name := range p.attrs {
		if i == p.groupN {
			groupLen = len(p.buf)
		}
		expr, ok := ad.Lookup(name)
		if !ok {
			ps.missing[i]++
			complete = false
			continue
		}
		v, ok := literal(expr.AST())
		if !ok {
			ps.nonLiteral[i]++
			complete = false
			continue
		}
		tok, ok := p.token(i, v)
		if !ok {
			ps.nonLiteral[i]++
			complete = false
			continue
		}
		p.buf = binary.AppendUvarint(p.buf, tok)
	}
	if !complete {
		return 0, false
	}
	if p.groupN == len(p.attrs) {
		groupLen = len(p.buf)
	}
	if id, ok := p.ids[string(p.buf)]; ok {
		return id, true
	}
	id := uint32(len(p.ids))
	p.ids[string(p.buf)] = id
	p.cover = append(p.cover, 0)
	p.lastSeg = append(p.lastSeg, -1)
	g, ok := p.groups[string(p.buf[:groupLen])]
	if !ok {
		g = uint32(len(p.groupLabels))
		p.groups[string(p.buf[:groupLen])] = g
		label := make([]string, p.groupN)
		for i := range label {
			label[i] = renderAttr(ad, p.attrs[i])
		}
		p.groupLabels = append(p.groupLabels, label)
	}
	p.groupOf = append(p.groupOf, g)
	return id, true
}

// token numbers one identity attribute's value. An integer within 61 bits is carried inline
// (zigzagged, low bit 0); every other value is interned per attribute with its type, so 1, 1.0,
// true and "1" are four values (low bit 1).
func (p *copyPlanner) token(i int, v classad.Value) (uint64, bool) {
	var key string
	switch v.Type() {
	case classad.IntegerValue:
		n, _ := v.IntValue()
		if n >= -(1<<60) && n < 1<<60 {
			return (uint64(n<<1) ^ uint64(n>>63)) << 1, true
		}
		key = "i" + strconv.FormatInt(n, 10)
	case classad.StringValue:
		s, _ := v.StringValue()
		key = "s" + s
	case classad.RealValue:
		f, _ := v.RealValue()
		key = "r" + strconv.FormatUint(math.Float64bits(f), 16)
	case classad.BooleanValue:
		b, _ := v.BoolValue()
		key = "b" + strconv.FormatBool(b)
	default:
		return 0, false
	}
	n, ok := p.vals[i][key]
	if !ok {
		n = uint64(len(p.vals[i]))<<1 | 1
		p.vals[i][key] = n
	}
	return n, true
}

// render writes ad's identity attributes for a report.
func (p *copyPlanner) render(ad *classad.ClassAd) string {
	parts := make([]string, len(p.attrs))
	for i, name := range p.attrs {
		parts[i] = name + "=" + renderAttr(ad, name)
	}
	return strings.Join(parts, " ")
}

// candidateReason is why ps may not be quarantined whatever the other segments hold, or "".
func (p *copyPlanner) candidateReason(ps *planSeg) string {
	in := ps.info
	switch {
	case in.Err != nil:
		return fmt.Sprintf("unreadable: %v", in.Err)
	case in.Damaged || in.DamagedRecords > 0:
		why := fmt.Sprintf("%d damaged record(s)", in.DamagedRecords)
		if len(in.Damage) > 0 {
			why = in.Damage[0]
		}
		return "damaged: " + why
	case in.Records == 0:
		return "holds no records"
	case ps.delivered != in.Records:
		return fmt.Sprintf("the scan passed %d of its %d records", ps.delivered, in.Records)
	case ps.recErr > 0:
		return fmt.Sprintf("%d record(s) do not decode", ps.recErr)
	case ps.nonAd > 0:
		return fmt.Sprintf("%d record(s) are not whole ads (delta or delete)", ps.nonAd)
	case ps.system > 0:
		return fmt.Sprintf("%d record(s) are in the system keyspace", ps.system)
	case ps.superseded > 0:
		return fmt.Sprintf("%d record(s) are superseded", ps.superseded)
	}
	var lacks []string
	for i, name := range p.attrs {
		if ps.missing[i] > 0 {
			lacks = append(lacks, fmt.Sprintf("%d record(s) lack %s", ps.missing[i], name))
		}
		if ps.nonLiteral[i] > 0 {
			lacks = append(lacks, fmt.Sprintf("%d record(s) have a %s that is not a string, integer, real or boolean literal",
				ps.nonLiteral[i], name))
		}
	}
	if len(lacks) > 0 {
		return "no complete identity: " + strings.Join(lacks, ", ")
	}
	return ""
}

// holder is a clean segment holding an identity, and how many times it holds it.
type holder struct {
	seg int32
	n   uint32
}

// repeatHolders maps each identity that some clean segment holds more than once to every clean
// segment holding it, with its count there. An identity not in the map is held at most once by
// each clean segment.
func (p *copyPlanner) repeatHolders() map[uint32][]holder {
	count := make([]uint32, len(p.ids))
	repeated := map[uint32][]holder{}
	for _, ps := range p.segs {
		if !ps.clean || ps.repeated == 0 {
			continue
		}
		for _, id := range ps.ids {
			count[id]++
			if count[id] == 2 {
				repeated[id] = nil
			}
		}
		for _, id := range ps.ids {
			count[id] = 0
		}
	}
	if len(repeated) == 0 {
		return repeated
	}
	for i, ps := range p.segs {
		if !ps.clean {
			continue
		}
		for _, id := range ps.ids {
			if _, ok := repeated[id]; ok {
				count[id]++
			}
		}
		for _, id := range ps.ids {
			if count[id] > 0 {
				repeated[id] = append(repeated[id], holder{int32(i), count[id]})
				count[id] = 0
			}
		}
	}
	return repeated
}

// repeatExampleNote is the end of a kept segment's reason when some of its identities repeat
// within it.
func repeatExampleNote(ps *planSeg) string {
	if ps.repeated == 0 {
		return ""
	}
	return fmt.Sprintf("; %d record(s) repeat an identity already in this segment (%s)",
		ps.repeated, strings.Join(ps.repeatExamples, "; "))
}

// plan decides every segment's verdict. A segment named in exclude is kept with the reason
// given. Candidates are visited lowest file number first, so the newest copy of a record is the
// one kept; a candidate is quarantined only when each identity it holds is held, at least as
// many times, by some other clean segment still kept (not necessarily the same segment for
// every identity).
func (p *copyPlanner) plan(exclude map[string]string) {
	cover := slices.Clone(p.cover)
	repeated := p.repeatHolders()
	removed := make([]bool, len(p.segs))
	var order []int
	for i, ps := range p.segs {
		ps.remove = false
		ps.reason = p.candidateReason(ps)
		if ps.reason == "" {
			if why, ok := exclude[ps.info.Path]; ok {
				ps.reason = why
			}
		}
		if ps.reason == "" {
			order = append(order, i)
		}
	}
	sort.SliceStable(order, func(a, b int) bool {
		sa, sb := p.segs[order[a]].info, p.segs[order[b]].info
		if sa.FileNum != sb.FileNum {
			return sa.FileNum < sb.FileNum
		}
		return sa.Shard < sb.Shard
	})
	for _, i := range order {
		ps := p.segs[i]
		distinct, alone := 0, 0
		var seen map[uint32]bool // repeated identities already counted for ps
		for _, id := range ps.ids {
			hs, rep := repeated[id]
			if !rep {
				// Held at most once by any clean segment, ps (a candidate, so clean) included.
				distinct++
				if cover[id] < 2 {
					alone++
				}
				continue
			}
			if seen[id] {
				continue
			}
			if seen == nil {
				seen = map[uint32]bool{}
			}
			seen[id] = true
			distinct++
			if !heldAsOften(hs, int32(i), removed) {
				alone++
			}
		}
		if alone > 0 {
			ps.reason = fmt.Sprintf("%d of its %d identities are held by no other kept segment as often as here",
				alone, distinct)
			continue
		}
		ps.remove = true
		removed[i] = true
		for _, id := range ps.ids {
			if _, rep := repeated[id]; !rep {
				cover[id]--
			}
		}
	}
	for _, ps := range p.segs {
		if !ps.remove {
			ps.reason += repeatExampleNote(ps)
		}
	}
}

// heldAsOften reports whether a clean segment other than seg, and not removed, holds the identity
// hs describes at least as many times as seg does.
func heldAsOften(hs []holder, seg int32, removed []bool) bool {
	var need uint32
	for _, h := range hs {
		if h.seg == seg {
			need = h.n
		}
	}
	for _, h := range hs {
		if h.seg != seg && !removed[h.seg] && h.n >= need {
			return true
		}
	}
	return false
}

// verify checks the plan from scratch, without the counts plan worked from: no segment is
// quarantined that is not a candidate, every identity remains in a kept segment, and every
// identity of a quarantined segment remains in one clean kept segment at least as many times.
// It fills keeper with, for each identity, the clean kept segment holding it most often.
func (p *copyPlanner) verify() error {
	n := len(p.ids)
	p.keeper = make([]int32, n)
	for i := range p.keeper {
		p.keeper[i] = -1
	}
	keptMax := make([]uint32, n)
	count := make([]uint32, n)
	kept := make([]bool, n)
	for i, ps := range p.segs {
		if ps.remove {
			if why := p.candidateReason(ps); why != "" {
				return fmt.Errorf("plan check: %s is to be quarantined but is not a candidate: %s", ps.info.Path, why)
			}
			continue
		}
		for _, id := range ps.ids {
			kept[id] = true
			if ps.clean {
				count[id]++
			}
		}
		for _, id := range ps.ids {
			if c := count[id]; c > 0 {
				if c > keptMax[id] {
					keptMax[id] = c
					p.keeper[id] = int32(i)
				}
				count[id] = 0
			}
		}
	}
	for id, ok := range kept {
		if !ok {
			return fmt.Errorf("plan check: identity %d would be held by no kept segment", id)
		}
	}
	for _, ps := range p.segs {
		if !ps.remove {
			continue
		}
		for _, id := range ps.ids {
			count[id]++
		}
		var bad error
		for _, id := range ps.ids {
			c := count[id]
			if c == 0 {
				continue
			}
			count[id] = 0
			switch {
			case bad != nil:
			case p.keeper[id] < 0:
				bad = fmt.Errorf("plan check: %s holds identity %d, which no clean kept segment holds", ps.info.Path, id)
			case c > keptMax[id]:
				bad = fmt.Errorf("plan check: %s holds identity %d %d times, and no clean kept segment holds it that often",
					ps.info.Path, id, c)
			}
		}
		if bad != nil {
			return bad
		}
	}
	return nil
}

// keepersOf lists the file numbers of the clean kept segments verify found holding ps's
// identities, at most limit of them, and how many there are.
func (p *copyPlanner) keepersOf(ps *planSeg, limit int) ([]uint64, int) {
	seen := map[int32]bool{}
	for _, id := range ps.ids {
		if k := p.keeper[id]; k >= 0 {
			seen[k] = true
		}
	}
	var nums []uint64
	for k := range seen {
		nums = append(nums, p.segs[k].info.FileNum)
	}
	slices.Sort(nums)
	if len(nums) > limit {
		return nums[:limit], len(nums)
	}
	return nums, len(nums)
}

// removePaths lists the segment files the plan quarantines, in file order.
func (p *copyPlanner) removePaths() []string {
	var out []string
	for _, ps := range p.segs {
		if ps.remove {
			out = append(out, ps.info.Path)
		}
	}
	return out
}

// planTotals is the plan's arithmetic.
type planTotals struct {
	Segments       int `json:"segments"`
	Quarantined    int `json:"quarantined"`
	RecordsScanned int `json:"records_scanned"`
	Distinct       int `json:"distinct_identities"`
	After          int `json:"records_after"`
	// The remainder of After over Distinct: records kept without a complete identity, repeats
	// of an identity within one kept segment, and identities held by more than one kept segment.
	KeptNoIdentity int `json:"kept_without_identity"`
	KeptRepeats    int `json:"kept_repeats_within_segment"`
	KeptCross      int `json:"kept_in_more_than_one_segment"`
}

func (p *copyPlanner) totals() (planTotals, error) {
	t := planTotals{Segments: len(p.segs), Distinct: len(p.ids)}
	mark := make([]int32, len(p.ids))
	for i := range mark {
		mark[i] = -1
	}
	occ := make([]uint32, len(p.ids))
	for i, ps := range p.segs {
		t.RecordsScanned += ps.info.Records
		if ps.remove {
			t.Quarantined++
			continue
		}
		t.After += ps.info.Records
		t.KeptNoIdentity += ps.info.Records - len(ps.ids)
		t.KeptRepeats += ps.repeated
		for _, id := range ps.ids {
			if mark[id] != int32(i) {
				mark[id] = int32(i)
				occ[id]++
			}
		}
	}
	for _, c := range occ {
		if c == 0 {
			return t, fmt.Errorf("plan check: an identity is held by no kept segment")
		}
		t.KeptCross += int(c) - 1
	}
	if t.After != t.Distinct+t.KeptNoIdentity+t.KeptRepeats+t.KeptCross {
		return t, fmt.Errorf("plan check: %d records kept is not %d identities + %d without one + %d repeated + %d in more than one kept segment",
			t.After, t.Distinct, t.KeptNoIdentity, t.KeptRepeats, t.KeptCross)
	}
	return t, nil
}

// groupRow is one line of the per-group summary.
type groupRow struct {
	Label                    []string
	Records, Distinct, After int
}

// groupSummary counts records, distinct identities and records kept per value of the leading
// identity attributes, sorted by those values.
func (p *copyPlanner) groupSummary() []groupRow {
	rows := make([]groupRow, len(p.groupLabels))
	for g := range rows {
		rows[g].Label = p.groupLabels[g]
	}
	for _, g := range p.groupOf {
		rows[g].Distinct++
	}
	for _, ps := range p.segs {
		for _, id := range ps.ids {
			g := p.groupOf[id]
			rows[g].Records++
			if !ps.remove {
				rows[g].After++
			}
		}
	}
	sort.Slice(rows, func(a, b int) bool {
		return slices.Compare(rows[a].Label, rows[b].Label) < 0
	})
	return rows
}

// maxCounts is, for each identity, the most times one segment holds it.
func (p *copyPlanner) maxCounts() []uint32 {
	most := make([]uint32, len(p.ids))
	count := make([]uint32, len(p.ids))
	for _, ps := range p.segs {
		for _, id := range ps.ids {
			count[id]++
		}
		for _, id := range ps.ids {
			most[id] = max(most[id], count[id])
			count[id] = 0
		}
	}
	return most
}

// checkAfterMove compares a scan made after the move with the one made before it, sharing
// nothing with the plan: post is a fresh planner, so its values and identities are numbered
// afresh and are matched to pre's through the values themselves. Every identity pre saw must
// be in post, held by one segment as many times as pre's segments held it at most, and post
// must hold wantRecords records.
func checkAfterMove(pre, post *copyPlanner, wantRecords int) error {
	var problems []string
	got := 0
	for _, ps := range post.segs {
		got += ps.info.Records
	}
	if got != wantRecords {
		problems = append(problems, fmt.Sprintf("%d record(s), where the plan left %d", got, wantRecords))
	}
	// Each of post's value numbers as pre numbered the same value; inline integers are the same.
	trans := make([]map[uint64]uint64, len(pre.attrs))
	for i := range pre.attrs {
		trans[i] = make(map[uint64]uint64, len(post.vals[i]))
		for key, t2 := range post.vals[i] {
			if t1, ok := pre.vals[i][key]; ok {
				trans[i][t2] = t1
			}
		}
	}
	found := make([]bool, len(pre.ids))
	postMost := make([]uint32, len(pre.ids))
	postCounts := post.maxCounts()
	var buf []byte
next:
	for key := range post.ids {
		buf = buf[:0]
		rest := []byte(key)
		for i := range pre.attrs {
			tok, n := binary.Uvarint(rest)
			if n <= 0 {
				return fmt.Errorf("check after the move: malformed identity")
			}
			rest = rest[n:]
			if tok&1 == 1 {
				t1, ok := trans[i][tok]
				if !ok {
					continue next // a value the first scan never saw
				}
				tok = t1
			}
			buf = binary.AppendUvarint(buf, tok)
		}
		if id, ok := pre.ids[string(buf)]; ok {
			found[id] = true
			postMost[id] = postCounts[post.ids[key]]
		}
	}
	missing := 0
	for _, f := range found {
		if !f {
			missing++
		}
	}
	if missing > 0 {
		problems = append(problems, fmt.Sprintf("%d of %d identities missing (%s)",
			missing, len(pre.ids), strings.Join(pre.renderMissing(found, maxRepeatExamples), "; ")))
	}
	preMost := pre.maxCounts()
	enough := make([]bool, len(pre.ids))
	fewer := 0
	for id := range enough {
		enough[id] = !found[id] || postMost[id] >= preMost[id]
		if !enough[id] {
			fewer++
		}
	}
	if fewer > 0 {
		problems = append(problems, fmt.Sprintf("%d identities held fewer times by any one segment than before (%s)",
			fewer, strings.Join(pre.renderMissing(enough, maxRepeatExamples), "; ")))
	}
	if len(problems) > 0 {
		return fmt.Errorf("%s", strings.Join(problems, ", "))
	}
	return nil
}

// renderMissing writes up to limit of the identities found does not mark.
func (p *copyPlanner) renderMissing(found []bool, limit int) []string {
	rev := make([]map[uint64]string, len(p.attrs))
	for i := range p.vals {
		rev[i] = make(map[uint64]string, len(p.vals[i]))
		for key, tok := range p.vals[i] {
			rev[i][tok] = key
		}
	}
	var out []string
	for key, id := range p.ids {
		if found[id] || len(out) >= limit {
			continue
		}
		rest := []byte(key)
		parts := make([]string, len(p.attrs))
		for i, name := range p.attrs {
			tok, n := binary.Uvarint(rest)
			if n <= 0 {
				break
			}
			rest = rest[n:]
			parts[i] = name + "=" + renderToken(tok, rev[i])
		}
		out = append(out, strings.Join(parts, " "))
	}
	return out
}

// renderToken writes a value token: an inline integer, or an interned value by its key.
func renderToken(tok uint64, rev map[uint64]string) string {
	if tok&1 == 0 {
		z := tok >> 1
		return strconv.FormatInt(int64(z>>1)^-int64(z&1), 10)
	}
	key := rev[tok]
	if key == "" {
		return "?"
	}
	switch key[0] {
	case 's':
		return strconv.Quote(key[1:])
	case 'r':
		if bits, err := strconv.ParseUint(key[1:], 16, 64); err == nil {
			return strconv.FormatFloat(math.Float64frombits(bits), 'g', -1, 64)
		}
	}
	return key[1:]
}
