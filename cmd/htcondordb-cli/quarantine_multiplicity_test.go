package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
)

// TestQuarantineCopiesRepeatedCopies: segments holding an identity more than once. A segment
// goes when another kept segment holds each of its identities at least as many times.
func TestQuarantineCopiesRepeatedCopies(t *testing.T) {
	rec := func(seq int) string { return fmt.Sprintf("[Seq=%d]", seq) }
	times := func(seq, n int, more ...string) []string {
		var out []string
		for range n {
			out = append(out, rec(seq))
		}
		return append(out, more...)
	}
	for _, tc := range []struct {
		name   string
		segs   [][]string
		remove []bool
	}{
		{"same repeat in two copies", [][]string{times(7, 2, rec(1)), times(7, 2, rec(1))}, []bool{true, false}},
		{"the later copy holds it more often", [][]string{times(7, 2), times(7, 3)}, []bool{true, false}},
		{"the earlier copy holds it more often", [][]string{times(7, 3), times(7, 2)}, []bool{false, true}},
		{"a single record against a repeat", [][]string{times(7, 1), times(7, 2)}, []bool{true, false}},
		{"six identical copies", [][]string{
			times(7, 2, rec(1), rec(2)), times(7, 2, rec(1), rec(2)), times(7, 2, rec(1), rec(2)),
			times(7, 2, rec(1), rec(2)), times(7, 2, rec(1), rec(2)), times(7, 2, rec(1), rec(2)),
		}, []bool{true, true, true, true, true, false}},
		{"repeats split across segments", [][]string{times(7, 2), times(7, 1), times(7, 1)}, []bool{false, true, true}},
		{"a removed holder no longer counts", [][]string{times(7, 2), times(7, 2), times(8, 1)}, []bool{true, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := planOf(t, []string{"Seq"}, tc.segs)
			for i, want := range tc.remove {
				if p.segs[i].remove != want {
					t.Errorf("segment %d: remove %v, want %v (%s)", i+1, p.segs[i].remove, want, p.segs[i].reason)
				}
			}
			if _, err := p.totals(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestQuarantineCopiesVerifyCountsRepeats: verify refuses a plan that quarantines a segment
// holding an identity more often than any clean kept segment, though another kept segment holds
// it.
func TestQuarantineCopiesVerifyCountsRepeats(t *testing.T) {
	p := planOf(t, []string{"Seq"}, [][]string{{"[Seq=7]", "[Seq=7]"}, {"[Seq=7]"}})
	if p.segs[0].remove || !p.segs[1].remove {
		t.Fatalf("plan: %v %v", p.segs[0].remove, p.segs[1].remove)
	}
	p.segs[0].remove, p.segs[1].remove = true, false
	err := p.verify()
	if err == nil || !strings.Contains(err.Error(), "2 times") {
		t.Fatalf("verify: %v", err)
	}
	// A kept segment that is not clean does not count.
	p = planOf(t, []string{"Seq"}, [][]string{{"[Seq=7]", "[Seq=7]"}, {"[Seq=7]", "[Seq=7]"}})
	p.segs[1].clean = false
	p.segs[0].remove, p.segs[1].remove = true, false
	if err := p.verify(); err == nil {
		t.Fatal("verify accepted a quarantined segment whose only holder is damaged")
	}
}

// TestCheckAfterMoveCountsRepeats: the check after the move fails when no segment holds an
// identity as many times as one did before, though the identity is still present.
func TestCheckAfterMoveCountsRepeats(t *testing.T) {
	scan := func(segs ...[]int) *copyPlanner {
		p := newCopyPlanner([]string{"Seq"})
		for i, seqs := range segs {
			info := collections.SegmentInfo{Path: fmt.Sprintf("/x/0/seg-%d.d0.dat", i+1), FileNum: uint64(i + 1), Records: len(seqs)}
			if err := p.visit(info, nil); err != nil {
				t.Fatal(err)
			}
			for _, s := range seqs {
				ad := classad.New()
				ad.InsertAttr("Seq", int64(s))
				if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentAd, Ad: ad}); err != nil {
					t.Fatal(err)
				}
			}
		}
		return p
	}
	pre := scan([]int{7, 7, 1}, []int{7, 7, 1})
	if err := checkAfterMove(pre, scan([]int{7, 7, 1}), 3); err != nil {
		t.Fatalf("one full copy left: %v", err)
	}
	err := checkAfterMove(pre, scan([]int{7, 1}, []int{7}), 3)
	if err == nil || !strings.Contains(err.Error(), "fewer times") || !strings.Contains(err.Error(), "Seq=7") {
		t.Fatalf("each segment holds Seq=7 once: %v", err)
	}
}

// TestQuarantineCopiesApplyWithRepeatInSegment: a sealed segment holding one record twice, and
// a copy of it. The original goes, the copy stays, and the reopened archive returns the
// repeated record twice and every other record once.
func TestQuarantineCopiesApplyWithRepeatInSegment(t *testing.T) {
	const n = 400
	dbDir, adir := buildAuditArchive(t, n, func(i int) *classad.ClassAd {
		if i == 6 {
			return qtRow(5, "", "")
		}
		return qtRow(i, "", "")
	})
	orig, dup := copySealedSegment(t, adir)
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true})
	if err != nil {
		t.Fatal(err)
	}
	if l := verdictLine(t, out, orig); !strings.Contains(l, " quarantine ") {
		t.Errorf("the original is not quarantined: %s", l)
	}
	if l := verdictLine(t, out, dup); !strings.Contains(l, " keep ") || !strings.Contains(l, "repeat an identity") {
		t.Errorf("the copy: %s", l)
	}
	counts := identityCounts(t, dbDir)
	if len(counts) != n-1 {
		t.Errorf("%d identities after the move; want %d", len(counts), n-1)
	}
	for id, c := range counts {
		want := 1
		if strings.Contains(id, " 5 ") {
			want = 2
		}
		if c != want {
			t.Errorf("%s: %d records; want %d", id, c, want)
		}
	}
}
