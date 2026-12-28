package ansi

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	cadparser "github.com/PelicanPlatform/classad/parser"
)

// Long AND and OR chains render as balanced trees. These tests check that the regrouping keeps
// the chain's meaning, and that lowering one and planning it stay linear in its length.

// chainCols are the columns of the generated predicates: one numeric column per term, so each
// term's state in an ad can be set independently of the others.
const chainWidth = 6

var chainCols = func() Columns {
	m := map[string]Kind{}
	for i := range chainWidth {
		m[fmt.Sprintf("A%d", i)] = KindInt
	}
	return KindsFromNames(m)
}()

// tree is a generated predicate, kept so it can be rendered both as SQL and as the left-deep
// ClassAd expression the lowering used to produce, which serves as the reference.
type tree struct {
	op   string // "AND", "OR", "NOT", or "" for a comparison
	col  int
	kids []tree
}

func (t tree) sql() string {
	switch t.op {
	case "":
		return fmt.Sprintf("A%d = 1", t.col)
	case "NOT":
		return "NOT (" + t.kids[0].sql() + ")"
	}
	parts := make([]string, len(t.kids))
	for i, k := range t.kids {
		parts[i] = "(" + k.sql() + ")"
	}
	return strings.Join(parts, " "+t.op+" ")
}

func (t tree) leftDeep() string {
	switch t.op {
	case "":
		return fmt.Sprintf("A%d == 1", t.col)
	case "NOT":
		return "!(" + t.kids[0].leftDeep() + ")"
	}
	op := map[string]string{"AND": "&&", "OR": "||"}[t.op]
	out := t.kids[0].leftDeep()
	for _, k := range t.kids[1:] {
		out = "(" + out + " " + op + " " + k.leftDeep() + ")"
	}
	return out
}

func genTree(r *rand.Rand, depth int) tree {
	if depth == 0 || r.IntN(4) == 0 {
		return tree{col: r.IntN(chainWidth)}
	}
	if r.IntN(6) == 0 {
		return tree{op: "NOT", kids: []tree{genTree(r, depth-1)}}
	}
	t := tree{op: []string{"AND", "OR"}[r.IntN(2)]}
	for range 2 + r.IntN(7) {
		t.kids = append(t.kids, genTree(r, depth-1))
	}
	return t
}

// chainAds sets each column to one of the four logical states a comparison can take: true
// (1), false (2), undefined (absent) and error (a string compared with a number).
func chainAds(t *testing.T) []*classad.ClassAd {
	t.Helper()
	states := []string{"1", "2", "", `"x"`}
	n := 1
	for range chainWidth {
		n *= len(states)
	}
	ads := make([]*classad.ClassAd, 0, n)
	for code := range n {
		var b strings.Builder
		b.WriteString("Pad = 0\n")
		for i, c := 0, code; i < chainWidth; i, c = i+1, c/len(states) {
			if s := states[c%len(states)]; s != "" {
				fmt.Fprintf(&b, "A%d = %s\n", i, s)
			}
		}
		ad, err := classad.ParseOld(b.String())
		if err != nil {
			t.Fatal(err)
		}
		ads = append(ads, ad)
	}
	return ads
}

func state(v classad.Value) string {
	switch {
	case v.IsUndefined():
		return "undefined"
	case v.IsError():
		return "error"
	}
	b, err := v.BoolValue()
	if err != nil {
		return "non-boolean " + v.String()
	}
	return fmt.Sprint(b)
}

// TestChainRegroupingKeepsMeaning compares each lowered predicate with the left-deep form over
// every combination of true, false, undefined and error in its operands. It compares the full
// value, not just whether a row is admitted, so a regrouping that turned an error into an
// undefined would fail here even though a WHERE clause cannot tell them apart.
func TestChainRegroupingKeepsMeaning(t *testing.T) {
	ads := chainAds(t)
	r := rand.New(rand.NewPCG(7, 11))
	var preds []tree
	// Flat chains of every short length, each operator.
	for _, op := range []string{"AND", "OR"} {
		for n := 2; n <= 12; n++ {
			c := tree{op: op}
			for i := range n {
				c.kids = append(c.kids, tree{col: i % chainWidth})
			}
			preds = append(preds, c)
		}
	}
	for range 200 {
		preds = append(preds, genTree(r, 4))
	}
	seen := map[string]bool{}
	for _, p := range preds {
		lowered, err := Lower(p.sql(), chainCols)
		if err != nil {
			t.Fatalf("Lower(%q): %v", p.sql(), err)
		}
		got, err := classad.ParseExpr(lowered)
		if err != nil {
			t.Fatalf("%q does not parse: %v", lowered, err)
		}
		want, err := classad.ParseExpr(p.leftDeep())
		if err != nil {
			t.Fatalf("reference %q does not parse: %v", p.leftDeep(), err)
		}
		for _, ad := range ads {
			g, w := state(got.Eval(ad)), state(want.Eval(ad))
			seen[w] = true
			if g != w {
				t.Fatalf("%s\nlowered to %s = %s\nleft-deep %s = %s\nover %s",
					p.sql(), lowered, g, p.leftDeep(), w, ad)
			}
		}
	}
	for _, s := range []string{"true", "false", "undefined", "error"} {
		if !seen[s] {
			t.Errorf("no predicate evaluated to %s, so that case went untested", s)
		}
	}
}

// TestLongChainMeaning checks chains long enough to need several levels of regrouping, over
// ads that decide them at the first term, the last, and not at all.
func TestLongChainMeaning(t *testing.T) {
	cols := KindsFromNames(map[string]Kind{"Cpus": KindInt})
	const n = 10_000
	or := "Cpus = 0" + strings.Repeat(" OR Cpus = 1", n-2) + " OR Cpus = 2"
	and := "Cpus > 0" + strings.Repeat(" AND Cpus > 1", n-2) + " AND Cpus > 2"
	cases := []struct {
		q, ad, want string
	}{
		{or, `Cpus = 0`, "true"},
		{or, `Cpus = 2`, "true"},
		{or, `Cpus = 3`, "false"},
		{or, `Pad = 0`, "undefined"},
		{or, `Cpus = "x"`, "error"},
		{and, `Cpus = 3`, "true"},
		{and, `Cpus = 2`, "false"},
		{and, `Cpus = 0`, "false"},
		{and, `Pad = 0`, "undefined"},
	}
	for _, c := range cases {
		lowered, err := Lower(c.q, cols)
		if err != nil {
			t.Fatal(err)
		}
		ex, err := classad.ParseExpr(lowered)
		if err != nil {
			t.Fatal(err)
		}
		ad, err := classad.ParseOld(c.ad)
		if err != nil {
			t.Fatal(err)
		}
		if got := state(ex.Eval(ad)); got != c.want {
			t.Errorf("%.40s... over %q = %s, want %s", c.q, c.ad, got, c.want)
		}
	}
}

// logicalDepth is the most && and || nodes on any path from the root of a parsed expression.
func logicalDepth(e ast.Expr) int {
	switch v := e.(type) {
	case *ast.ParenExpr:
		return logicalDepth(v.Inner)
	case *ast.UnaryOp:
		return logicalDepth(v.Expr)
	case *ast.BinaryOp:
		d := max(logicalDepth(v.Left), logicalDepth(v.Right))
		if v.Op == "&&" || v.Op == "||" {
			d++
		}
		return d
	}
	return 0
}

// TestLongChainsLowerShallow: the store's planner walks each || node's subtree, so a chain's
// depth decides whether planning it is n log n or n^2. Each shape here must lower to a tree
// whose depth grows with the logarithm of its length.
func TestLongChainsLowerShallow(t *testing.T) {
	cols := KindsFromNames(map[string]Kind{"Cpus": KindInt})
	const n = 1500 // inside maxNesting, so the parenthesised form is accepted
	shapes := map[string]string{
		"OR":               "Cpus = 0" + strings.Repeat(" OR Cpus = 1", n),
		"AND":              "Cpus > 0" + strings.Repeat(" AND Cpus > 1", n),
		"IN":               "Cpus IN (0" + strings.Repeat(", 1", n) + ")",
		"OR of ANDs":       "Cpus > 0 AND Cpus < 9" + strings.Repeat(" OR Cpus > 1 AND Cpus < 8", n),
		"parenthesised OR": strings.Repeat("(", n) + "Cpus = 0" + strings.Repeat(" OR Cpus = 1)", n),
		"right-nested OR":  strings.Repeat("Cpus = 1 OR (", n) + "Cpus = 0" + strings.Repeat(")", n),
	}
	for name, q := range shapes {
		out, err := Lower(q, cols)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		e, err := cadparser.ParseExpr(out)
		if err != nil {
			t.Fatalf("%s: the lowered chain does not parse: %v", name, err)
		}
		// log2(3000) is under 12; leave room for a level of ANDs inside each term.
		if d := logicalDepth(e); d > 30 {
			t.Errorf("%s: a chain of %d terms lowered to a tree %d deep", name, n, d)
		}
	}
}

// TestLowerScalesLinearly times chains of n and 4n terms. Linear lowering takes about four
// times as long on the longer one and quadratic about sixteen; the threshold sits between
// them with room for a noisy machine.
func TestLowerScalesLinearly(t *testing.T) {
	cols := KindsFromNames(map[string]Kind{"Owner": KindString, "Cpus": KindInt})
	shapes := map[string]func(n int) string{
		"OR":  func(n int) string { return "Owner = 'a'" + strings.Repeat(" OR Owner = 'b'", n) },
		"AND": func(n int) string { return "Cpus > 0" + strings.Repeat(" AND Cpus > 1", n) },
		"IN":  func(n int) string { return "Owner IN ('a'" + strings.Repeat(", 'b'", n) + ")" },
	}
	timeLower := func(q string) time.Duration {
		best := time.Duration(1<<63 - 1)
		for range 3 {
			start := time.Now()
			if _, err := Lower(q, cols); err != nil {
				t.Fatal(err)
			}
			best = min(best, time.Since(start))
		}
		return best
	}
	const n = 10_000
	for name, gen := range shapes {
		short, long := timeLower(gen(n)), timeLower(gen(4*n))
		if ratio := float64(long) / float64(max(short, time.Microsecond)); ratio > 10 {
			t.Errorf("%s: %d terms took %v and %d took %v, %.1fx for 4x the terms",
				name, n, short, 4*n, long, ratio)
		}
	}
}
