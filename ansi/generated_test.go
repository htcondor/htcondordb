package ansi

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
)

// The byte-mutating fuzzer does not reach deep nesting: the thousandth parenthesis covers no code
// the tenth did not, so nothing steers it there. This generates it instead, by wrapping a
// comparison in the grammar's own recursive forms.

// nestForms wrap a predicate in one more level each. levels is how many levels of parseUnary the
// form opens around what it wraps.
var nestForms = []struct {
	open, close string
	levels      int
}{
	{"(", ")", 1},
	{"NOT ", "", 1},
	{"NOT (", ")", 2},
	{"(Cpus = 2 AND ", ")", 1},
	{"(Cpus IN (1, 2, 3) OR ", ")", 1},
	{"(Cpus <> 3 OR ", " AND Cpus BETWEEN 1 AND 4)", 1},
}

// nestPredicate wraps a comparison until it is at least want levels deep, choosing each form with
// pick, and returns the depth reached.
func nestPredicate(want int, pick func() int) (string, int) {
	var open strings.Builder
	var closes []string
	depth := 0
	for depth < want {
		f := nestForms[pick()]
		open.WriteString(f.open)
		closes = append(closes, f.close)
		depth += f.levels
	}
	open.WriteString("Cpus = 1")
	for i := len(closes) - 1; i >= 0; i-- {
		open.WriteString(closes[i])
	}
	return open.String(), depth
}

func checkNested(t *testing.T, q string, depth int) {
	t.Helper()
	out, err := Lower(q, KindsFromNames(map[string]Kind{"Cpus": KindInt}))
	head := q[:min(len(q), 120)]
	if depth < maxNesting { // the comparison is a level of its own
		if err != nil {
			t.Fatalf("depth %d refused: %v\n%s", depth, err, head)
		}
		if len(out) > 64*len(q) {
			t.Fatalf("depth %d: %d bytes lowered to %d\n%s", depth, len(q), len(out), head)
		}
		return
	}
	var u *Unsupported
	if !errors.As(err, &u) {
		t.Fatalf("depth %d: got %v, want Unsupported\n%s", depth, err, head)
	}
}

func TestGeneratedNesting(t *testing.T) {
	// Each form alone, around the bound and far past it.
	for i := range nestForms {
		for _, want := range []int{1, 10, maxNesting - 2, maxNesting, maxNesting + 1, 100_000} {
			q, depth := nestPredicate(want, func() int { return i })
			checkNested(t, q, depth)
		}
	}
	// Mixtures. The seed is fixed, so a failure repeats.
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 300 {
		want := 1 + r.IntN(300)
		if i%60 == 0 { // lowering a deep one is slow, so few reach the bound
			want = maxNesting - 5 + r.IntN(10)
		}
		q, depth := nestPredicate(want, func() int { return r.IntN(len(nestForms)) })
		checkNested(t, q, depth)
	}
}
