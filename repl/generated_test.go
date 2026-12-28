package repl

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

// The byte-mutating fuzzer does not reach deep nesting: the hundredth CASE covers no code the
// third did not, so nothing steers it there. This generates it instead, by wrapping an expression
// in the grammar's own recursive forms.

// nestForms wrap a scalar expression in one more level each.
var nestForms = []struct{ name, open, close string }{
	{"CASE operand", "CASE ", " WHEN 1 THEN 2 WHEN 3 THEN 4 ELSE 5 END"},
	{"CASE condition", "CASE WHEN ", " THEN 1 ELSE 2 END"},
	{"CASE value", "CASE a WHEN ", " THEN 1 ELSE 2 END"},
	{"CASE result", "CASE WHEN b THEN ", " ELSE 2 END"},
	{"CASE else", "CASE a WHEN 1 THEN 2 ELSE ", " END"},
	{"scalar subquery", "(SELECT a FROM t WHERE a = ", ")"},
}

// nestExpr wraps `a` in depth forms chosen by pick.
func nestExpr(depth int, pick func() int) string {
	var b strings.Builder
	closes := make([]string, depth)
	for i := range depth {
		f := nestForms[pick()]
		b.WriteString(f.open)
		closes[depth-1-i] = f.close
	}
	b.WriteString("a")
	for _, c := range closes {
		b.WriteString(c)
	}
	return b.String()
}

// checkNested parses an expression depth forms deep. Past the bound it must be refused; within it,
// it may be (operands multiply), but only by one of the limits, and what is accepted is bounded.
func checkNested(t *testing.T, expr string, depth int) error {
	t.Helper()
	sql := "SELECT a FROM t WHERE a = " + expr
	st, err := Parse(sql)
	head := sql[:min(len(sql), 160)]
	switch {
	case err == nil && depth > maxNesting:
		t.Fatalf("depth %d parsed\n%s", depth, head)
	case err == nil:
		if n := len(fmt.Sprintf("%+v", *st)); n > 4*maxCaseBytes {
			t.Fatalf("depth %d: %d bytes parsed to a statement of %d\n%s", depth, len(sql), n, head)
		}
	case !strings.Contains(err.Error(), "deep") && !strings.Contains(err.Error(), "expand to more than"):
		t.Fatalf("depth %d: refused, but not by a limit: %v\n%s", depth, err, head)
	}
	return err
}

func TestGeneratedNesting(t *testing.T) {
	// Each form alone, shallow, around the bound and far past it.
	for i, f := range nestForms {
		for _, depth := range []int{1, 5, maxNesting - 1, maxNesting, maxNesting + 1, 20_000} {
			err := checkNested(t, nestExpr(depth, func() int { return i }), depth)
			if depth <= 5 && err != nil {
				t.Errorf("%s, depth %d: %v", f.name, depth, err)
			}
		}
	}
	// Mixtures. The seed is fixed, so a failure repeats.
	r := rand.New(rand.NewPCG(1, 2))
	for range 300 {
		depth := 1 + r.IntN(2*maxNesting)
		checkNested(t, nestExpr(depth, func() int { return r.IntN(len(nestForms)) }), depth)
	}
}
