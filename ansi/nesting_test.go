package ansi

import (
	"errors"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

// A predicate nested past maxNesting is refused as unsupported rather than recursed into: a stack
// overflow cannot be recovered, so it would take the whole process with it.
func TestNestingIsBounded(t *testing.T) {
	cols := KindsFromNames(map[string]Kind{"Cpus": KindInt})
	paren := func(n int) string { return strings.Repeat("(", n) + "Cpus = 1" + strings.Repeat(")", n) }
	not := func(n int) string { return strings.Repeat("NOT ", n) + "Cpus = 1" }

	// parseUnary is entered once for the comparison itself, so maxNesting-1 levels fit around it.
	for name, q := range map[string]string{"parentheses": paren(maxNesting - 1), "NOT": not(maxNesting - 1)} {
		if _, err := Lower(q, cols); err != nil {
			t.Errorf("%s within the bound: %v", name, err)
		}
	}
	for name, q := range map[string]string{
		"parentheses": paren(maxNesting),
		"NOT":         not(maxNesting),
		"mixed":       strings.Repeat("NOT (", maxNesting) + "Cpus = 1" + strings.Repeat(")", maxNesting),
	} {
		var u *Unsupported
		if _, err := Lower(q, cols); !errors.As(err, &u) {
			t.Errorf("%s past the bound: got %v, want Unsupported", name, err)
		}
	}
}

// A query builder may parenthesise every step of a chain, which nests once per term.
func TestParenthesisedChain(t *testing.T) {
	cols := KindsFromNames(map[string]Kind{"Cpus": KindInt})
	const terms = 1500
	q := strings.Repeat("(", terms) + "Cpus = 0" + strings.Repeat(" OR Cpus = 1)", terms)
	out, err := Lower(q, cols)
	if err != nil {
		t.Fatalf("a chain of %d terms was refused: %v", terms, err)
	}
	if _, err := classad.ParseExpr(out); err != nil {
		t.Errorf("the lowered chain does not parse: %v", err)
	}
}

// The bound is on nesting, not on length: siblings do not add up.
func TestNestingBoundIgnoresWidth(t *testing.T) {
	cols := KindsFromNames(map[string]Kind{"Cpus": KindInt})
	q := strings.TrimSuffix(strings.Repeat("NOT (Cpus = 1) AND ", maxNesting+100), " AND ")
	if _, err := Lower(q, cols); err != nil {
		t.Errorf("a wide, shallow predicate was refused: %v", err)
	}
}
