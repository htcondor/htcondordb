package repl

import (
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

func wantParseError(t *testing.T, name, sql, want string) {
	t.Helper()
	if _, err := Parse(sql); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("%s: got %v, want an error containing %q", name, err, want)
	}
}

// Every way a statement can nest is refused past the bound rather than recursed into.
func TestParseNestingIsBounded(t *testing.T) {
	const over = maxNesting + 1
	rep := strings.Repeat
	wantParseError(t, "CASE conditions", "SELECT "+rep("CASE WHEN ", over)+"1"+rep(" THEN 1 END", over)+" FROM t", "deep")
	wantParseError(t, "scalar subqueries", "SELECT a FROM t WHERE a = "+rep("(SELECT a FROM t WHERE a = ", over)+"1"+rep(")", over), "deep")
	wantParseError(t, "derived tables", "SELECT a FROM "+rep("(SELECT a FROM ", over)+"t"+rep(") x", over), "deep")
	wantParseError(t, "EXPLAIN", rep("EXPLAIN ", over)+"SELECT a FROM t", "EXPLAIN cannot wrap another EXPLAIN")
	insert := "INSERT INTO s (a, n) SELECT a, COUNT(*) FROM t GROUP BY a"
	for _, lead := range []string{"", "EXPLAIN "} {
		wantParseError(t, lead+"CREATE SCHEDULE", rep(lead+"CREATE SCHEDULE s EVERY '1h' AS ", 20_000)+insert, "can be scheduled")
	}

	// An else-if chain, as a query builder may write one.
	chain := "SELECT " + rep("CASE WHEN a == 1 THEN 1 ELSE ", 400) + "0" + rep(" END", 400) + " AS x FROM t"
	if _, err := Parse(chain); err != nil {
		t.Errorf("400 nested CASEs: %v", err)
	}
	// Siblings do not add up.
	wide := "SELECT " + strings.TrimSuffix(rep("CASE WHEN a THEN 1 END, ", 4*maxNesting), ", ") + " FROM t"
	if _, err := Parse(wide); err != nil {
		t.Errorf("many sibling CASEs: %v", err)
	}
}

// A CASE operand is repeated for each WHEN, so CASEs nested there are bounded by the size of their
// translation, well inside the nesting bound.
func TestCaseExpansionIsBounded(t *testing.T) {
	const n = maxNesting / 2
	wantParseError(t, "nested operands", "SELECT "+strings.Repeat("CASE ", n)+"a"+
		strings.Repeat(" WHEN 1 THEN 1 WHEN 2 THEN 2 END", n)+" FROM t", "expand to more than")
}

// Merging a derived table puts its columns' own names, and in a join its alias, wherever the
// statement refers to them, so what that adds is bounded.
func TestDerivedTableRenamingIsBounded(t *testing.T) {
	long := strings.Repeat("x", 200_000)
	refs := func(ref string, n int) string { return strings.TrimSuffix(strings.Repeat(ref+" = 1 OR ", n), " OR ") }
	const want = "adds more than"
	wantParseError(t, "WHERE", "SELECT a FROM (SELECT "+long+" AS a FROM t) d WHERE "+refs("a", 100_000), want)
	wantParseError(t, "columns", "SELECT "+strings.Repeat("d.a, ", 1000)+"d.a FROM t JOIN (SELECT "+long+" AS a FROM t) d ON t.b == d.a", want)
	wantParseError(t, "alias", "SELECT t.b FROM t JOIN (SELECT a FROM t WHERE "+refs("a", 1000)+") "+long+" ON t.b == "+long+".a", want)

	st, err := Parse("SELECT a FROM (SELECT Owner AS a FROM t) d WHERE " + refs("a", 1000))
	if err != nil {
		t.Fatalf("an ordinary derived table: %v", err)
	}
	if n := strings.Count(st.Where, "Owner"); n != 1000 {
		t.Errorf("%d references renamed, want 1000", n)
	}
}

// A subquery that does not parse is an error, not a nil statement to be filled in.
func TestSubqueryParseErrorIsReported(t *testing.T) {
	for _, sql := range []string{
		"SELECT a FROM t WHERE a = (SELECT )",
		"SELECT a FROM t WHERE a IN (SELECT a FROM )",
		"SELECT a FROM (SELECT ) x",
	} {
		if _, err := Parse(sql); err == nil {
			t.Errorf("%s: parsed", sql)
		}
	}
}

// CASE keeps its translation, arm for arm.
func TestCaseTranslation(t *testing.T) {
	for sql, want := range map[string]string{
		"CASE WHEN a THEN 1 WHEN b THEN 2 ELSE 3 END": "((a) ? (1) : ((b) ? (2) : (3)))",
		"CASE a WHEN 1 THEN 10 WHEN 2 THEN 20 END":    "(((a) == (1)) ? (10) : (((a) == (2)) ? (20) : (undefined)))",
	} {
		st, err := Parse("SELECT " + sql + " AS x FROM t")
		if err != nil {
			t.Fatal(err)
		}
		if got := st.Items[0].Expr; got != want {
			t.Errorf("%s\n got %s\nwant %s", sql, got, want)
		}
		if _, err := classad.ParseExpr(st.Items[0].Expr); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}
