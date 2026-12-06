package repl

import (
	"fmt"
	"strings"
	"testing"
)

// Expressions as aggregate arguments, time_bucket arguments and GROUP BY keys, evaluated by the
// server.

// TestAggregateExpressionArgument: SUM/MIN/COUNT over an expression, alone and with a filter
// and an expression group key. Memory: u0 1024, 8192, 512; u1 2048, 16384.
func TestAggregateExpressionArgument(t *testing.T) {
	e, cleanup := groupExprExec(t)
	defer cleanup()
	r := mustExec(t, e, `SELECT Owner, SUM(Memory / 512) AS s, MIN(Memory * 2) AS m,
		COUNT(Memory > 2048 ? 1 : undefined) AS big FROM jobs GROUP BY Owner`)
	got := map[string]string{}
	for _, row := range r.Rows {
		got[row[0]] = strings.Join(row[1:], ",")
	}
	want := map[string]string{"u0": "19,1024,1", "u1": "36,4096,1"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	// An expression group key beside an expression argument, with a filter.
	r = mustExec(t, e, `SELECT `+sizeCase+` AS sz, SUM(Memory / 1024) FILTER (WHERE Owner == 'u0') AS s
		FROM jobs GROUP BY sz`)
	if got := rowsByKey(r, 0); got["big"] != "8" || got["small"] != "1" {
		t.Errorf("filtered expression sum by size: %v", r.Rows)
	}
	// No GROUP BY.
	r = mustExec(t, e, `SELECT SUM(Memory * 0 + 1) AS n FROM jobs`)
	if len(r.Rows) != 1 || r.Rows[0][0] != "5" {
		t.Errorf("ungrouped expression sum: %v", r.Rows)
	}
	// An aggregate inside the argument is still refused.
	if _, err := e.ExecString(`SELECT SUM(COUNT(*)) FROM jobs`); err == nil {
		t.Error("SUM(COUNT(*)) was accepted")
	}
}

// TestTimeBucketExpression: time_bucket over an expression groups on the server, as GROUP BY on
// an archive.
func TestTimeBucketExpression(t *testing.T) {
	const days, perDay = 3, 12
	e, cleanup, want := archiveExecBucketed(t, days, perDay)
	defer cleanup()
	r := mustExec(t, e, `SELECT time_bucket(CompletionDate + 0, '1d') AS day, Owner, COUNT(*) AS n
		FROM history GROUP BY day, Owner`)
	got := map[string]int64{}
	for _, row := range r.Rows {
		var n int64
		fmt.Sscan(row[2], &n)
		got[row[0]+"|"+strings.Trim(row[1], `"`)] = n
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got %v, want %v", got, want)
	}
	// The server answered: ANALYZE reports its tier and no rows crossed the wire.
	out := explainText(t, e, `EXPLAIN ANALYZE SELECT time_bucket(CompletionDate + 0, '1d') AS day, COUNT(*) FROM history GROUP BY day`)
	mustContain(t, out, "path: columnar aggregate on the archive")
	mustContain(t, out, "answered by:")
	if strings.Contains(out, "rows: fetched=") || strings.Contains(out, "ran: client-side") {
		t.Errorf("a time_bucket over an expression was reduced client-side:\n%s", out)
	}
}

// TestInsertSelectExpressions: INSERT ... SELECT with an expression primary-key column, a
// time_bucket over an expression, and an expression argument, all evaluated on the server.
func TestInsertSelectExpressions(t *testing.T) {
	const days, perDay = 2, 10
	e, cleanup, _ := archiveExecBucketed(t, days, perDay)
	defer cleanup()
	mustExec(t, e, `CREATE TABLE daily PRIMARY KEY (Day, Who)`)
	mustExec(t, e, `INSERT INTO daily SELECT time_bucket(CompletionDate + 0, '1d') AS Day,
		Owner ?: "UNKNOWN" AS Who, COUNT(*) AS N, SUM(JobStatus * 2) AS S
		FROM history GROUP BY Day, Who`)
	r := mustExec(t, e, `SELECT SUM(N) AS n, SUM(S) AS s, COUNT(*) AS rows FROM daily`)
	if len(r.Rows) != 1 || strings.Join(r.Rows[0], ",") != fmt.Sprintf("%d,%d,%d", days*perDay, days*perDay*8, days*3) {
		t.Errorf("rolled up %v", r.Rows)
	}
	// Re-running converges: the derived keys are the same.
	mustExec(t, e, `INSERT INTO daily SELECT time_bucket(CompletionDate + 0, '1d') AS Day,
		Owner ?: "UNKNOWN" AS Who, COUNT(*) AS N, SUM(JobStatus * 2) AS S
		FROM history GROUP BY Day, Who`)
	r = mustExec(t, e, `SELECT COUNT(*) FROM daily`)
	if r.Rows[0][0] != fmt.Sprint(days*3) {
		t.Errorf("rerun left %v rows", r.Rows)
	}
}
