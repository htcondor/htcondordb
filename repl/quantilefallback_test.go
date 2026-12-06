package repl

import (
	"fmt"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/htcondordb/arrowtype"
)

// The distribution aggregates against a server that lacks them, and their client-side reduction.

var quantileQueries = []string{
	`SELECT MEDIAN(Memory) AS m, STDDEV(Memory) AS sd FROM jobs`,
	`SELECT Owner, PERCENTILE(Memory, 0.5) AS p, MIN(Cpus) AS c FROM jobs GROUP BY Owner ORDER BY Owner`,
	`SELECT Memory > 4096 AS big, MEDIAN(Memory) AS m FROM jobs GROUP BY big ORDER BY big`,
	`SELECT PERCENTILE(Cpus * 2, 0.25) AS p FROM jobs`,
}

// TestQuantileFallbackMutableAgrees: a mutable table is reduced here, matching the server exactly,
// whether the server lacks only the distribution aggregates or every expression feature.
func TestQuantileFallbackMutableAgrees(t *testing.T) {
	for _, strip := range [][]dbrpc.Feature{
		{dbrpc.FeatQuantiles},
		{dbrpc.FeatGroupExpr, dbrpc.FeatAggExpr, dbrpc.FeatQuantiles},
	} {
		full, old := exprPairExec(t, strip...)
		for _, q := range quantileQueries {
			a, b := runRows(full, q), runRows(old, q)
			if strings.HasPrefix(a, "ERR") || a != b {
				t.Errorf("without %v: %s\n   new server: %s\n   old server: %s", strip, q, a, b)
			}
		}
	}
}

// TestQuantileFallbackArchiveRefuses: over an archive the fallback is refused, naming the feature.
func TestQuantileFallbackArchiveRefuses(t *testing.T) {
	full, old := exprPairExec(t, dbrpc.FeatQuantiles)
	q := `SELECT MEDIAN(Memory) AS m FROM history`
	if a := runRows(full, q); strings.HasPrefix(a, "ERR") {
		t.Fatalf("new server refused: %s", a)
	}
	if b := runRows(old, q); !strings.Contains(b, `did not advertise "quantiles"`) || !strings.Contains(b, `"history"`) {
		t.Errorf("old server: %s", b)
	}
}

// The approximate forms are exact client-side, so they are compared above only through their
// exact counterparts; TestQuantileFallbackApprox holds them to the sketch's error.

// TestDistributionClientMatchesServer: inside a transaction the reduction runs here; it must give
// the server's answer, in the server's spelling, integers past 2^53 included.
func TestDistributionClientMatchesServer(t *testing.T) {
	full, _ := exprPairExec(t)
	mustExec(t, full, "CREATE TABLE q")
	for i, v := range []string{"2.0", "1.5", "512", "1024", "true", "\"str\"", "3.0", "9007199254740993", "1000000"} {
		mustExec(t, full, fmt.Sprintf("INSERT INTO q (Key, V) VALUES ('r%d', %s)", i, v))
	}
	qs := []string{
		`SELECT MEDIAN(V) AS a FROM q`,
		`SELECT MEDIAN(V) AS a FROM q WHERE V =!= 3.0`,
		`SELECT PERCENTILE(V, 0) AS a FROM q`,
		`SELECT PERCENTILE(V, 0.29) AS a FROM q`,
		`SELECT PERCENTILE(V, 1) AS a FROM q`,
		`SELECT PERCENTILE(V, 0.75) AS a FROM q WHERE V > 100`,
		`SELECT STDDEV(V) AS a FROM q WHERE V < 1000`,
		`SELECT MEDIAN(V) AS a FROM q WHERE V == 2.0 || V == 3.0`,
		`SELECT MEDIAN(V) AS a FROM q WHERE V > 999999 && V < 1000001`,
	}
	server := map[string]string{}
	for _, q := range qs {
		server[q] = runRows(full, q)
	}
	mustExec(t, full, "BEGIN")
	mustExec(t, full, "INSERT INTO q (Key, Z) VALUES ('zz', 1)") // no V: skipped by every reducer
	for _, q := range qs {
		if c := runRows(full, q); c != server[q] {
			t.Errorf("%s\n   server: %s\n   client: %s", q, server[q], c)
		}
	}
	mustExec(t, full, "ROLLBACK")
}

// TestArrowDistributionChecksColumn: the attribute a distribution aggregate summarizes must be one
// the reader may name, as for SUM.
func TestArrowDistributionChecksColumn(t *testing.T) {
	mem := intColumn("t", "t")
	mem.Name = "Memory"
	table := []arrowtype.Decision{mem}
	for q, wantErr := range map[string]bool{
		`SELECT MEDIAN(Secret) FROM jobs`:          true,
		`SELECT STDDEV(Secret) FROM jobs`:          true,
		`SELECT PERCENTILE(Secret, 0.5) FROM jobs`: true,
		`SELECT MEDIAN(Memory) FROM jobs`:          false,
		`SELECT MEDIAN(Memory * 2) FROM jobs`:      false,
	} {
		st, err := Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if _, err := ArrowDecisions(st, table); (err != nil) != wantErr {
			t.Errorf("%s: err=%v, want an error: %v", q, err, wantErr)
		}
	}
}

// TestQuantileFallbackApprox: client-side, an approximate aggregate is the exact value of the rank
// the sketch answers, so the two agree within the sketch's relative error.
func TestQuantileFallbackApprox(t *testing.T) {
	full, old := exprPairExec(t, dbrpc.FeatQuantiles)
	for _, q := range []string{`SELECT APPROX_MEDIAN(Memory) FROM jobs`, `SELECT APPROX_PERCENTILE(Cpus * 3, 0.9) FROM jobs`} {
		var a, b float64
		ra, err := full.ExecString(q)
		if err != nil {
			t.Fatal(err)
		}
		rb, err := old.ExecString(q)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Sscan(ra.Rows[0][0], &a)
		fmt.Sscan(rb.Rows[0][0], &b)
		if b == 0 || a < b*0.99 || a > b*1.01 {
			t.Errorf("%s: server %v, client %v", q, a, b)
		}
	}
}

// firstValueAgg is a site aggregate whose answer cannot be mistaken for a median: the count of the
// numbers it saw, negated.
type firstValueAgg struct{}

func (firstValueAgg) NewAccumulator() db.Accumulator { return &firstValueAcc{} }

type firstValueAcc struct{ n int64 }

func (a *firstValueAcc) Add(v classad.Value) {
	if v.IsInteger() || v.IsReal() {
		a.n--
	}
}
func (a *firstValueAcc) Result() classad.Value { return classad.NewIntValue(a.n) }
func (a *firstValueAcc) Merge(o db.Accumulator) {
	if b, ok := o.(*firstValueAcc); ok {
		a.n += b.n
	}
}

// TestRegisteredAggregateShadowsBuiltin: a site aggregate registered under a distribution
// aggregate's name keeps it -- on the server path and on the client-side fallback.
func TestRegisteredAggregateShadowsBuiltin(t *testing.T) {
	if err := db.RegisterAggregate("Median", firstValueAgg{}); err != nil {
		t.Fatal(err)
	}
	defer db.UnregisterAggregate("Median")
	full, old := exprPairExec(t, dbrpc.FeatQuantiles)
	for name, e := range map[string]*Executor{"server": full, "client fallback": old} {
		if r := runRows(e, `SELECT median(Memory) AS m FROM jobs`); r != "m => -5" {
			t.Errorf("%s: %s, want the registered aggregate's -5", name, r)
		}
	}
	// Inside a transaction, too.
	mustExec(t, full, "BEGIN")
	if r := runRows(full, `SELECT MEDIAN(Memory) AS m FROM jobs`); r != "m => -5" {
		t.Errorf("transaction: %s", r)
	}
	mustExec(t, full, "ROLLBACK")
	// PERCENTILE, unregistered, is still the built-in.
	if r := runRows(full, `SELECT PERCENTILE(Memory, 0) AS p FROM jobs`); r != "p => 512" {
		t.Errorf("built-in PERCENTILE: %s", r)
	}
}

// TestRegisteredPercentileLeavesApproxBuiltin: with a site aggregate registered as PERCENTILE, the
// client-side APPROX_PERCENTILE and APPROX_MEDIAN are still the built-in rank, never an empty cell.
func TestRegisteredPercentileLeavesApproxBuiltin(t *testing.T) {
	if err := db.RegisterAggregate("percentile", firstValueAgg{}); err != nil {
		t.Fatal(err)
	}
	defer db.UnregisterAggregate("percentile")
	full, old := exprPairExec(t, dbrpc.FeatQuantiles)
	const q = `SELECT MEDIAN(Memory) AS m, APPROX_PERCENTILE(Memory, 0.5) AS a, APPROX_MEDIAN(Memory) AS b FROM jobs`
	rs, err := full.ExecString(q)
	if err != nil {
		t.Fatal(err)
	}
	rc, err := old.ExecString(q)
	if err != nil {
		t.Fatal(err)
	}
	if rs.Rows[0][0] != rc.Rows[0][0] {
		t.Errorf("MEDIAN: server %s, client %s", rs.Rows[0][0], rc.Rows[0][0])
	}
	for i := 1; i < 3; i++ {
		var a, b float64
		fmt.Sscan(rs.Rows[0][i], &a)
		if _, err := fmt.Sscan(rc.Rows[0][i], &b); err != nil || b < a*0.99 || b > a*1.01 {
			t.Errorf("column %d: server %q, client %q", i, rs.Rows[0][i], rc.Rows[0][i])
		}
	}
	// The registered PERCENTILE itself is the site aggregate on both paths.
	if r := runRows(old, `SELECT percentile(Memory) AS p FROM jobs`); r != "p => -5" {
		t.Errorf("registered percentile client-side: %s", r)
	}
}
