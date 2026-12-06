package repl

import (
	"strings"
	"testing"
)

// MEDIAN, PERCENTILE(x, p), APPROX_MEDIAN, APPROX_PERCENTILE(x, p) and STDDEV, parsed and
// computed by the server. Memory: u0 1024, 8192, 512; u1 2048, 16384.
func TestDistributionAggregates(t *testing.T) {
	e, cleanup := groupExprExec(t)
	defer cleanup()
	r := mustExec(t, e, `SELECT Owner, MEDIAN(Memory) AS med, PERCENTILE(Memory / 512, 0.5) AS p50,
		PERCENTILE(Memory, 1) AS top, STDDEV(Memory) AS sd, APPROX_MEDIAN(Memory) AS am,
		APPROX_PERCENTILE(Memory * 2, 0) AS ap0 FROM jobs GROUP BY Owner ORDER BY Owner`)
	if len(r.Rows) != 2 {
		t.Fatalf("rows %v", r.Rows)
	}
	u0, u1 := r.Rows[0], r.Rows[1]
	// u0 sorted 512, 1024, 8192: median 1024; Memory/512 = 1, 2, 16, rank floor(1.5)=1 -> 2.
	if u0[1] != "1024" || u0[2] != "2" || u0[3] != "8192" {
		t.Errorf("u0 = %v", u0)
	}
	// u1 sorted 2048, 16384: median is the mean of the two.
	if u1[1] != "9216" { // the mean of the middle two, as the server renders it
		t.Errorf("u1 median = %v", u1)
	}
	if !strings.HasPrefix(u0[4], "4293.8865") { // sample stddev of 512, 1024, 8192
		t.Errorf("u0 stddev = %v", u0[4])
	}
	// Bad fractions are refused at parse time.
	for _, sql := range []string{
		`SELECT PERCENTILE(Memory, 1.5) FROM jobs`,
		`SELECT PERCENTILE(Memory) FROM jobs`,
		`SELECT PERCENTILE(Memory, Owner) FROM jobs`,
		`SELECT MEDIAN(*) FROM jobs`,
	} {
		if _, err := e.ExecString(sql); err == nil {
			t.Errorf("%s was accepted", sql)
		}
	}
	// A header names the fraction.
	r = mustExec(t, e, `SELECT PERCENTILE(Memory, 0.25) FROM jobs`)
	if r.Columns[0] != "PERCENTILE(Memory, 0.25)" {
		t.Errorf("header %q", r.Columns[0])
	}
}
