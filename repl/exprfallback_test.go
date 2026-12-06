package repl

import (
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/htcondordb/arrowtype"
)

// Expression aggregates against a server that cannot evaluate them: a mutable table is reduced
// here over projected rows and must answer what the server answers; an archive is refused.

// exprFeatureSet is what a server from before expression aggregates lacks.
var exprFeatureSet = []dbrpc.Feature{dbrpc.FeatGroupExpr, dbrpc.FeatAggExpr}

// exprPairExec serves one catalog to two executors: full sees the server's advertisement, old the
// advertisement with strip struck out. jobs is a mutable table, history an archive, with the same
// five rows.
func exprPairExec(t *testing.T, strip ...dbrpc.Feature) (full, old *Executor) {
	t.Helper()
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	arch, err := cat.CreateArchiveTable("history", db.ArchiveConfig{})
	if err != nil {
		t.Fatal(err)
	}
	s := dbrpc.NewServerCatalog(cat)
	var clients []*dbrpc.Client
	dial := func(attrs map[string]string) *Executor {
		cp, sp := net.Pipe()
		go func() { _ = s.ServeConnOpts(dbrpc.NewStreamConn(sp), dbrpc.ServeOptions{Privileged: true}) }()
		c := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(attrs))
		clients = append(clients, c)
		return NewExecutor(c, ExecConfig{})
	}
	attrs := s.SessionAttrs()
	full = dial(attrs)
	oa := attrs
	for _, f := range strip {
		oa = withoutFeature(oa, f)
	}
	old = dial(oa)
	t.Cleanup(func() {
		for _, c := range clients {
			c.Close()
		}
		s.Close()
		cat.Close()
	})
	mustExec(t, full, "CREATE TABLE jobs")
	for i, m := range []int{1024, 2048, 8192, 16384, 512} {
		row := fmt.Sprintf("Owner = \"u%d\"; Memory = %d; Cpus = %d; QDate = %d", i%2, m, 1<<i, 1700000000+i*86400)
		mustExec(t, full, fmt.Sprintf(
			"INSERT INTO jobs (Key, Owner, Memory, Cpus, QDate) VALUES ('k%d', 'u%d', %d, %d, %d)",
			i, i%2, m, 1<<i, 1700000000+i*86400))
		ad, err := classad.Parse("[" + row + "]")
		if err != nil {
			t.Fatal(err)
		}
		if err := arch.Append(ad); err != nil {
			t.Fatal(err)
		}
	}
	return full, old
}

func runRows(e *Executor, q string) string {
	r, err := e.ExecString(q)
	if err != nil {
		return "ERR " + err.Error()
	}
	rows := make([]string, 0, len(r.Rows))
	for _, row := range r.Rows {
		rows = append(rows, strings.Join(row, "|"))
	}
	return strings.Join(r.Columns, ",") + " => " + strings.Join(rows, " ; ")
}

// exprFallbackQueries cover each client-side path: a computed key, a bucket over an expression,
// an expression argument under a computed key, under a plain key, and alone.
var exprFallbackQueries = []string{
	`SELECT Owner, SUM(Memory / 512) AS s FROM jobs GROUP BY Owner ORDER BY Owner`,
	`SELECT SUM(Cpus * 2) AS s, COUNT(Memory > 4096 ? 1 : undefined) AS big FROM jobs`,
	`SELECT Memory > 4096 AS big, COUNT(*) AS n FROM jobs GROUP BY big ORDER BY big`,
	`SELECT Memory > 4096 AS big, SUM(Cpus * 2) AS s FROM jobs GROUP BY big ORDER BY big`,
	`SELECT time_bucket(QDate + 0, '1d') AS d, COUNT(*) AS n FROM jobs GROUP BY d ORDER BY d`,
	`SELECT time_bucket(QDate, '1d') AS d, SUM(Cpus * 2) AS s FROM jobs GROUP BY d ORDER BY d`,
	`SELECT DISTINCT Memory > 4096 FROM jobs`,
}

// TestExprFallbackMutableAgrees: against an old server, a mutable table's expression aggregates
// are reduced here and answer exactly what the new server answers.
func TestExprFallbackMutableAgrees(t *testing.T) {
	full, old := exprPairExec(t, exprFeatureSet...)
	for _, q := range exprFallbackQueries {
		a, b := runRows(full, q), runRows(old, q)
		if strings.HasPrefix(a, "ERR") || a != b {
			t.Errorf("%s\n   new server: %s\n   old server: %s", q, a, b)
		}
	}
}

// TestExprFallbackArchiveRefuses: over an archive, the fallback would fetch every matching record,
// so it is refused with the missing feature and the table named -- never answered.
func TestExprFallbackArchiveRefuses(t *testing.T) {
	full, old := exprPairExec(t, exprFeatureSet...)
	for _, q := range exprFallbackQueries {
		q = strings.ReplaceAll(q, "FROM jobs", "FROM history")
		if a := runRows(full, q); strings.HasPrefix(a, "ERR") {
			t.Errorf("%s: the new server refused: %s", q, a)
		}
		b := runRows(old, q)
		if !strings.Contains(b, "ERR") || !strings.Contains(b, `"history"`) || !strings.Contains(b, "did not advertise") {
			t.Errorf("%s: old server answered %q, want a refusal naming the feature and the table", q, b)
		}
	}
	// A plain attribute aggregate is unaffected.
	if b := runRows(old, `SELECT Owner, SUM(Memory) FROM history GROUP BY Owner`); strings.HasPrefix(b, "ERR") {
		t.Errorf("an attribute aggregate was refused: %s", b)
	}
}

// TestExprFallbackExplain: the plan reports what will run against each server, and ANALYZE what
// did.
func TestExprFallbackExplain(t *testing.T) {
	full, old := exprPairExec(t, exprFeatureSet...)
	const q = `SELECT Memory > 4096 AS big, SUM(Cpus * 2) AS s FROM jobs GROUP BY big`
	mustContain(t, explainText(t, full, "EXPLAIN "+q), "path: server-side grouping on a computed key")
	plan := explainText(t, old, "EXPLAIN "+q)
	mustContain(t, plan, `path: client-side reduction (the server did not advertise "groupexpr"`)
	mustContain(t, plan, "attrs=[Memory, Cpus]")
	out := explainText(t, old, "EXPLAIN ANALYZE "+q)
	mustContain(t, out, `ran: client-side reduction: the server did not advertise "groupexpr"`)
	mustContain(t, out, "rows: fetched=5")
	// An expression argument alone, under a plain key.
	out = explainText(t, old, "EXPLAIN ANALYZE SELECT Owner, SUM(Cpus * 2) FROM jobs GROUP BY Owner")
	mustContain(t, out, `ran: client-side reduction: the server did not advertise "aggexpr"`)
	mustContain(t, out, "rows: fetched=5")
	// The archive is refused, and the plan says so.
	mustContain(t, explainText(t, old, "EXPLAIN SELECT Owner, SUM(Cpus * 2) FROM history GROUP BY Owner"),
		`path: refused -- the server did not advertise "aggexpr"`)
}

// TestAggArgExpressionShapes: an argument expression may start with anything an expression can;
// a second argument and a table-qualified name outside a join are refused by name.
func TestAggArgExpressionShapes(t *testing.T) {
	full, _ := exprPairExec(t)
	// Cpus 1,2,4,8,16; Memory 1024,2048,8192,16384,512.
	for q, want := range map[string]string{
		`SELECT SUM(2 * Cpus) AS s FROM jobs`:                                 "62",
		`SELECT SUM((Cpus + 1)) AS s FROM jobs`:                               "36",
		`SELECT SUM(-Cpus) AS s FROM jobs`:                                    "-31",
		`SELECT SUM(1 + CASE WHEN Cpus > 2 THEN 1 ELSE 0 END) AS s FROM jobs`: "8",
		`SELECT MAX(Memory / 1024) AS s FROM jobs`:                            "16",
		`SELECT COUNT(DISTINCT Memory > 2048) AS s FROM jobs`:                 "2",
	} {
		r, err := full.ExecString(q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		if len(r.Rows) != 1 || r.Rows[0][0] != want {
			t.Errorf("%s = %v, want %s", q, r.Rows, want)
		}
	}
	for q, msg := range map[string]string{
		`SELECT SUM(Cpus, Memory) FROM jobs`:                                    "SUM takes one argument",
		`SELECT COUNT(DISTINCT Memory, 0.5) FROM jobs`:                          "COUNT(DISTINCT ...) takes one argument",
		`SELECT SUM(h.Cpus + 1) FROM jobs`:                                      "only meaningful in a join",
		`SELECT time_bucket(h.QDate, '1d') AS d, COUNT(*) FROM jobs GROUP BY d`: "only meaningful in a join",
	} {
		if _, err := full.ExecString(q); err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: err %v, want %q", q, err, msg)
		}
	}
}

// TestArrowExpressionAggregates: Arrow typing resolves the attributes a statement names, and an
// argument expression, a HAVING over one or a bucket's GROUP BY alias is not an attribute name.
func TestArrowExpressionAggregates(t *testing.T) {
	owner := textColumn("t", "t")
	owner.Name = "Owner"
	mem := intColumn("t", "t")
	mem.Name = "Memory"
	table := []arrowtype.Decision{owner, mem}
	for q, wantErr := range map[string]bool{
		`SELECT Owner FROM jobs GROUP BY Owner HAVING SUM(Memory * 2) > 1`:              false,
		`SELECT Owner, SUM(Memory * 2) AS s FROM jobs GROUP BY Owner`:                   false,
		`SELECT time_bucket(Memory + 0, '1d') AS d, COUNT(*) AS n FROM jobs GROUP BY d`: false,
		`SELECT time_bucket(Memory, '1d') AS d, COUNT(*) AS n FROM jobs GROUP BY d`:     false,
		`SELECT time_bucket(Secret, '1d') AS d, COUNT(*) AS n FROM jobs GROUP BY d`:     true,
		`SELECT SUM(Secret) FROM jobs`:                                                  true,
		`SELECT Owner FROM jobs GROUP BY Owner HAVING SUM(Secret) > 1`:                  true,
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

// TestVectorTierLine: the vectorized tier reports its provenance and the records it read.
func TestVectorTierLine(t *testing.T) {
	line := aggregateTierLine(collections.ScanStats{Tier: collections.TierVector, ExprBlocksVector: 7,
		ExprBlocksRecord: 2, ExprRecordExceptions: 1, ExprRowRecords: 3, RecordsVisited: 40, RecordsReassembled: 5})
	for _, want := range []string{"expressions vectorized", "7 vectorized, 2 record by record", "40 record(s) examined, 5 reassembled"} {
		if !strings.Contains(line, want) {
			t.Errorf("tier line %q lacks %q", line, want)
		}
	}
}
