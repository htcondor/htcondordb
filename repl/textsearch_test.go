package repl

import (
	"net"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

func TestParseTextIndexDDL(t *testing.T) {
	cases := []struct {
		sql  string
		kind StmtKind
		cols []string
	}{
		{"CREATE TEXT INDEX ON history (HoldReason)", StmtCreateIndex, []string{"HoldReason"}},
		{"CREATE FULLTEXT INDEX ON history (Cmd, Args)", StmtCreateIndex, []string{"Cmd", "Args"}},
		{"CREATE TEXT INDEX ON history (*)", StmtCreateIndex, []string{"*"}},
		{"DROP TEXT INDEX ON history (Cmd, Args)", StmtDropIndex, []string{"Cmd", "Args"}},
		{"DROP FULLTEXT INDEX ON history (*)", StmtDropIndex, []string{"*"}},
	}
	for _, c := range cases {
		st, err := Parse(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if st.Kind != c.kind || st.IndexKind != "text" || st.Table != "history" || strings.Join(st.Columns, ",") != strings.Join(c.cols, ",") {
			t.Errorf("%s: parsed %+v", c.sql, st)
		}
	}
	// The other kinds are untouched.
	st, err := Parse("DROP INDEX ON history (Owner)")
	if err != nil || st.IndexKind == "text" {
		t.Errorf("DROP INDEX parsed as %+v, %v", st, err)
	}
	if _, err := Parse("CREATE VALUE INDEX ON history (*)"); err == nil {
		t.Error("a value index on * was accepted")
	}
}

func TestParseMatchAgainst(t *testing.T) {
	cases := []struct {
		sql   string
		where string
	}{
		{"SELECT * FROM history WHERE MATCH(HoldReason) AGAINST ('memory limit')",
			`textMatch(HoldReason, "memory limit")`},
		{"SELECT * FROM history WHERE MATCH(Cmd, Args) AGAINST ('alice \"run 42\"') AND ClusterId > 5",
			`textMatch({Cmd, Args}, "alice \"run 42\"") && ClusterId > 5`},
		{"SELECT * FROM history WHERE MATCH(*) AGAINST ('quota' IN BOOLEAN MODE)",
			`textMatchAll("quota")`},
		{"SELECT * FROM history WHERE NOT MATCH(*) AGAINST ('quota')",
			`! textMatchAll("quota")`},
		{"SELECT * FROM history WHERE textMatch(HoldReason, 'disk')",
			`textMatch(HoldReason, "disk")`},
	}
	for _, c := range cases {
		st, err := Parse(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if st.Where != c.where {
			t.Errorf("%s:\n  where %q\n  want  %q", c.sql, st.Where, c.where)
		}
	}
	for _, bad := range []string{
		"SELECT * FROM history WHERE MATCH(HoldReason) 'x'",
		"SELECT * FROM history WHERE MATCH(HoldReason) AGAINST (HoldReason)",
		"SELECT * FROM history WHERE MATCH(HoldReason) AGAINST ('x' IN NATURAL LANGUAGE MODE)",
	} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
}

// TestTextSearchEndToEnd runs the SQL surface against an in-process server: text indexes created
// with DDL on a mutable table and an archive, searched with MATCH ... AGAINST and the ClassAd
// functions, and explained as an indexed read.
func TestTextSearchEndToEnd(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := dbrpc.NewServerCatalog(cat)
	cp, sp := net.Pipe()
	go func() { _ = s.ServeConnOpts(dbrpc.NewStreamConn(sp), dbrpc.ServeOptions{Privileged: true}) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp))
	e := NewExecutor(c, ExecConfig{})
	defer func() { c.Close(); s.Close(); cat.Close() }()

	run := func(sql string) *Result {
		t.Helper()
		res, err := e.ExecString(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return res
	}
	run("CREATE TABLE jobs")
	reasons := []string{"Job has gone over memory limit", "disk quota exceeded", "connection refused"}
	for i := 0; i < 30; i++ {
		run("INSERT INTO jobs (Key, ClusterId, HoldReason, Cmd, Args) VALUES ('" + itoa(i) + "', " + itoa(i) + ", '" +
			reasons[i%3] + "', '/home/" + []string{"alice", "bob"}[i%2] + "/run.sh', '--input data_" + itoa(i%5) + ".csv')")
	}
	res, err := e.ExecString("CREATE TEXT INDEX ON jobs (HoldReason)")
	if err != nil {
		t.Fatalf("CREATE TEXT INDEX: %v", err)
	}
	if !strings.Contains(res.Note, "text index") {
		t.Errorf("CREATE TEXT INDEX note = %q", res.Note)
	}
	run("CREATE TEXT INDEX ON jobs (Cmd, Args)")
	run("CREATE TEXT INDEX ON jobs (*)")
	count := func(sql string) int {
		t.Helper()
		return len(run(sql).Rows)
	}
	for _, q := range []struct {
		sql  string
		want int
	}{
		{"SELECT ClusterId FROM jobs WHERE MATCH(HoldReason) AGAINST ('memory')", 10},
		{"SELECT ClusterId FROM jobs WHERE MATCH(HoldReason) AGAINST ('mem* -disk')", 10},
		{"SELECT ClusterId FROM jobs WHERE MATCH(Cmd, Args) AGAINST ('alice data_0')", 3},
		{"SELECT ClusterId FROM jobs WHERE MATCH(*) AGAINST ('refused bob')", 5},
		{"SELECT ClusterId FROM jobs WHERE textMatch(HoldReason, 'quota') AND ClusterId < 15", 5},
	} {
		if got := count(q.sql); got != q.want {
			t.Errorf("%s = %d rows, want %d", q.sql, got, q.want)
		}
	}
	// The server's plan, not the row count, is what shows the index answered.
	st, err := Parse("SELECT ClusterId FROM jobs WHERE MATCH(Cmd, Args) AGAINST ('alice data_0')")
	if err != nil {
		t.Fatal(err)
	}
	ex, err := e.Explain("jobs", st.Where)
	if err != nil {
		t.Fatal(err)
	}
	if ex.Plan != "indexed" || !strings.Contains(ex.Reason, "textMatch(Cmd+Args)") {
		t.Errorf("server plan %q: %s", ex.Plan, ex.Reason)
	}
	d, err := e.Diagnostics("jobs")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(textIndexLabels(d.TextIndexes), " "); got != "* Args+Cmd HoldReason" {
		t.Errorf("text indexes = %q", got)
	}
	run("DROP TEXT INDEX ON jobs (Cmd, Args)")
	if got := count("SELECT ClusterId FROM jobs WHERE MATCH(Cmd, Args) AGAINST ('alice data_0')"); got != 3 {
		t.Errorf("after DROP TEXT INDEX: %d rows, want 3 (scanned)", got)
	}
}
