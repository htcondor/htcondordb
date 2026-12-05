package repl

import (
	"strings"
	"testing"
)

func TestParseCreateSchedule(t *testing.T) {
	src := `CREATE SCHEDULE daily_owner EVERY '1d' AS
		INSERT INTO daily SELECT time_bucket(EnteredHistoryTime, '1d') AS Day, Owner,
		       COUNT(*) AS Jobs, SUM(RemoteWallClockTime) AS WallSec
		FROM history WHERE EnteredHistoryTime >= time() - 2*86400 GROUP BY Day, Owner;`
	st, err := Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	sp := st.Schedule
	if st.Kind != StmtCreateSchedule || sp == nil || sp.Name != "daily_owner" || sp.Every != 86400 || sp.EveryText != "1d" {
		t.Fatalf("parsed %+v / %+v", st, sp)
	}
	// The body is kept verbatim (the daemon parses it again for every run), without the
	// terminator.
	if !strings.HasPrefix(sp.Body, "INSERT INTO daily SELECT time_bucket(EnteredHistoryTime, '1d')") ||
		!strings.HasSuffix(sp.Body, "GROUP BY Day, Owner") {
		t.Fatalf("body = %q", sp.Body)
	}
	if sp.Inner == nil || sp.Inner.Table != "daily" || sp.Inner.Source.Table != "history" {
		t.Fatalf("inner statement = %+v", sp.Inner)
	}

	st, err = Parse("drop schedule daily_owner")
	if err != nil || st.Kind != StmtDropSchedule || st.Schedule.Name != "daily_owner" {
		t.Fatalf("DROP SCHEDULE: %+v %v", st, err)
	}
}

func TestParseCreateScheduleRefusals(t *testing.T) {
	cases := []struct{ src, want string }{
		{`CREATE SCHEDULE s EVERY '1h' AS UPDATE t SET a = 1`, "only INSERT ... SELECT can be scheduled; the statement given is an UPDATE"},
		{`CREATE SCHEDULE s EVERY '1h' AS SELECT Owner, COUNT(*) FROM t GROUP BY Owner`, "the statement given is a SELECT"},
		{`CREATE SCHEDULE s EVERY '1h' AS DELETE FROM t`, "the statement given is a DELETE"},
		{`CREATE SCHEDULE s EVERY '1h' AS INSERT INTO t (a) VALUES (1)`, "the statement given is INSERT ... VALUES"},
		{`CREATE SCHEDULE s EVERY '1h' AS CREATE TABLE x`, "the statement given is CREATE TABLE"},
		{`CREATE SCHEDULE s EVERY '1h' AS INSERT INTO t SELECT a, b FROM u`, "needs GROUP BY or an aggregate"},
		{`CREATE SCHEDULE s EVERY '1h' AS INSERT INTO t SELECT a, COUNT(*) FROM u GROUP BY a`, "not a usable attribute name"},
		{`CREATE SCHEDULE s EVERY '1h' AS INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a ORDER BY a`, "ORDER BY"},
		{`CREATE SCHEDULE s EVERY '30s' AS INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a`, "shorter than the minimum"},
		{`CREATE SCHEDULE s EVERY 'often' AS INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a`, "invalid interval"},
		{`CREATE SCHEDULE s EVERY 3600 AS INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a`, "quoted interval"},
		{`CREATE SCHEDULE s AS INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a`, "expected EVERY"},
		{`CREATE SCHEDULE s EVERY '1h'`, "expected AS"},
		{`CREATE SCHEDULE s EVERY '1h' AS`, "AS needs a statement"},
	}
	for _, c := range cases {
		_, err := Parse(c.src)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Parse(%q) = %v, want an error saying %q", c.src, err, c.want)
		}
	}
}

// The executor hands the statement to the daemon, verbatim and with the session's dialect, and
// says so when there is no daemon to hand it to.
func TestExecScheduleUsesTheControlHook(t *testing.T) {
	var got []ScheduleRequest
	e := NewExecutor(nil, ExecConfig{ScheduleControl: func(r ScheduleRequest) (string, error) {
		got = append(got, r)
		return "ok from daemon", nil
	}})
	e.SetDialect(DialectANSI)
	res, err := e.ExecString(`CREATE SCHEDULE s EVERY '2h' AS INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a`)
	if err != nil || res.Note != "ok from daemon" {
		t.Fatalf("create: %v %+v", err, res)
	}
	if _, err := e.ExecString(`DROP SCHEDULE s`); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("%d requests sent, want 2", len(got))
	}
	c := got[0]
	if c.Action != "create" || c.Name != "s" || c.EveryText != "2h" || c.Every != 7200 || c.Dialect != "ansi" ||
		c.Statement != "INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a" {
		t.Errorf("create request = %+v", c)
	}
	if got[1].Action != "drop" || got[1].Name != "s" {
		t.Errorf("drop request = %+v", got[1])
	}

	bare := NewExecutor(nil, ExecConfig{})
	if _, err := bare.ExecString(`DROP SCHEDULE s`); err == nil || !strings.Contains(err.Error(), "not available") {
		t.Errorf("without a control hook: %v", err)
	}
}
