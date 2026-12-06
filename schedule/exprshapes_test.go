package schedule

import (
	"fmt"
	"testing"
	"time"
)

// exprShapeStatements are roll-ups whose keys and arguments the server evaluates: an expression
// key, an expression argument, a time_bucket over an expression.
var exprShapeStatements = []string{
	`INSERT INTO daily SELECT Day + 0 AS Day, Owner ?: "UNKNOWN" AS Owner, COUNT(*) AS Jobs, SUM(RemoteWallClockTime * 2) AS WallSec FROM jobs GROUP BY Day, Owner`,
	`INSERT INTO daily SELECT time_bucket(Day * 86400 + 0, '1d') AS Day, Owner, COUNT(*) AS Jobs FROM jobs GROUP BY Day, Owner`,
}

// TestScheduleExpressionShapes: a schedule over the expression shapes is created, runs, and writes
// its rows.
func TestScheduleExpressionShapes(t *testing.T) {
	runScheduleShapes(t, exprShapeStatements)
}

func runScheduleShapes(t *testing.T, stmts []string) {
	f := newFixture(t)
	for i, stmt := range stmts {
		name := fmt.Sprintf("s%d", i)
		f.mustCreate(name, "1h", stmt)
		f.tick(time.Duration(i+1) * 2 * time.Hour)
		s := f.snap(name)
		if s.Runs == 0 || s.LastError != "" || s.LastRows == 0 {
			t.Errorf("%s: runs=%d rows=%d err=%q", stmt, s.Runs, s.LastRows, s.LastError)
		}
		if _, err := f.sched.Drop(name); err != nil {
			t.Fatal(err)
		}
	}
}

// TestScheduleDistributionShapes: a schedule over MEDIAN and PERCENTILE, alone and over an
// expression argument, runs and writes its rows.
func TestScheduleDistributionShapes(t *testing.T) {
	runScheduleShapes(t, []string{
		`INSERT INTO daily SELECT time_bucket(Day * 86400 + 0, '1d') AS Day, Owner, COUNT(*) AS Jobs, MEDIAN(RemoteWallClockTime) AS WallSec FROM jobs GROUP BY Day, Owner`,
		`INSERT INTO daily SELECT Day, Owner, PERCENTILE(RemoteWallClockTime / 1, 0.5) AS Jobs, STDDEV(RemoteWallClockTime * 1.0) AS Sd FROM jobs GROUP BY Day, Owner`,
	})
}
