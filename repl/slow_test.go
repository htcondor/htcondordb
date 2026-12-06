package repl

import (
	"bytes"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// newSlowExec serves a seeded "jobs" table with query aggregation on, at the given
// authorization level, and returns a REPL executor against it.
func newSlowExec(t *testing.T, opts dbrpc.ServeOptions) (*Executor, func()) {
	t.Helper()
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := cat.CreateTable("jobs")
	if err != nil {
		t.Fatal(err)
	}
	tx := jobs.Begin()
	for i := 0; i < 20; i++ {
		ad, perr := classad.Parse(fmt.Sprintf(
			`[ ClusterId = %d; Owner = "alice"; JobStatus = %d; CompletionDate = %d ]`,
			i, i%5, 1700000000+i))
		if perr != nil {
			t.Fatal(perr)
		}
		tx.NewClassAd(fmt.Sprintf("j%d", i), ad)
	}
	if cerr := tx.Commit(); cerr != nil {
		t.Fatal(cerr)
	}

	s := dbrpc.NewServerCatalog(cat)
	s.EnableQueryStats(dbrpc.QueryStatsOptions{})
	cp, sp := net.Pipe()
	go func() { _ = s.ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp))
	e := NewExecutor(c, ExecConfig{})
	return e, func() { c.Close(); s.Close(); cat.Close() }
}

// runSlow runs `.slow <arg>` until its output contains every one of wants, then returns it.
//
// It polls on the EXPECTED TEXT rather than on a shape count: recording happens on the
// daemon after a query's last frame, so a report taken too early can hold one shape of
// the three queries that were issued. A test that waited only for "some shape" would
// then assert against a half-recorded window and fail intermittently.
func runSlow(t *testing.T, s *session, arg string, wants ...string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var buf bytes.Buffer
		if !s.runDiagMeta(&buf, ".slow", arg) {
			t.Fatal(".slow was not handled by runDiagMeta")
		}
		out := buf.String()
		missing := ""
		for _, w := range wants {
			if !strings.Contains(out, w) {
				missing = w
				break
			}
		}
		if missing == "" {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf(".slow never printed %q within 5s; last output:\n%s", missing, out)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestSlowReportsShapesAndExemplars is the end-to-end REPL view: queries that differ only
// in a time literal collapse into one line with a count, and the DAEMON-level view names
// the actual constraints that produced it.
func TestSlowReportsShapesAndExemplars(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{Privileged: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}

	for _, cutoff := range []int{1700000002, 1700000008, 1700000015} {
		if _, err := e.ExecString(fmt.Sprintf("SELECT Owner FROM jobs WHERE CompletionDate >= %d", cutoff)); err != nil {
			t.Fatal(err)
		}
	}
	out := runSlow(t, sess, "", "count 3")

	if !strings.Contains(out, "count 3") {
		t.Errorf("the three time-literal variants did not aggregate into one shape:\n%s", out)
	}
	if !strings.Contains(out, "completiondate") {
		t.Errorf("shape line missing the attribute:\n%s", out)
	}
	if strings.Contains(out, "1700000002") && !strings.Contains(out, "slowest:") {
		t.Errorf("a literal leaked into the shape line:\n%s", out)
	}
	if !strings.Contains(out, "slowest:") {
		t.Errorf("no exemplar shown to a DAEMON peer:\n%s", out)
	}
	if !strings.Contains(out, "CompletionDate >= 170000") {
		t.Errorf("the exemplar did not quote a real constraint:\n%s", out)
	}
	// The two fields that make the view diagnostic rather than descriptive.
	if !strings.Contains(out, "projection:") {
		t.Errorf("no projection accounting:\n%s", out)
	}
	if !strings.Contains(out, "segments:") {
		t.Errorf("no scan accounting:\n%s", out)
	}
	if !strings.Contains(out, "TOTAL time") {
		t.Errorf("the ordering is not explained:\n%s", out)
	}
}

// TestSlowSeparatesShapes confirms the REPL view does not merge genuinely different
// queries into the line above.
func TestSlowSeparatesShapes(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{Privileged: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}

	if _, err := e.ExecString("SELECT Owner FROM jobs WHERE CompletionDate >= 1700000002"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ExecString(`SELECT Owner FROM jobs WHERE Owner == "alice"`); err != nil {
		t.Fatal(err)
	}
	out := runSlow(t, sess, "", "(owner == ?)", "(completiondate >= ?)")
	if !strings.Contains(out, "completiondate") || !strings.Contains(out, "owner") {
		t.Errorf("expected both shapes listed separately:\n%s", out)
	}
	if strings.Contains(out, "count 2") {
		t.Errorf("two different predicates were merged into one shape:\n%s", out)
	}
}

// TestSlowHidesExemplarsFromReader covers the privacy split at the REPL: a READ-level
// session still sees which shapes cost, but not the constraints or the identities, and
// the output says so rather than looking like nothing was recorded.
func TestSlowHidesExemplarsFromReader(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{ReadOnly: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}

	if _, err := e.ExecString(`SELECT Owner FROM jobs WHERE Owner == "alice"`); err != nil {
		t.Fatal(err)
	}
	out := runSlow(t, sess, "", "(owner == ?)")
	if strings.Contains(out, "slowest:") || strings.Contains(out, `"alice"`) {
		t.Errorf("a READ session was shown exemplars:\n%s", out)
	}
	if !strings.Contains(out, "need DAEMON authorization") {
		t.Errorf("the missing exemplars are unexplained:\n%s", out)
	}
	if !strings.Contains(out, "(owner == ?)") {
		t.Errorf("a READ session should still see the shape:\n%s", out)
	}
}

// TestSlowTableFilter narrows the report to one table.
func TestSlowTableFilter(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{Privileged: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}
	if _, err := e.ExecString(`SELECT Owner FROM jobs WHERE Owner == "alice"`); err != nil {
		t.Fatal(err)
	}
	out := runSlow(t, sess, "jobs", "(owner == ?)")
	if !strings.Contains(out, "query shapes (jobs)") {
		t.Errorf("the table filter is not reflected in the header:\n%s", out)
	}
}

// TestSlowDisabled reports the off state rather than an empty success.
func TestSlowDisabled(t *testing.T) {
	var buf bytes.Buffer
	showQueryStats(&buf, &dbrpc.QueryStatsReport{}, "", slowDefaultTop)
	if !strings.Contains(buf.String(), "aggregation is off") {
		t.Errorf("a disabled daemon is not reported as such: %q", buf.String())
	}
}

// TestSlowRendersUnprunedScan covers the two accounting lines an operator reads next to
// the duration: how much of the scan was skipped, and whether the client pulled whole ads.
func TestSlowRendersUnprunedScan(t *testing.T) {
	var buf bytes.Buffer
	showQueryStats(&buf, &dbrpc.QueryStatsReport{
		Enabled: true,
		Since:   time.Now().Add(-time.Minute),
		Shapes: []dbrpc.QueryShapeStat{{
			Op: "QueryRawProjRefs", Table: "history", Shape: "(owner == ?)",
			Count: 4, Total: time.Second, Max: 400 * time.Millisecond,
			SegmentsScanned: 400, SegmentsPruned: 0, ScanSamples: 4,
			Unprojected: 4,
		}},
	}, "", slowDefaultTop)
	out := buf.String()
	if !strings.Contains(out, "400 scanned, 0 pruned (0% pruned)") {
		t.Errorf("the scan ratio is not reported:\n%s", out)
	}
	if !strings.Contains(out, "every attribute of every matched ad") {
		t.Errorf("an unprojected read is not called out:\n%s", out)
	}
}

// TestSlowRejectsUnknownArgument names what was wrong rather than printing a bare usage
// line: an argument that is neither a table nor a count is most often a table that does
// not exist, which reads as a syntax mistake otherwise.
func TestSlowRejectsUnknownArgument(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{Privileged: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}
	var buf bytes.Buffer
	sess.runDiagMeta(&buf, ".slow", "nosuchtable")
	out := buf.String()
	if !strings.Contains(out, `"nosuchtable" is not a known table`) {
		t.Errorf("the bad argument is not named:\n%s", out)
	}
}

// TestSlowReportsGrouping is the end-to-end view of an aggregate: the daemon records a
// GROUP BY, and the report names the grouping. Before this, aggregates reached neither.
func TestSlowReportsGrouping(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{Privileged: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}

	if _, err := e.ExecString("SELECT JobStatus, COUNT(*) FROM jobs GROUP BY JobStatus"); err != nil {
		t.Fatal(err)
	}
	out := runSlow(t, sess, "", "group by:")

	if !strings.Contains(out, "group by: jobstatus") {
		t.Errorf("the grouping is not reported:\n%s", out)
	}
	if !strings.Contains(out, "aggregates: count(*)") {
		t.Errorf("the aggregate functions are not reported:\n%s", out)
	}
	// Five JobStatus values over twenty ads: the count beside the duration is groups, and
	// labelling it "rows" would read as a query that returned five of twenty ads cheaply.
	if !strings.Contains(out, "groups 5") {
		t.Errorf("the row count is not labelled as groups:\n%s", out)
	}
	// An aggregate streams no ads, so the projection accounting -- "every attribute of
	// every matched ad crossed the wire" -- would be false of every aggregate shape.
	if strings.Contains(out, "projection:") {
		t.Errorf("an aggregate shape carries projection accounting:\n%s", out)
	}
}

// TestSlowSeparatesGroupingsInReport is the REPL half of the shape-key change: two
// aggregates over the same WHERE, grouped differently, are two lines.
func TestSlowSeparatesGroupingsInReport(t *testing.T) {
	e, cleanup := newSlowExec(t, dbrpc.ServeOptions{Privileged: true})
	defer cleanup()
	sess := &session{exec: e, table: "jobs"}

	if _, err := e.ExecString("SELECT JobStatus, COUNT(*) FROM jobs GROUP BY JobStatus"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.ExecString("SELECT Owner, COUNT(*) FROM jobs GROUP BY Owner"); err != nil {
		t.Fatal(err)
	}
	out := runSlow(t, sess, "", "group by: jobstatus", "group by: owner")
	if strings.Contains(out, "count 2") {
		t.Errorf("two groupings over one constraint were merged:\n%s", out)
	}
}

// TestSlowRendersAggregateShape fixes the rendering off a synthetic report, including the
// two cases the live fixtures above do not produce: an aggregate with no GROUP BY, and an
// exemplar whose scan reported which tier answered.
func TestSlowRendersAggregateShape(t *testing.T) {
	var buf bytes.Buffer
	showQueryStats(&buf, &dbrpc.QueryStatsReport{
		Enabled:   true,
		Since:     time.Now().Add(-time.Minute),
		Exemplars: true,
		Shapes: []dbrpc.QueryShapeStat{{
			Op: "ArchiveAggregate", Table: "history", Shape: "(enteredhistorytime >= ?)",
			GroupBy: "owner, enteredhistorytime/3600", Aggregates: "count(*), sum(remotewallclocktime)",
			Count: 12, Total: 4 * time.Second, Max: time.Second, Rows: 480,
			SegmentsScanned: 800, SegmentsPruned: 0, ScanSamples: 12,
			Exemplars: []dbrpc.QueryExemplar{{
				Constraint: "EnteredHistoryTime >= 1700000000",
				Duration:   time.Second, Rows: 40,
				Scan: collections.ScanStats{SegmentsTotal: 800, SegmentsScanned: 800, Tier: collections.TierScan},
			}},
		}, {
			Op: "Aggregate", Table: "jobs", Shape: "*",
			Aggregates: "count(*)", Count: 3, Total: time.Millisecond, Rows: 3,
		}},
	}, "", slowDefaultTop)
	out := buf.String()

	if !strings.Contains(out, "group by: owner, enteredhistorytime/3600") {
		t.Errorf("the bucketed grouping is not rendered:\n%s", out)
	}
	if !strings.Contains(out, "aggregates: count(*), sum(remotewallclocktime)") {
		t.Errorf("the aggregate functions are not rendered:\n%s", out)
	}
	if !strings.Contains(out, "groups 480") {
		t.Errorf("the group count is not labelled:\n%s", out)
	}
	// The tier is the one column that separates an aggregate answered from metadata from
	// the same aggregate rebuilding every matched record.
	if !strings.Contains(out, "tier scan") {
		t.Errorf("the exemplar does not report which tier answered:\n%s", out)
	}
	// The exemplar counts what the shape line counts, or the two lines disagree about
	// what the same number means.
	if !strings.Contains(out, "slowest: 1s  groups 40") {
		t.Errorf("the exemplar's count is not labelled as groups:\n%s", out)
	}
	// An aggregate over the whole match says so rather than leaving the field blank.
	if !strings.Contains(out, "(none -- one row over the whole match)") {
		t.Errorf("an ungrouped aggregate is not described:\n%s", out)
	}
}

// TestSlowPlainReadKeepsProjectionLine guards the other side of the aggregate branch: a
// read of ads must keep the accounting the aggregate shapes drop, and must not grow a
// grouping line or be relabelled.
func TestSlowPlainReadKeepsProjectionLine(t *testing.T) {
	var buf bytes.Buffer
	showQueryStats(&buf, &dbrpc.QueryStatsReport{
		Enabled: true,
		Since:   time.Now().Add(-time.Minute),
		Shapes: []dbrpc.QueryShapeStat{{
			Op: "QueryRawProj", Table: "jobs", Shape: "(owner == ?)",
			Count: 2, Total: time.Second, Rows: 40, Unprojected: 2,
		}},
	}, "", slowDefaultTop)
	out := buf.String()
	if !strings.Contains(out, "projection:") {
		t.Errorf("a plain read lost its projection accounting:\n%s", out)
	}
	if strings.Contains(out, "group by:") {
		t.Errorf("a plain read grew a grouping line:\n%s", out)
	}
	if !strings.Contains(out, "rows 40") {
		t.Errorf("a plain read's rows were relabelled:\n%s", out)
	}
	if strings.Contains(out, "tier ") {
		t.Errorf("an unreported tier was printed:\n%s", out)
	}
}

// TestSlowExemplarNamesOrderSkipped: an exemplar's segment total includes the segments an ordered
// top-K walk never reached, so the line names them beside the scanned count.
func TestSlowExemplarNamesOrderSkipped(t *testing.T) {
	var ex dbrpc.QueryExemplar
	ex.Scan.SegmentsTotal, ex.Scan.SegmentsScanned, ex.Scan.SegmentsOrderSkipped = 67, 3, 64
	if got, want := exemplarScan(ex), "  segments 3/67 scanned, 64 skipped by order"; !strings.HasPrefix(got, want) {
		t.Errorf("exemplarScan = %q, want prefix %q", got, want)
	}
	ex.Scan.SegmentsOrderSkipped = 0
	if got := exemplarScan(ex); strings.Contains(got, "skipped by order") {
		t.Errorf("exemplarScan names order-skipped segments when there are none: %q", got)
	}
}
