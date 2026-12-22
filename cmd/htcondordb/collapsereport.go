package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/golang-htcondor/logging"
)

// Timing of the parked-collapse report. The first check runs a minute after start, once the
// collapse passes that run at open have parked what they could not finish; later checks report a
// table whose count has changed, at most once per collapseReportMinGap.
var (
	collapseReportFirst  = time.Minute
	collapseReportEvery  = time.Minute
	collapseReportMinGap = 5 * time.Minute
)

// collapseReportSample is how many parked keys a report names.
const collapseReportSample = 10

// parkedSource is the part of a table the report reads.
type parkedSource interface {
	UnresolvedCollapses() int
	ParkedCollapseSample(n int) []db.ParkedCollapse
}

type collapseTable struct {
	name string
	t    parkedSource
}

// collapseReporter logs, per table, the keys the store's delta-chain collapse has parked: how many,
// and a sample naming each key's reason, when it was first parked, and what a point read of it
// finds.
type collapseReporter struct {
	log    *logging.Logger
	tables func() []collapseTable
	logged map[string]int // count last reported, per table
	at     map[string]time.Time
}

func newCollapseReporter(log *logging.Logger, tables func() []collapseTable) *collapseReporter {
	return &collapseReporter{log: log, tables: tables, logged: map[string]int{}, at: map[string]time.Time{}}
}

// catalogCollapseTables lists the catalog's mutable tables for the report.
func catalogCollapseTables(cat *db.Catalog) func() []collapseTable {
	return func() []collapseTable {
		var out []collapseTable
		for _, name := range cat.Tables() {
			if t, ok := cat.Table(name); ok {
				out = append(out, collapseTable{name: name, t: t})
			}
		}
		return out
	}
}

// run checks once after collapseReportFirst, then every collapseReportEvery, until ctx ends.
func (r *collapseReporter) run(ctx context.Context) {
	first := time.NewTimer(collapseReportFirst)
	defer first.Stop()
	select {
	case <-ctx.Done():
		return
	case now := <-first.C:
		r.check(now)
	}
	t := time.NewTicker(collapseReportEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			r.check(now)
		}
	}
}

// check reports each table whose unresolved count differs from the one last reported. A table not
// yet reported is reported if its count is nonzero; a reported table is reported again no sooner
// than collapseReportMinGap after the last report.
func (r *collapseReporter) check(now time.Time) {
	for _, tb := range r.tables() {
		n := tb.t.UnresolvedCollapses()
		prev, seen := r.logged[tb.name]
		if seen && n == prev {
			continue
		}
		if !seen && n == 0 {
			r.logged[tb.name] = 0
			continue
		}
		if seen && now.Sub(r.at[tb.name]) < collapseReportMinGap {
			continue
		}
		r.logged[tb.name], r.at[tb.name] = n, now
		if n == 0 {
			r.log.Info(logging.DestinationGeneral, "delta-chain collapse: no keys left parked as unresolved",
				"table", tb.name, "was", prev)
			continue
		}
		r.log.Warn(logging.DestinationGeneral, "delta-chain collapse could not finish keys",
			"table", tb.name, "unresolved", n,
			"sample", formatParkedSample(tb.t.ParkedCollapseSample(collapseReportSample)),
			"collapse_failures", formatCollapseFailures(db.CollapseFailureCounts()),
			"corrupt_chain_links", formatCorruptLinks(db.CorruptChainLinkCounts()))
	}
}

// formatParkedSample renders a sample as one entry per key, separated by "; ":
//
//	<key> unresolved reason=<reason> parked=<RFC 3339> read=<ok|reason> via=<chain|sealed-index|-> delta=<bool>
func formatParkedSample(sample []db.ParkedCollapse) string {
	parts := make([]string, 0, len(sample))
	for _, p := range sample {
		set := "retry"
		if p.Unresolved {
			set = "unresolved"
		}
		read := "ok"
		if !p.Read.OK {
			read = p.Read.Reason
		}
		via := p.Read.Via
		if via == "" {
			via = "-"
		}
		parked := "-"
		if !p.Since.IsZero() {
			parked = p.Since.UTC().Format(time.RFC3339)
		}
		parts = append(parts, fmt.Sprintf("%s %s reason=%s parked=%s read=%s via=%s delta=%t",
			p.Key, set, p.Reason, parked, read, via, p.Read.Delta))
	}
	return strings.Join(parts, "; ")
}

// formatCollapseFailures renders the nonzero collapse failure counts as reason/outcome=count.
func formatCollapseFailures(counts []db.CollapseFailureCount) string {
	var parts []string
	for _, f := range counts {
		if f.Count != 0 {
			parts = append(parts, fmt.Sprintf("%s/%s=%d", f.Reason, f.Outcome, f.Count))
		}
	}
	return strings.Join(parts, " ")
}

// formatCorruptLinks renders the nonzero corrupt chain link counts as kind@site=count.
func formatCorruptLinks(counts []db.CorruptChainLinkCount) string {
	var parts []string
	for _, l := range counts {
		if l.Count != 0 {
			parts = append(parts, fmt.Sprintf("%s@%s=%d", l.Kind, l.Site, l.Count))
		}
	}
	return strings.Join(parts, " ")
}
