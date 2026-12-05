package repl

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// humanSince formats a non-negative number of seconds as a short duration string (e.g. "112h10m35s").
func humanSince(secs int64) string {
	if secs < 0 {
		secs = 0
	}
	return (time.Duration(secs) * time.Second).String()
}

// The `.schema` command: see the derived schema, judge whether it still fits, rebuild it.
//
// The columnar accelerator's schema is recovered by SAMPLING, once, and then held stable -- every
// segment's block is built against a particular schema. So it can be enabled over a shape nobody
// expected, and it can drift as the workload changes, and neither shows up in the coverage counts
// `.stats` prints. These three views are how an operator sees that and acts on it.

// schemaCmd dispatches `.schema`, `.schema fit`, `.schema groups`, and `.schema rebuild`.
//
//	.schema [table]                     the derived schema, field by field
//	.schema fit [table] [sampleMax]     per-field escape rates against a fresh sample
//	.schema groups [table] [sampleMax]  candidate secondary schemas (co-occurring attributes)
//	.schema rebuild [table] [max topN]  re-derive the schema and rebuild every columnar block
//	.schema require [table]             attributes required in the schema regardless of presence
//	.schema require add|drop <attr>...  change that set, on the CURRENT table
func (s *session) schemaCmd(console io.Writer, arg string) {
	fields := strings.Fields(arg)
	switch {
	case len(fields) > 0 && strings.EqualFold(fields[0], "require"):
		s.schemaRequire(console, fields[1:])
	case len(fields) > 0 && strings.EqualFold(fields[0], "fit"):
		s.schemaFit(console, fields[1:])
	case len(fields) > 0 && strings.EqualFold(fields[0], "groups"):
		s.schemaGroups(console, fields[1:])
	case len(fields) > 0 && strings.EqualFold(fields[0], "rebuild"):
		s.schemaRebuild(console, fields[1:])
	default:
		s.withBasicDiag(console, s.tableArg(arg), s.showSchema)
	}
}

// schemaGroups reports the secondary (group) schemas. By default it shows the COMMITTED groups and
// their churn history at READ level, read from diagnostics with no recompute: which attribute
// clusters the accelerator actually committed to, how much the committed set has changed (with each
// change's diff and reason), and the last per-segment agreement. `.schema groups sample [max]` runs
// the candidate derivation from a fresh sample instead (the old default).
func (s *session) schemaGroups(console io.Writer, args []string) {
	if len(args) > 0 && strings.EqualFold(args[0], "sample") {
		s.schemaGroupsSample(console, args[1:])
		return
	}
	table, _ := s.tableAndArgs(args)
	s.withBasicDiag(console, table, s.showGroups)
}

// schemaGroupsSample runs the operator-gated candidate-group derivation from a fresh sample. The admin
// action returns a preformatted report (or a plain message when the accelerator is off), so print
// it as-is.
func (s *session) schemaGroupsSample(console io.Writer, args []string) {
	table, rest := s.tableAndArgs(args)
	msg, err := s.exec.Admin(table, "schema.groups", rest...)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		if h := HintFor(err); h != "" {
			fmt.Fprintf(console, "  hint: %s\n", h)
		}
		return
	}
	fmt.Fprintln(console, msg)
}

// showGroups renders the committed group schemas and their churn from READ-level diagnostics.
func (s *session) showGroups(w io.Writer, d *dbrpc.Diagnostics) {
	ss := d.SchemaScan
	if !ss.Enabled {
		fmt.Fprintln(w, "columnar accelerator: off — no group schemas")
		return
	}
	if len(ss.Groups) == 0 {
		fmt.Fprintln(w, "no committed secondary schemas yet")
		fmt.Fprintln(w, "  (a group is committed only after its members keep co-occurring across several")
		fmt.Fprintln(w, "   derivations; `.schema groups sample` shows the current candidates — needs ADMINISTRATOR or DAEMON)")
	} else {
		fmt.Fprintf(w, "committed secondary schemas: %d (%d field(s) total)\n", ss.GroupSchemas, ss.GroupSchemaFields)
		for i, g := range ss.Groups {
			attrs := make([]string, len(g.Fields))
			for j, f := range g.Fields {
				attrs[j] = f.Name
			}
			fmt.Fprintf(w, "  group %d: %s\n", i+1, strings.Join(attrs, ", "))
		}
	}

	// Churn: the count that matters (committed changes) vs the sampler's snapshot count.
	dr := d.GroupDrift
	if dr.Derivations > 0 {
		span := ""
		if dr.FirstUnix > 0 && dr.LastUnix > dr.FirstUnix {
			span = " over " + humanSince(dr.LastUnix-dr.FirstUnix)
		}
		fmt.Fprintf(w, "churn: %d committed change(s); %d derivation snapshot(s)%s\n",
			dr.CommittedChanges, dr.Derivations, span)
		if dr.OfFirst > 0 {
			fmt.Fprintf(w, "  %d of the earliest snapshot's %d group(s) still present; worst partial %.2f%%\n",
				dr.Retained, dr.OfFirst, dr.MaxPartialFrac*100)
		}
	}

	// Recent committed changes, newest first: the diff (magnitude) and the reason.
	if n := len(d.GroupChanges); n > 0 {
		fmt.Fprintln(w, "recent committed changes (newest first):")
		show := n
		if show > 5 {
			show = 5
		}
		for k := 0; k < show; k++ {
			ch := d.GroupChanges[n-1-k]
			when := "?"
			if ch.Unix > 0 {
				when = humanSince(time.Now().Unix()-ch.Unix) + " ago"
			}
			fmt.Fprintf(w, "  %s: %s\n", when, ch.Reason)
			for _, g := range ch.Added {
				fmt.Fprintf(w, "      + {%s}\n", strings.Join(g, ","))
			}
			for _, dl := range ch.Changed {
				line := "      ~ {" + strings.Join(dl.After, ",") + "}"
				if len(dl.Added) > 0 {
					line += " +" + strings.Join(dl.Added, ",")
				}
				if len(dl.Removed) > 0 {
					line += " -" + strings.Join(dl.Removed, ",")
				}
				fmt.Fprintln(w, line)
			}
			for _, g := range ch.Removed {
				fmt.Fprintf(w, "      - {%s}\n", strings.Join(g, ","))
			}
		}
		if n > show {
			fmt.Fprintf(w, "  … %d older change(s) not shown\n", n-show)
		}
	}

	// Last per-segment agreement (persisted; read-only here).
	if ag := d.GroupAgreement; ag != nil && len(ag.Groups) > 0 {
		when := ""
		if ag.Unix > 0 {
			when = " (as of " + humanSince(time.Now().Unix()-ag.Unix) + " ago)"
		}
		fmt.Fprintf(w, "per-segment agreement%s, %d segment(s):\n", when, ag.Segments)
		for _, g := range ag.Groups {
			fmt.Fprintf(w, "  {%s}: %.0f%% of segments re-derived it\n", strings.Join(g.Attrs, ","), g.Frac*100)
		}
	}

	fmt.Fprintln(w, "run `.schema groups sample` for a fresh candidate derivation from the current data (needs ADMINISTRATOR or DAEMON)")
}

// showSchema renders the derived schema: what the sampler decided the ads look like.
func (s *session) showSchema(w io.Writer, d *dbrpc.Diagnostics) {
	ss := d.SchemaScan
	if !ss.Enabled {
		fmt.Fprintln(w, "columnar accelerator: off — no derived schema")
		fmt.Fprintln(w, "  a mutable table builds one during maintenance (or .analyze); an archive")
		fmt.Fprintln(w, "  only when the server is configured to (ArchiveSchemaScanHotTopN)")
		return
	}
	fmt.Fprintf(w, "columnar accelerator: on — %d/%d sealed segments covered, %d schema field(s)\n",
		ss.CoveredSegments, ss.SealedSegments, ss.SchemaFields)
	// See the note in diag.go: covered is not converted, and only a converted segment serves an
	// expression-valued attribute from its columns rather than from each record.
	switch back := ss.SealedSegments - ss.ColumnarSegments; {
	case ss.ColumnarSegments == 0 && ss.SealedSegments > 0:
		fmt.Fprintf(w, "  none of %d sealed segments are converted, or this server does not\n",
			ss.SealedSegments)
		fmt.Fprintln(w, "  report the count; an expression-valued attribute is read from each record")
	case back > 0:
		fmt.Fprintf(w, "  %d of %d sealed segments are still row-native; an expression-valued\n",
			back, ss.SealedSegments)
		fmt.Fprintln(w, "  attribute is read from the records in those until maintenance converts them")
	}
	if len(ss.Schema) == 0 {
		// An older server reports the counts but not the schema itself.
		fmt.Fprintln(w, "  (this server does not report the schema's fields; hot columns: "+
			orNone(ss.HotFields)+")")
		return
	}
	fmt.Fprintln(w, "  attribute                 kind     width  tier  why")
	required := 0
	for _, f := range ss.Schema {
		width := "-"
		if f.Width > 0 {
			width = fmt.Sprintf("%d", f.Width)
		}
		kind := f.Kind
		if f.Unsigned {
			kind += " (u)"
		}
		tier := "cold"
		if f.Hot {
			tier = "HOT"
		}
		// Why the field is here at all. Most cleared the presence floor; a REQUIRED one did not
		// and is a slot someone asked for, which is what you need to know before judging its
		// escape rate in `.schema fit` -- a high one there is the price of the request, not drift.
		why := "presence"
		if f.Required {
			why = "REQUIRED"
			required++
		}
		fmt.Fprintf(w, "  %-25s %-8s %5s  %-4s  %s\n", f.Name, kind, width, tier, why)
	}
	if required > 0 || len(ss.Require) > 0 {
		fmt.Fprintf(w, "  %d field(s) required regardless of presence — see `.schema require`\n", required)
	}
	// Secondary (group) schemas capture clusters of co-occurring attributes that fall outside the
	// base schema. They are committed only after the same cluster recurs across several maintenance
	// derivations, so a table can be freshly accelerated and still have none; `.schema groups` shows
	// the candidates from a fresh sample even before any is committed.
	if ss.GroupSchemas > 0 {
		fmt.Fprintf(w, "  %d secondary schema(s), %d field(s) total — see `.schema groups`\n",
			ss.GroupSchemas, ss.GroupSchemaFields)
	} else {
		fmt.Fprintln(w, "  no secondary schemas yet; `.schema groups` shows co-occurring-attribute candidates")
	}
	fmt.Fprintln(w, "  run `.schema fit` to see whether the schema still matches the data")
}

// schemaFit reports how well the schema still fits, from the server's fresh sample.
func (s *session) schemaFit(console io.Writer, args []string) {
	table, rest := s.tableAndArgs(args)
	msg, err := s.exec.Admin(table, "schema.fit", rest...)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		if h := HintFor(err); h != "" {
			fmt.Fprintf(console, "  hint: %s\n", h)
		}
		return
	}
	// The action returns either a plain message (accelerator off) or the JSON report.
	var rep struct {
		Sampled int                 `json:"sampled"`
		Fields  []db.SchemaFieldFit `json:"fields"`
	}
	if err := json.Unmarshal([]byte(msg), &rep); err != nil || len(rep.Fields) == 0 {
		fmt.Fprintln(console, msg)
		return
	}
	fmt.Fprintf(console, "schema fit over %d sampled record(s)\n", rep.Sampled)
	fmt.Fprintln(console, "  attribute                 kind     tier  escaped  missing  unstorable")
	drift := false
	for _, f := range rep.Fields {
		tier := "cold"
		if f.Hot {
			tier = "HOT"
		}
		unstorable := f.Escaped - f.Missing
		if f.Hot && unstorable > 0.01 {
			drift = true
		}
		fmt.Fprintf(console, "  %-25s %-8s %-4s %7.1f%% %8.1f%% %11.1f%%\n",
			f.Name, f.Kind, tier, f.Escaped*100, f.Missing*100, unstorable*100)
	}
	fmt.Fprintln(console, "  escaped   = value was not in its fixed slot (the slow path)")
	fmt.Fprintln(console, "  missing   = attribute absent; no schema change would fix it")
	fmt.Fprintln(console, "  unstorable = present but wrong kind or too wide -- what a rebuild recovers")
	if drift {
		fmt.Fprintln(console, "a HOT column is escaping: `.schema rebuild` would re-derive the schema "+
			"(cost: one columnar block rebuilt per sealed segment)")
	}
}

// schemaRebuild re-derives the schema and rebuilds every sealed segment's columnar block.
func (s *session) schemaRebuild(console io.Writer, args []string) {
	table, rest := s.tableAndArgs(args)
	if len(rest) != 0 && len(rest) != 2 {
		fmt.Fprintln(console, "usage: .schema rebuild [table] [sampleMax topN]")
		return
	}
	s.adminTable(console, table, "schema.rebuild", rest...)
}

// schemaRequire shows or changes the required-attribute set: the attributes that enter the
// derived columnar schema whatever their presence rate.
//
// The set exists because membership is decided by presence alone -- an attribute has to appear in
// ~90% of sampled ads -- and on a job table that measures how far the jobs got, not what anyone
// reads. ResidentSetSize is written once a job has run, so a table that also holds every job
// removed before it ran keeps it out of the schema no matter how often it is queried.
//
// The listing reads at READ level from the diagnostics; add and drop are DAEMON admin actions.
func (s *session) schemaRequire(console io.Writer, args []string) {
	if len(args) > 0 && (strings.EqualFold(args[0], "add") || strings.EqualFold(args[0], "drop")) {
		// No table argument: every remaining token is an attribute, so the current table is the
		// target, as for .addhot. A leading [table] cannot work here -- `.schema require add
		// history` is both a plausible table and a plausible attribute name, and guessing would
		// silently apply the change to the wrong table. Use `.use <table>` first.
		verb := strings.ToLower(args[0])
		if len(args) == 1 {
			fmt.Fprintf(console, "usage: .schema require %s <attr>...  (applies to the current "+
				"table; `.use <table>` to switch)\n", verb)
			return
		}
		s.adminTable(console, s.table, "schema.require."+verb, args[1:]...)
		return
	}
	table, rest := s.tableAndArgs(args)
	if len(rest) > 0 {
		fmt.Fprintln(console, "usage: .schema require [table] | .schema require add|drop <attr>...")
		return
	}
	s.withBasicDiag(console, table, s.showRequire)
}

// showRequire renders the required set and whatever the last derivation refused.
func (s *session) showRequire(w io.Writer, d *dbrpc.Diagnostics) {
	ss := d.SchemaScan
	if len(ss.Require) == 0 {
		fmt.Fprintln(w, "no required schema attributes: every field is admitted on presence alone")
		fmt.Fprintln(w, "  (HTCONDORDB_SCHEMA_REQUIRE_ATTRS sets the pool-wide list; `.schema require add`")
		fmt.Fprintln(w, "   adds one to this table)")
		return
	}
	fmt.Fprintf(w, "required schema attributes (%d): %s\n", len(ss.Require), strings.Join(ss.Require, ", "))
	// Which of them are actually fields, so a name that is doing nothing is visible. A required
	// attribute that was refused looks exactly like one that was never required otherwise.
	inSchema := map[string]bool{}
	for _, f := range ss.Schema {
		if f.Required {
			inSchema[strings.ToLower(f.Name)] = true
		}
	}
	if ss.Enabled {
		var carried []string
		for _, n := range ss.Require {
			if inSchema[strings.ToLower(n)] {
				carried = append(carried, n)
			}
		}
		fmt.Fprintf(w, "  %d of them are in the schema because they were required: %s\n",
			len(carried), orNone(carried))
	} else {
		fmt.Fprintln(w, "  columnar accelerator is off, so none of them is a field yet")
	}
	if len(ss.RequireSkipped) > 0 {
		fmt.Fprintln(w, "refused by the last derivation:")
		for _, sk := range ss.RequireSkipped {
			fmt.Fprintf(w, "  %-25s %s\n", sk.Name, sk.Reason)
		}
	}
	fmt.Fprintln(w, "changing the set rewrites nothing now: the next maintenance pass adopts the re-derived "+
		"schema and rewrites sealed segments onto it a budgeted number per pass; `.schema rebuild` adopts it at once")
}

// tableAndArgs peels an optional leading table name off a command's arguments, the way the
// maintenance commands do, so `.schema fit`, `.schema fit history` and `.schema fit 5000` all
// mean what they look like.
func (s *session) tableAndArgs(args []string) (string, []string) {
	if len(args) > 0 && !isNumericArg(args[0]) {
		return args[0], args[1:]
	}
	return s.table, args
}

// isNumericArg reports whether a token is all digits, i.e. a count rather than a table name.
func isNumericArg(tok string) bool {
	if tok == "" {
		return false
	}
	for _, r := range tok {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
