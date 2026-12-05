package schedule

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/htcondordb/repl"
)

// Request is a CREATE SCHEDULE as the administrative command carries it.
type Request struct {
	Name      string
	EveryText string
	Statement string
	Dialect   string
}

var nameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// define checks a request against the catalog and returns the definition it describes, and a
// warning for the creator when one applies. It holds no lock and touches nothing; the caller
// checks the name and target against the other schedules under its lock.
//
// Everything the server would refuse at run time is refused here instead, so a schedule that
// is accepted at least starts out runnable: the shape checks INSERT ... SELECT applies in the
// client, a target that is a mutable table declaring a PRIMARY KEY the SELECT produces, and a
// source that exists.
func (s *Scheduler) define(req Request, who string, now time.Time) (Definition, string, error) {
	if !nameRE.MatchString(req.Name) {
		return Definition{}, "", fmt.Errorf("%q is not a usable schedule name (letters, digits, _)", req.Name)
	}
	every, err := repl.ParseScheduleInterval(req.EveryText)
	if err != nil {
		return Definition{}, "", err
	}
	dialect, err := repl.ParseDialect(req.Dialect)
	if err != nil {
		return Definition{}, "", err
	}
	st, names, err := repl.ScheduledStatement(req.Statement)
	if err != nil {
		return Definition{}, "", err
	}
	target, source := st.Table, st.Source.Table
	if err := s.checkTarget(target, names); err != nil {
		return Definition{}, "", err
	}
	if !s.sourceExists(source) {
		return Definition{}, "", fmt.Errorf("no such table: %s", source)
	}
	warn, err := s.checkRetention(source, st.Source.Where)
	if err != nil {
		return Definition{}, "", err
	}
	return Definition{
		Name: req.Name, Every: time.Duration(every) * time.Second, EveryText: req.EveryText,
		Statement: req.Statement, Target: target, Source: source, Dialect: dialect.String(),
		CreatedBy: who, CreatedAt: now,
	}, warn, nil
}

// checkStored re-checks a stored definition before it is trusted, at load and before every run.
// A row reaches the table only through Create, but the table also arrives by replication and
// restore, and from other builds; nothing about a row is taken on trust. It returns the
// statement freshly parsed -- the run executes this parse, never the text -- and the attribute
// names its columns are written under.
//
// An error here is a property of the row itself and does not change while the row does not:
// the schedule is unusable until it is dropped.
func checkStored(def Definition) (*repl.Statement, []string, error) {
	if !nameRE.MatchString(def.Name) {
		return nil, nil, fmt.Errorf("%q is not a usable schedule name", def.Name)
	}
	if def.Every < repl.MinScheduleInterval*time.Second || def.Every > repl.MaxScheduleInterval*time.Second {
		return nil, nil, fmt.Errorf("interval %v is outside %ds..%dd", def.Every,
			repl.MinScheduleInterval, repl.MaxScheduleInterval/86400)
	}
	if _, err := repl.ParseDialect(def.Dialect); err != nil {
		return nil, nil, err
	}
	st, names, err := repl.ScheduledStatement(def.Statement)
	if err != nil {
		return nil, nil, err
	}
	if !strings.EqualFold(st.Table, def.Target) || !strings.EqualFold(st.Source.Table, def.Source) {
		return nil, nil, fmt.Errorf("the statement writes %s from %s, but the row says %s from %s",
			st.Table, st.Source.Table, def.Target, def.Source)
	}
	return st, names, nil
}

// checkTarget refuses a target the run could not write, or should not.
func (s *Scheduler) checkTarget(target string, names []string) error {
	if strings.EqualFold(target, repl.ScheduleTable) {
		return fmt.Errorf("%s holds the schedules themselves and cannot be a schedule's target", target)
	}
	if s.cfg.Owned != nil && s.cfg.Owned(target) {
		return fmt.Errorf("%s is maintained by a writer inside the daemon (schedd sync, replication or "+
			"an importer) and cannot be written by a schedule", target)
	}
	if _, ok := s.cfg.Catalog.ArchiveTable(target); ok {
		return fmt.Errorf("%s is an archive, which is append-only; a schedule writes a mutable table", target)
	}
	if _, ok := s.cfg.Catalog.View(target); ok {
		return fmt.Errorf("%s is a materialized view, which is derived from its base; a schedule writes a mutable table", target)
	}
	tbl, ok := s.cfg.Catalog.Table(target)
	if !ok {
		return fmt.Errorf("no such table: %s (create it first with CREATE TABLE %s PRIMARY KEY (...))", target, target)
	}
	pk := tbl.PrimaryKey()
	if len(pk) == 0 {
		return fmt.Errorf("%s declares no PRIMARY KEY, so a rerun could not replace the rows the last run "+
			"wrote; declare one (ALTER TABLE %s ADD PRIMARY KEY (...))", target, target)
	}
	for _, col := range pk {
		found := false
		for _, n := range names {
			if strings.EqualFold(n, col) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s's PRIMARY KEY is (%s) and the SELECT produces no %s column",
				target, strings.Join(pk, ", "), col)
		}
	}
	return nil
}

func (s *Scheduler) sourceExists(source string) bool {
	if _, ok := s.cfg.Catalog.Table(source); ok {
		return true
	}
	if _, ok := s.cfg.Catalog.ArchiveTable(source); ok {
		return true
	}
	_, ok := s.cfg.Catalog.View(source)
	return ok
}

// checkRetention compares the window a schedule reads with the age retention of the archive it
// reads.
//
// The hazard: a rerun over a window that reaches past the archive's retention recomputes the
// oldest buckets from whatever rows rotation has left, and replaces the complete rows an earlier
// run wrote with partial ones. INSERT ... SELECT never deletes, so a bucket the window no longer
// reaches is left alone; the danger is only the part of the window older than retention.
//
// What is derivable is narrow, and only that is acted on. The window's lower bound is read from
// a top-level conjunct of the WHERE clause of the form `Attr >= <expr>` or `Attr > <expr>` whose
// right side evaluates to a number with no row to read from -- `time() - 2*86400`,
// `CurrentTime - 86400`, or a constant. When that bound is on the attribute the archive's age
// retention is measured against and reaches further back than the retention keeps, the schedule
// is refused. Every other case on an archive with retention -- no bound, a bound on another
// attribute, a size-only retention -- is accepted with a warning naming the hazard, because the
// window cannot be shown to be safe.
func (s *Scheduler) checkRetention(source, where string) (string, error) {
	arch, ok := s.cfg.Catalog.ArchiveTable(source)
	if !ok {
		return "", nil
	}
	r := arch.Retention()
	if r.MaxAge <= 0 && r.MaxBytes == 0 && r.MaxSegments == 0 {
		return "", nil
	}
	hazard := "a rerun over rows that retention has rotated out replaces complete summary rows with partial ones"
	if r.MaxAge <= 0 {
		return fmt.Sprintf("warning: %s's retention is by size, so whether this window reaches past it "+
			"cannot be checked; %s", source, hazard), nil
	}
	attr, reach, ok := windowLowerBound(where)
	switch {
	case !ok:
		return fmt.Sprintf("warning: %s keeps %s of %s, and this statement's WHERE states no lower bound "+
			"(such as %s >= time() - <seconds>) that can be checked against it; %s",
			source, fmtSeconds(r.MaxAge), r.MaxAgeAttr, r.MaxAgeAttr, hazard), nil
	case !strings.EqualFold(attr, r.MaxAgeAttr):
		return fmt.Sprintf("warning: %s's retention is measured on %s and this window is bounded on %s, "+
			"so whether it reaches past retention cannot be checked; %s", source, r.MaxAgeAttr, attr, hazard), nil
	case reach > r.MaxAge:
		return "", fmt.Errorf("the window reaches %s back on %s, past the %s %s keeps; %s. "+
			"Narrow the window to at most %s",
			fmtSeconds(reach), attr, fmtSeconds(r.MaxAge), source, hazard, fmtSeconds(r.MaxAge))
	}
	return "", nil
}

// windowLowerBound finds the WHERE clause's lower bound on an attribute and how far before now
// it reaches, in seconds. The reach is evaluated as one expression, time() - (bound), so a bound
// written over time() or CurrentTime reads the same clock it is subtracted from.
func windowLowerBound(where string) (string, float64, bool) {
	for _, conj := range topLevelConjuncts(where) {
		m := lowerBoundRE.FindStringSubmatch(strings.TrimSpace(stripParens(conj)))
		if m == nil || !clockArithmetic(m[3]) {
			continue
		}
		expr, err := classad.ParseExpr("time() - (" + m[3] + ")")
		if err != nil {
			continue
		}
		reach, err := expr.Eval(classad.New()).NumberValue()
		if err != nil {
			continue
		}
		return m[1], reach, true
	}
	return "", 0, false
}

var lowerBoundRE = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_]*)\s*(>=|>)\s*(.+)$`)

// clockArithmetic reports whether a bound is arithmetic over numbers and the clock (time(),
// CurrentTime) alone, which is the only kind whose value does not depend on the row.
func clockArithmetic(expr string) bool {
	rest := clockRE.ReplaceAllString(expr, "")
	return arithRE.MatchString(rest)
}

var (
	clockRE = regexp.MustCompile(`(?i)\btime\(\s*\)|\bCurrentTime\b`)
	arithRE = regexp.MustCompile(`^[\s0-9.eE+\-*/()]*$`)
)

// topLevelConjuncts splits a ClassAd expression at the && operators outside any parentheses,
// brackets or string literal.
func topLevelConjuncts(expr string) []string {
	var out []string
	depth, start := 0, 0
	inStr := false
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		switch {
		case inStr:
			switch c {
			case '\\':
				i++
			case '"':
				inStr = false
			}
		case c == '"':
			inStr = true
		case c == '(' || c == '[' || c == '{':
			depth++
		case c == ')' || c == ']' || c == '}':
			depth--
		case c == '&' && depth == 0 && i+1 < len(expr) && expr[i+1] == '&':
			out = append(out, expr[start:i])
			start = i + 2
			i++
		}
	}
	return append(out, expr[start:])
}

// stripParens removes parentheses that enclose the whole of s.
func stripParens(s string) string {
	s = strings.TrimSpace(s)
	for len(s) >= 2 && s[0] == '(' && s[len(s)-1] == ')' && enclosesWhole(s) {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}

// enclosesWhole reports whether the '(' that opens s is closed by the ')' that ends it, rather
// than earlier, as in "(a) && (b)".
func enclosesWhole(s string) bool {
	depth := 0
	for i := 0; i < len(s)-1; i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 {
			return false
		}
	}
	return true
}

func fmtSeconds(secs float64) string {
	d := time.Duration(secs) * time.Second
	if d%(24*time.Hour) == 0 && d > 0 {
		return fmt.Sprintf("%dd", d/(24*time.Hour))
	}
	return d.String()
}
