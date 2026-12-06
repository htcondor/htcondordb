package schedule

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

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
//
// The error is an *UnusableError naming the class of reason.
func checkStored(def Definition) (*repl.Statement, []string, error) {
	if !nameRE.MatchString(def.Name) {
		return nil, nil, unusable(UnusableName, fmt.Errorf("%q is not a usable schedule name", def.Name))
	}
	if def.Every < repl.MinScheduleInterval*time.Second || def.Every > repl.MaxScheduleInterval*time.Second {
		return nil, nil, unusable(UnusableInterval, fmt.Errorf("interval %v is outside %ds..%dd", def.Every,
			repl.MinScheduleInterval, repl.MaxScheduleInterval/86400))
	}
	if _, err := repl.ParseDialect(def.Dialect); err != nil {
		return nil, nil, unusable(UnusableDialect, err)
	}
	st, names, err := repl.ScheduledStatement(def.Statement)
	if err != nil {
		return nil, nil, unusable(UnusableStatement, err)
	}
	if !strings.EqualFold(st.Table, def.Target) || !strings.EqualFold(st.Source.Table, def.Source) {
		return nil, nil, unusable(UnusableMismatch, fmt.Errorf("the statement writes %s from %s, but the row says %s from %s",
			st.Table, st.Source.Table, def.Target, def.Source))
	}
	return st, names, nil
}

// The classes of reason a stored row is unusable, as the metrics label them.
const (
	UnusableName      = "name"      // the name is not a usable schedule name
	UnusableInterval  = "interval"  // the interval is out of range
	UnusableDialect   = "dialect"   // the dialect is not one the parser knows
	UnusableStatement = "statement" // the statement does not parse, or is not a schedulable INSERT ... SELECT
	UnusableMismatch  = "mismatch"  // the statement's target or source is not the one the row names
)

// UnusableClasses lists every class of UnusableError.
func UnusableClasses() []string {
	return []string{UnusableName, UnusableInterval, UnusableDialect, UnusableStatement, UnusableMismatch}
}

// UnusableError is why a stored row will not be run, with the class of reason.
type UnusableError struct {
	Class string
	Err   error
}

func (e *UnusableError) Error() string { return e.Err.Error() }
func (e *UnusableError) Unwrap() error { return e.Err }

func unusable(class string, err error) error { return &UnusableError{Class: class, Err: err} }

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

// checkRetention compares the window a schedule reads with the retention of the archive it
// reads -- a history archive, or the sealed archive of a continuous-aggregate view.
//
// The hazard: a rerun over a window that reaches past what retention keeps recomputes the
// oldest buckets from whatever rows rotation has left, and replaces the complete rows an earlier
// run wrote with partial ones. INSERT ... SELECT never deletes, so a bucket the window no longer
// reaches is left alone; the danger is only the part of the window retention may already have cut.
//
// What is derivable is narrow, and only that is acted on. Every top-level conjunct of the WHERE
// clause of the form `Attr >= <expr>` or `Attr > <expr>`, whose right side is arithmetic over
// numbers and the clock, is a lower bound; the one on the attribute age retention is measured
// against is the one that counts. When it reaches further back than the age retention keeps,
// the schedule is refused. Everything that makes the window impossible to show safe is a
// warning instead: no such bound, a bound only on other attributes, and any retention that is
// not by age -- a size or segment cap, or a GC floor -- which can cut inside any window.
func (s *Scheduler) checkRetention(source, where string) (string, error) {
	arch := s.retainedArchive(source)
	if arch == nil {
		return "", nil
	}
	r := arch.Retention()
	sizeCap := r.MaxBytes > 0 || r.MaxSegments > 0
	gcFloor := r.MinAgeAttr != "" || arch.GCFloor() > 0
	if r.MaxAge <= 0 && !sizeCap && !gcFloor {
		return "", nil
	}
	hazard := "a rerun over rows that retention has rotated out replaces complete summary rows with partial ones"
	var warns []string
	if sizeCap {
		warns = append(warns, "its retention by size (MaxBytes/MaxSegments) can drop rows inside any window")
	}
	if gcFloor {
		warns = append(warns, "its GC floor can collect rows inside any window")
	}
	if r.MaxAge > 0 {
		bounds := windowLowerBounds(where)
		var on *lowerBound
		for i := range bounds {
			if strings.EqualFold(bounds[i].attr, r.MaxAgeAttr) && (on == nil || bounds[i].reach < on.reach) {
				on = &bounds[i] // the tightest bound on the retention attribute is the window
			}
		}
		switch {
		case on != nil && on.reach > r.MaxAge:
			return "", fmt.Errorf("the window reaches %s back on %s, past the %s %s keeps; %s. "+
				"Narrow the window to at most %s",
				fmtSeconds(on.reach), on.attr, fmtSeconds(r.MaxAge), source, hazard, fmtSeconds(r.MaxAge))
		case on != nil:
		case len(bounds) == 0:
			warns = append(warns, fmt.Sprintf("it keeps %s of %s, and this statement's WHERE states no "+
				"lower bound (such as %s >= time() - <seconds>) that can be checked against it",
				fmtSeconds(r.MaxAge), r.MaxAgeAttr, r.MaxAgeAttr))
		default:
			warns = append(warns, fmt.Sprintf("its retention is measured on %s and this window is bounded "+
				"on %s, so whether it reaches past retention cannot be checked", r.MaxAgeAttr, bounds[0].attr))
		}
	}
	if len(warns) == 0 {
		return "", nil
	}
	return fmt.Sprintf("warning: %s: %s; %s", source, strings.Join(warns, "; "), hazard), nil
}

// retainedArchive is the archive whose retention bounds what source holds: source itself when it
// is an archive, a continuous-aggregate view's sealed archive, or nil.
func (s *Scheduler) retainedArchive(source string) *db.ArchiveTable {
	if arch, ok := s.cfg.Catalog.ArchiveTable(source); ok {
		return arch
	}
	if v, ok := s.cfg.Catalog.View(source); ok {
		if arch, ok := v.SealedArchive(); ok {
			return arch
		}
	}
	return nil
}

type lowerBound struct {
	attr  string
	reach float64 // seconds before now
}

// windowLowerBounds finds the WHERE clause's lower bounds and how far before now each reaches,
// in seconds. The reach is evaluated as one expression, time() - (bound), so a bound written
// over time() or CurrentTime reads the same clock it is subtracted from.
func windowLowerBounds(where string) []lowerBound {
	var out []lowerBound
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
		out = append(out, lowerBound{attr: m[1], reach: reach})
	}
	return out
}

// windowLowerBound is the first of windowLowerBounds.
func windowLowerBound(where string) (string, float64, bool) {
	if b := windowLowerBounds(where); len(b) > 0 {
		return b[0].attr, b[0].reach, true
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
