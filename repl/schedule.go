package repl

import (
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Scheduled roll-ups.
//
//	CREATE SCHEDULE <name> EVERY '<interval>' AS INSERT INTO <table> SELECT ...;
//	DROP SCHEDULE <name>;
//	ADOPT SCHEDULES;
//
// The shell parses and checks the statement, and the daemon stores it and runs it: the
// definition is a row in the daemon-owned ScheduleTable, and every run is the statement's text
// executed by an Executor over a DAEMON-level session inside the daemon -- the same server-side
// INSERT ... SELECT a client's statement reaches.
//
// Only INSERT ... SELECT may be scheduled, because it is the one write that converges: the
// target's PRIMARY KEY derives each row's key from the row, so a rerun replaces the rows the
// last run wrote. That is what makes a missed run, a repeated run and two overlapping windows
// all harmless, and nothing else this language writes has that property.

// ScheduleTable is the table that holds one row per schedule: its definition and its status.
// The daemon owns it, so no session writes it; any reader may SELECT from it.
const ScheduleTable = "schedules"

// MinScheduleInterval and MaxScheduleInterval bound a schedule's interval, in seconds.
const (
	MinScheduleInterval = 60
	MaxScheduleInterval = 366 * 86400
)

// ScheduleSpec is the payload of CREATE SCHEDULE and DROP SCHEDULE.
type ScheduleSpec struct {
	Name string
	// Every is the interval in seconds, and EveryText the interval as written.
	Every     int64
	EveryText string
	// Body is the scheduled statement's text exactly as written after AS, and Inner its
	// parse. The daemon stores Body and parses it again for every run.
	Body  string
	Inner *Statement
}

// ScheduleRequest is what ExecConfig.ScheduleControl carries to the daemon.
type ScheduleRequest struct {
	Action    string // "create", "drop" or "adopt"
	Name      string
	Every     int64
	EveryText string
	Statement string
	// Dialect is the session's predicate dialect when the schedule was created. A run reads
	// the WHERE clause the way the session that wrote it did.
	Dialect string
}

// parseCreateSchedule parses the rest of CREATE SCHEDULE <name> EVERY '<interval>' AS <stmt>.
func (p *parser) parseCreateSchedule() (*Statement, error) {
	name, err := p.parseIdent()
	if err != nil {
		return nil, fmt.Errorf("CREATE SCHEDULE: %w", err)
	}
	if !validAttrName(name) {
		return nil, fmt.Errorf("CREATE SCHEDULE: %q is not a usable schedule name (letters, digits, _)", name)
	}
	if err := p.expectKeyword("EVERY"); err != nil {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: expected EVERY '<interval>'", name)
	}
	t := p.next()
	if t.kind != tString {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: EVERY takes a quoted interval such as '1h' or '1d', got %q",
			name, t.text)
	}
	every, err := ParseScheduleInterval(t.text)
	if err != nil {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: %w", name, err)
	}
	if err := p.expectKeyword("AS"); err != nil {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: expected AS <statement>", name)
	}
	if p.atEnd() {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: AS needs a statement", name)
	}
	// Refused before parsing it: the body gets a parser of its own, which knows nothing of the
	// nesting so far, so a CREATE SCHEDULE inside a CREATE SCHEDULE would escape every bound.
	given := ""
	if p.isKeyword("EXPLAIN") { // which may wrap a CREATE SCHEDULE
		given = "EXPLAIN"
	} else if p.isKeyword("CREATE") && p.pos+1 < len(p.toks) && strings.EqualFold(p.toks[p.pos+1].text, "SCHEDULE") {
		given = "CREATE SCHEDULE"
	}
	if given != "" {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: only INSERT ... SELECT can be scheduled; the statement given is %s", name, given)
	}
	body := strings.TrimSpace(p.src[p.peek().pos:])
	body = strings.TrimSpace(strings.TrimRight(body, "; \t\r\n"))
	p.pos = len(p.toks) // the body is parsed on its own below
	inner, _, err := ScheduledStatement(body)
	if err != nil {
		return nil, fmt.Errorf("CREATE SCHEDULE %s: %w", name, err)
	}
	return &Statement{Kind: StmtCreateSchedule, Schedule: &ScheduleSpec{
		Name: name, Every: every, EveryText: t.text, Body: body, Inner: inner,
	}}, nil
}

// parseDropSchedule parses the rest of DROP SCHEDULE <name>.
func (p *parser) parseDropSchedule() (*Statement, error) {
	name, err := p.parseIdent()
	if err != nil {
		return nil, fmt.Errorf("DROP SCHEDULE: %w", err)
	}
	return &Statement{Kind: StmtDropSchedule, Schedule: &ScheduleSpec{Name: name}}, nil
}

// ParseScheduleInterval reads an interval such as '90s', '15m', '1h', '1d' or '1w' into
// seconds, refusing one outside [MinScheduleInterval, MaxScheduleInterval].
//
// The unit is one of s, m, h, d, w (S, H, D, W too). An upper-case M is refused: it reads as
// months as readily as minutes, and a schedule that runs 43200 times more often than meant is
// not a typo to guess about.
func ParseScheduleInterval(s string) (int64, error) {
	text := strings.TrimSpace(s)
	bad := fmt.Errorf("invalid interval %q (want a positive count with one of the units s, m, h, d, w, "+
		"e.g. '1h')", s)
	if text == "" {
		return 0, bad
	}
	var mult int64
	switch text[len(text)-1] {
	case 's', 'S':
		mult = 1
	case 'm':
		mult = 60
	case 'M':
		return 0, fmt.Errorf("interval %q is ambiguous: M could mean minutes or months; write m for "+
			"minutes (months are not a unit here)", s)
	case 'h', 'H':
		mult = 3600
	case 'd', 'D':
		mult = 86400
	case 'w', 'W':
		mult = 604800
	default:
		return 0, bad
	}
	n, err := strconv.ParseInt(strings.TrimSpace(text[:len(text)-1]), 10, 64)
	if err != nil || n <= 0 {
		return 0, bad
	}
	if n > MaxScheduleInterval/mult {
		return 0, fmt.Errorf("interval %q is longer than the maximum of %dd", s, MaxScheduleInterval/86400)
	}
	if n*mult < MinScheduleInterval {
		return 0, fmt.Errorf("interval %q is shorter than the minimum of %ds", s, MinScheduleInterval)
	}
	return n * mult, nil
}

// ScheduledStatement parses text as the statement of a schedule and applies every check
// INSERT ... SELECT applies before it reaches the server. It returns the parse and the
// attribute each column is written under, in the order the server takes them (group columns,
// then aggregates).
//
// Anything but INSERT ... SELECT is refused here, naming what was given.
func ScheduledStatement(text string) (*Statement, []string, error) {
	st, err := Parse(text)
	if err != nil {
		return nil, nil, err
	}
	if st.Kind != StmtInsert || st.Source == nil {
		return nil, nil, fmt.Errorf("only INSERT ... SELECT can be scheduled; the statement given is %s",
			StatementKindName(st))
	}
	sel := st.Source
	if err := checkInsertSelectShape(st, sel); err != nil {
		return nil, nil, err
	}
	if len(sel.Subqueries) > 0 {
		// A subquery is answered in the client and inlined into the constraint, so a stored
		// definition would carry the answer of one moment rather than the question.
		return nil, nil, fmt.Errorf("a scheduled INSERT ... SELECT cannot contain a subquery")
	}
	_, _, names, err := insertSelectColumns(st, sel)
	if err != nil {
		return nil, nil, err
	}
	return st, names, nil
}

// StatementKindName names a statement's kind as SQL spells it, for a refusal.
func StatementKindName(st *Statement) string {
	switch st.Kind {
	case StmtSelect:
		return "a SELECT"
	case StmtInsert:
		if st.Source == nil {
			return "INSERT ... VALUES"
		}
		return "INSERT ... SELECT"
	case StmtUpdate:
		return "an UPDATE"
	case StmtDelete:
		return "a DELETE"
	case StmtCreateTable:
		return "CREATE TABLE"
	case StmtAlterTable:
		return "ALTER TABLE"
	case StmtDropTable:
		return "DROP TABLE"
	case StmtCreateIndex:
		return "CREATE INDEX"
	case StmtDropIndex:
		return "DROP INDEX"
	case StmtMatch:
		return "MATCH"
	case StmtWatch:
		return "WATCH"
	case StmtCreateView:
		return "CREATE MATERIALIZED VIEW"
	case StmtDropView:
		return "DROP MATERIALIZED VIEW"
	case StmtBegin:
		return "BEGIN"
	case StmtCommit:
		return "COMMIT"
	case StmtRollback:
		return "ROLLBACK"
	case StmtExplain:
		return "EXPLAIN"
	case StmtCreateSchedule:
		return "CREATE SCHEDULE"
	case StmtDropSchedule:
		return "DROP SCHEDULE"
	case StmtAdoptSchedules:
		return "ADOPT SCHEDULES"
	case StmtGrant:
		return "GRANT"
	case StmtRevoke:
		return "REVOKE"
	case StmtAlterOwner:
		return "ALTER TABLE ... OWNER TO"
	case StmtRowSecurity:
		return "a row-level security statement"
	case StmtSetRole:
		return "SET ROLE"
	}
	return "an unknown statement"
}

// execSchedule sends CREATE/DROP SCHEDULE to the daemon.
func (e *Executor) execSchedule(st *Statement) (*Result, error) {
	if e.schedCtl == nil {
		return nil, fmt.Errorf("schedules are not available on this connection")
	}
	if e.txActive {
		return nil, fmt.Errorf("%s cannot run inside a transaction", StatementKindName(st))
	}
	sp := st.Schedule
	req := ScheduleRequest{Action: "drop", Name: sp.Name}
	switch st.Kind {
	case StmtCreateSchedule:
		req = ScheduleRequest{Action: "create", Name: sp.Name, Every: sp.Every, EveryText: sp.EveryText,
			Statement: sp.Body, Dialect: e.dialect.String()}
	case StmtAdoptSchedules:
		req = ScheduleRequest{Action: "adopt"}
	}
	note, err := e.schedCtl(req)
	if err != nil {
		return nil, err
	}
	return &Result{Note: note}, nil
}

// scheduleListing is the query behind `.schedules`.
const scheduleListing = "SELECT Name, EveryText, Target, Runs, Failures, Skips, LastStart, LastSuccess, " +
	"CoveredThrough, LastRows, LastError, Unusable FROM " + ScheduleTable

// showSchedules lists the schedules and their status, read from ScheduleTable over this
// session, so it needs only the read access any other table needs.
func (s *session) showSchedules(console io.Writer) {
	tables, err := s.exec.Tables()
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	found := false
	for _, t := range tables {
		if strings.EqualFold(t, ScheduleTable) {
			found = true
		}
	}
	if !found {
		fmt.Fprintln(console, "no schedules")
		return
	}
	res, err := s.exec.ExecString(scheduleListing)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if len(res.Rows) == 0 {
		fmt.Fprintln(console, "no schedules")
		return
	}
	FormatResult(s.out, res, s.format)
}
