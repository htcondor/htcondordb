// Package repl implements a small SQL-like query language over the htcondordb
// ClassAd store and an interactive client (REPL) for it.
//
// The language is SELECT (with a WHERE filter, column projection, DISTINCT, the
// COUNT/SUM/AVG/MIN/MAX aggregates, GROUP BY over one or more columns, HAVING, ORDER BY,
// and LIMIT), INSERT, UPDATE, and DELETE, plus CREATE/DROP TABLE, CREATE/DROP INDEX,
// INNER/LEFT/CROSS JOIN, and MATCH (matchmaking between two tables). Aggregation is
// evaluated server-side (hash-map GROUP BY). Subqueries are unsupported and rejected with
// a clear error.
//
// A JOIN reads two or more tables -- each JOIN after the first folds another one in -- and
// its ON condition is a ClassAd expression, exactly as WHERE is, because the row a join
// produces is itself a ClassAd whose members are the sides under their aliases -- so
// `j.ClusterId == h.ClusterId` is the ClassAd select operator over a nested ad rather than
// new syntax, and an unmatched LEFT JOIN row simply has no member for its right side,
// making every reference through it undefined. In a join every attribute must be
// alias-qualified; see join.go and joinsql.go.
//
// JOIN is not MATCH. A join is unilateral and states its own condition; matchmaking is
// bilateral, and takes its condition from the Requirements of the ads themselves.
//
// A GROUP BY term may be a computed key rather than an attribute: an expression, or the AS
// alias of a projected one -- SELECT CASE WHEN Memory > 4096 THEN 'big' ELSE 'small' END AS
// sz, COUNT(*) FROM jobs GROUP BY sz. The server aggregate groups by raw attribute values, so
// a computed key is grouped client-side (as time_bucket is), which means every GROUP BY term
// must also be selected.
//
// A GROUP BY term may be time_bucket(<attr>, '<width>'): it floors a unix-epoch
// attribute (e.g. QDate) to a fixed width -- '30s', '5m', '1h', '1d', '1w', or a
// bare integer number of seconds -- aligning buckets to the epoch. Selecting it
// (typically aliased AS time) turns point-in-time rows into a time series, e.g.
// SELECT time_bucket(QDate, '1h') AS time, COUNT(*) AS n FROM jobs
// GROUP BY time_bucket(QDate, '1h'). This grouping is computed client-side (the
// server aggregate groups by raw attribute value only).
//
// EXISTS (SELECT ...) and NOT EXISTS (...), and `x IN (SELECT ...)` / `x NOT IN (...)`,
// filter the rows a SELECT reads by what another table holds. They contribute no column, so
// the result is shaped exactly like the same query without them and nothing else in the
// statement has to change; a row is kept once however many rows the subquery matches. Each
// is read as a whole conjunct of WHERE and nowhere else, and the subquery correlates to the
// outer row through one equality -- `EXISTS (SELECT 1 FROM epoch_history e WHERE
// e.GlobalJobId == jobs.GlobalJobId)`. Inside the subquery a bare attribute name is the
// SUBQUERY's; a reference to the outer row is qualified.
//
// UNDEFINED FOLLOWS CLASSAD, not SQL's three-valued logic. A row whose own correlation key is
// undefined matches nothing, so EXISTS drops it and NOT EXISTS keeps it: the two partition
// the table, and a job with no ClusterId is reported as a job that never ran. An undefined
// value in the SUBQUERY's column simply contributes nothing to the set, so NOT IN keeps the
// rows that are not in what remains, rather than returning nothing at all as SQL would.
//
// `x IN (a, b, c)` and `x NOT IN (...)` lower to ClassAd's membership function,
// member(x, {a, b, c}) and its negation. They are read as a whole conjunct of a WHERE
// clause and nowhere else: ClassAd spells membership as a call that takes the left operand
// as an ARGUMENT, so the operand has to still be in hand when the keyword is reached, which
// it is only at a conjunct boundary. Elsewhere -- in a projection, inside parentheses, as
// one arm of an OR -- IN is refused with the member() spelling to write instead.
//
// CASE WHEN <cond> THEN <v> [WHEN ...] [ELSE <v>] END (and the CASE <expr> WHEN <value>
// form) is accepted anywhere an expression is: it becomes the equivalent ClassAd ?: chain,
// with a missing ELSE yielding undefined (SQL's NULL).
//
// HAVING filters GROUPS after aggregation, where WHERE filters ROWS before it:
// SELECT Owner, SUM(Cpus) FROM jobs GROUP BY Owner HAVING SUM(Cpus) > 100. It accepts the
// same expressions a projected column does (aggregates, CASE, group columns), and applies
// before ORDER BY and LIMIT. With no GROUP BY it filters the single implicit group. A
// reference that is neither grouped nor aggregated is refused rather than silently evaluating
// to undefined and dropping every group.
//
// ROW_NUMBER(), RANK() and DENSE_RANK() are supported as ranking window functions:
// SELECT Owner, ClusterId, ROW_NUMBER() OVER (PARTITION BY Owner ORDER BY QDate DESC) AS n
// FROM jobs QUALIFY n <= 5 -- the "top five per owner" query. ORDER BY inside OVER is
// required (without it the numbering would follow an arbitrary row order), and QUALIFY is the
// clause that filters on the result: WHERE runs before the window exists, so a window column
// there is refused with a pointer to QUALIFY. A windowed query is ranked client-side over the
// whole match, so LIMIT is not pushed to the server -- constrain it with WHERE. Frame clauses
// and aggregate windows (SUM(x) OVER (...)) are not supported.
//
// COUNT(DISTINCT <attr>) counts distinct defined values rather than rows, and is exact --
// the store keeps one entry per distinct value per group while the scan runs, so point it at
// an attribute with bounded cardinality (an owner, a host, a status), not at a unique-per-row
// one over a large history. DISTINCT is only meaningful for COUNT.
//
// An aggregate may carry FILTER (WHERE <cond>), restricting THAT aggregate to the rows of
// its group where the condition holds -- so one pass answers several differently-conditioned
// questions:
//
//	SELECT Owner, COUNT(*) AS total,
//	       COUNT(*) FILTER (WHERE JobStatus == 2) AS running,
//	       COUNT(*) FILTER (WHERE JobStatus == 1) AS idle
//	FROM jobs GROUP BY Owner
//
// The portable spelling SUM(CASE WHEN c THEN 1 ELSE 0 END) lowers onto the same thing, as
// does SUM(CASE WHEN c THEN <attr> ELSE 0 END) and the ELSE-less form. Shapes that are not
// provably the same question (a non-zero ELSE, an arithmetic THEN, a second WHEN) are
// refused with a pointer to FILTER rather than guessed at.
//
// A projected column may be any ClassAd expression, and aggregates may appear inside one:
// SELECT 2 * COUNT(*), SELECT SUM(Cpus) / COUNT(*) AS avg, SELECT MAX(m) - MIN(m),
// SELECT COUNT(*) > 1000 ? "busy" : "quiet". The aggregates are lifted out and computed by
// the store as usual; the surrounding expression is evaluated once per group by the ClassAd
// engine, so the whole ClassAd language (?:, strcat, member(), comparisons) is available over
// aggregate results. COUNT(*) is SQL's spelling, not ClassAd's, and is accepted as such.
//
// A WHERE clause (and an UPDATE assignment's right-hand side) is a *ClassAd*
// expression, captured verbatim and evaluated by the store's expression engine
// -- the full ClassAd language is available (==, =?=, =!=, undefined, member(),
// regexp(), the ?: operator, ...), not a SQL dialect. String literals use
// double quotes as in ClassAd.
//
// The one table every statement addresses is the ClassAd store itself; the FROM
// / INTO / UPDATE name is accepted for familiarity but is otherwise a label. A
// row's primary key is carried in a key attribute (default "Key", see
// ExecConfig): INSERT stamps it into the ad so that SELECT can display it and
// UPDATE/DELETE can recover the key of every row a WHERE clause matches. WHERE
// and assignment right-hand sides are translated to ClassAd expressions and
// evaluated by the store's expression engine, so the full ClassAd operator set
// is available; the translation only adapts SQL spellings that ClassAd has no
// reading for -- `=`, `<>`, AND/OR/NOT, IS [NOT] NULL, single-quoted strings, and
// CASE WHEN ... THEN ... ELSE ... END (see sqlexpr.go). Everything else is passed
// through byte for byte.
package repl

import (
	"errors"
	"github.com/PelicanPlatform/classad/collections/vm"
	"github.com/PelicanPlatform/classad/db"

	"fmt"
	"math"
	"strconv"
	"strings"
)

// StmtKind identifies a parsed statement's type.
type StmtKind int

const (
	StmtSelect StmtKind = iota
	StmtInsert
	StmtUpdate
	StmtDelete
	StmtCreateTable
	StmtAlterTable
	StmtDropTable
	StmtCreateIndex
	StmtDropIndex
	StmtMatch
	StmtWatch
	StmtCreateView
	StmtDropView
	// Transaction control. A transaction batches the writes of the statements between
	// BEGIN and COMMIT into one atomic apply; see Executor.Exec for what it covers.
	StmtBegin
	StmtCommit
	StmtRollback
	// StmtExplain wraps another statement: EXPLAIN [ANALYZE] <stmt> reports the chosen
	// execution plan (and, with ANALYZE, runs it and reports where the time and work went).
	StmtExplain
	// Scheduled roll-ups: CREATE SCHEDULE <name> EVERY '<interval>' AS INSERT ... SELECT, and
	// DROP SCHEDULE <name>. The daemon stores and runs them; see schedule.go.
	StmtCreateSchedule
	StmtDropSchedule
	// StmtAdoptSchedules is ADOPT SCHEDULES: the administrator tells the daemon to take an
	// existing schedules table as its own (see schedule.go).
	StmtAdoptSchedules
	// Table ACL statements: GRANT, REVOKE and ALTER TABLE ... OWNER TO. The daemon decides them;
	// see acl.go.
	StmtGrant
	StmtRevoke
	StmtAlterOwner
	// Row-level security and impersonation: ALTER TABLE ... ROW LEVEL SECURITY, CREATE/ALTER/DROP
	// POLICY, GRANT/REVOKE IMPERSONATE. The daemon decides them; see rls.go.
	StmtRowSecurity
	// SET [LOCAL] ROLE '<user>' and RESET ROLE: the connection acts for a user (rls.go).
	StmtSetRole
)

// Statement is one parsed SQL-like statement.
type Statement struct {
	Kind StmtKind

	// EXPLAIN fields: Inner is the wrapped statement (StmtExplain only); Analyze runs it and
	// reports execution stats rather than only the plan.
	Inner   *Statement
	Analyze bool

	// Table is the FROM/INTO/UPDATE target table, or the table a DDL statement
	// acts on.
	Table string

	// IndexKind is "value", "categorical" or "text" for CREATE INDEX. A text index's Columns
	// are the attributes searched together, or the single "*" for every string attribute.
	IndexKind string

	// InMemory is set by CREATE TABLE <name> MEMORY: create the table as RAM-only
	// (data not persisted across a server restart).
	InMemory bool

	// View fields (CREATE MATERIALIZED VIEW <ViewName> [MAXSERIES n] AS <ViewSelect>).
	// ViewSelect is the embedded SELECT (a StmtSelect) whose GROUP BY + aggregates define
	// the view; ViewMaxSeries is the hard cardinality limit (0 = use the default).
	ViewName      string
	ViewSelect    *Statement
	ViewMaxSeries int
	// Continuous-aggregate options from an optional WITH (...) clause, in seconds (0 =
	// default). ViewGrace delays sealing a time bucket after its window closes;
	// ViewRetention bounds how much sealed history the archive keeps.
	ViewGrace     int64
	ViewRetention int64

	// Schedule is the CREATE/DROP SCHEDULE payload (nil for every other statement).
	Schedule *ScheduleSpec

	// ACL is the payload of GRANT, REVOKE and ALTER TABLE ... OWNER TO, and of the row-level
	// security and impersonation statements (nil otherwise).
	ACL *ACLSpec
	// Role is SET ROLE's payload (nil otherwise).
	Role *RoleSpec

	// MatchResource is the resource table for a MATCH statement (Table is the
	// request table); TargetWhere is the pushed-down resource-side filter; Key,
	// if set, matches only that single request key; MatchUsing lists the
	// significant matchmaking attributes for autoclustering (identical requests
	// share one candidate computation).
	MatchResource string
	TargetWhere   string
	Key           string
	MatchUsing    []string
	NoPreempt     bool // MATCH ... NOPREEMPT: exclude already-claimed resources

	// SetBranches are the further SELECTs of a set operation, in source order. This
	// statement is the first branch, so a plain SELECT has none. ORDER BY and LIMIT belong
	// to the whole operation and are held here rather than on a branch.
	SetBranches []SetBranch

	// From is the FROM clause's first table with its alias; Joins are the tables joined
	// to it, in source order. Table still holds the first table's name, so every
	// single-table path reads exactly as it did before joins existed. A query with no
	// JOIN has one From entry and no Joins.
	From  []TableRef
	Joins []JoinClause

	// Select fields.
	Items    []SelectItem // projection; a single {Star:true} means "*"
	Distinct bool         // SELECT DISTINCT
	GroupBy  []string     // GROUP BY columns ("" = none)
	OrderBy  []OrderTerm  // ORDER BY terms ("" = unordered)
	Limit    int          // 0 = no limit

	// Insert fields.
	Columns []string // target columns
	Values  []string // ClassAd-literal value expressions, aligned with Columns

	// Source is the SELECT of an INSERT ... SELECT (nil for INSERT ... VALUES).
	//
	// The two forms share Kind and Table and nothing else: VALUES carries literals in
	// Values, this carries a query whose every row becomes a row of Table. They are kept on
	// one Kind because they are one statement in SQL and the target side -- the table, the
	// optional column list -- is parsed identically.
	Source *Statement

	// PrimaryKey is the attribute list of CREATE TABLE ... PRIMARY KEY (a, b) and of
	// ALTER TABLE ... ADD PRIMARY KEY (a, b): the columns whose values derive each row's
	// storage key. Empty declares none, which is the behaviour every existing table has.
	PrimaryKey []string

	// AlterAction is what an ALTER TABLE does: "add-primary-key" or "drop-primary-key".
	AlterAction string

	// Update fields.
	Assignments []Assignment

	// Where is the translated ClassAd constraint ("" = match all). Used by
	// SELECT, UPDATE, DELETE.
	Where string

	// Subqueries are the subquery predicates lifted out of the WHERE clause, in source
	// order. Each filters the rows the statement reads without contributing a column, so
	// Where holds what is left of the clause and the statement stays single-table as far
	// as projection and scoping are concerned. See subquery.go.
	Subqueries []Subquery

	// WhereRaw and TargetWhereRaw are the same clauses as the user TYPED them, before the
	// SQL-spelling translation that produced Where. They exist for the ANSI dialect, whose
	// job is to translate the predicate differently -- it has to see the source text, not
	// the ClassAd expression already derived from it. Empty when there is no clause.
	WhereRaw       string
	TargetWhereRaw string

	// Qualify is the post-window filter: a ClassAd expression over the window columns only
	// (see validateQualify). It is SQL's QUALIFY, which exists because a window column does
	// not exist yet when WHERE runs -- `WHERE n <= 5` over a window alias is not legal SQL,
	// and here would silently read an undefined attribute.
	Qualify string

	// Having is the post-aggregation filter: a ClassAd expression evaluated once per
	// GROUP, over that group's aggregate results and its group columns. HavingAggs are the
	// aggregate calls lifted out of it (as for a SELECT item), which Having refers to as
	// __agg_0, __agg_1, ... continuing the numbering past the projection's own.
	//
	// WHERE filters ROWS before grouping; HAVING filters GROUPS after. Writing one where
	// the other is meant gives a different, plausible-looking answer, which is why the two
	// are kept distinct rather than folded together.
	Having     string
	HavingAggs []AggCall

	// Since is the WATCH start point: "now" (default; live changes only) or
	// "beginning" (replay the current contents, then live).
	Since string

	// AsOf, if set, is the point-in-time ("FOR SYSTEM_TIME AS OF '<ts>'") instant a
	// SELECT reads at -- a timestamp (RFC3339 / "2006-01-02 15:04:05") or a relative
	// look-back like "-1h". Empty means read the current state.
	AsOf string
}

// SelectItem is one projected column or aggregate. For "*", Star is set. For a
// plain column, Agg is "" and Col is the attribute name. For an aggregate,
// Agg is COUNT/SUM/AVG/MIN/MAX and Col is its argument ("*" for COUNT(*)). For a
// time_bucket(col, 'width') grouping expression, Bucket is set: Col is the
// unix-epoch timestamp attribute and BucketWidth is the bucket width in seconds.
type SelectItem struct {
	Star  bool
	Agg   string // "", "COUNT", "SUM", "AVG", "MIN", "MAX"
	Col   string
	Alias string // display header; defaults to the source text

	// Expr is a general ClassAd expression captured verbatim (e.g.
	// "CurrentTime - EnteredHistoryTime"), evaluated per row against each ad. It is
	// empty for a plain column (Col holds the attribute name) and for aggregates.
	Expr string

	// Window is the ranking function for a window column -- ROW_NUMBER, RANK or DENSE_RANK
	// -- with WinPartition the PARTITION BY attributes (empty = one partition) and WinOrder
	// the ordering the numbering follows. Col holds the call as written, for the header.
	Window       string
	WinPartition []string
	WinOrder     []OrderTerm

	// AggFilter is a bare aggregate's `FILTER (WHERE ...)` condition (see AggCall.Filter).
	// An aggregate inside an expression carries its own filter in Aggs instead.
	AggFilter string
	// AggArgExpr marks a bare aggregate's Col as an argument expression (see AggCall.ArgExpr).
	AggArgExpr bool
	// AggParam is a bare PERCENTILE's fraction (see AggCall.Param).
	AggParam float64

	// Aggs are the aggregate calls lifted out of Expr, in source order. Expr refers to
	// each as __agg_0, __agg_1, ... so `2 * COUNT(*)` runs one COUNT per group and
	// evaluates the arithmetic over its result. Empty for a bare aggregate (Agg is set
	// instead) and for a per-row expression.
	Aggs []AggCall

	// fromOrderBy marks a copy of an ORDER BY term, so a validation error can name the
	// clause the reader wrote rather than reporting every term as a SELECT column. It is
	// set only by the join validator, never by the parser.
	fromOrderBy bool

	// Bucket marks a time_bucket(Col, 'width') expression -- a non-aggregate
	// grouping column that floors the epoch-seconds attribute Col to BucketWidth
	// (see parseBucketWidth). It groups a time axis into fixed-width buckets.
	Bucket      bool
	BucketWidth int64 // seconds; >0 when Bucket
	// BucketExpr marks Col of a time_bucket item as an EXPRESSION rather than an attribute:
	// time_bucket(recordTime(CompletionDate, EnteredCurrentStatus), '1d').
	BucketExpr bool
}

// aggCountDistinct is the internal Func name for COUNT(DISTINCT attr). It is not spellable
// as a bare function, so it cannot collide with a user-written call.
const aggCountDistinct = "COUNT DISTINCT"

// AggCall is one aggregate function call: COUNT/SUM/AVG/MIN/MAX over an attribute, or
// COUNT over "*". Filter, when set, is a conditional aggregate -- `FILTER (WHERE ...)`, or
// the `SUM(CASE WHEN ... THEN 1 ELSE 0 END)` spelling lowered onto it -- restricting THIS
// aggregate to the rows of its group where the expression holds.
type AggCall struct {
	Func   string
	Arg    string
	Filter string
	// ArgExpr marks Arg as a ClassAd EXPRESSION (`SUM(RemoteWallClockTime * RequestCpus)`)
	// rather than an attribute name. The server evaluates it per row (db.AggSpec.Expr).
	ArgExpr bool
	// Param is the constant second argument of PERCENTILE / APPROX_PERCENTILE: the fraction.
	Param float64
}

// aggTakesParam reports whether the aggregate named up takes a constant second argument.
func aggTakesParam(up string) bool { return up == "PERCENTILE" || up == "APPROX_PERCENTILE" }

// aggPlaceholderPrefix names the attribute an aggregate is bound to when it is lifted out of
// a SELECT expression. Double-underscored so it cannot collide with an ad's own attributes.
const aggPlaceholderPrefix = "__agg_"

// IsAggregate reports whether this item is a bare aggregate call, whose value comes straight
// from the aggregate result vector.
func (it SelectItem) IsAggregate() bool { return it.Agg != "" }

// GroupLevel reports whether the item's value is computed per GROUP rather than per row --
// a bare aggregate, or an expression with aggregates lifted out of it. These are the items
// that may not be mixed with plain columns outside a GROUP BY.
func (it SelectItem) GroupLevel() bool { return it.Agg != "" || len(it.Aggs) > 0 }

// aggCalls returns the aggregates this item needs evaluated, whether it is a bare call or an
// expression over several.
func (it SelectItem) aggCalls() []AggCall {
	if it.Agg != "" {
		return []AggCall{{Func: it.Agg, Arg: it.Col, Filter: it.AggFilter, ArgExpr: it.AggArgExpr, Param: it.AggParam}}
	}
	return it.Aggs
}

// Assignment is one UPDATE ... SET column = expr.
type Assignment struct {
	Col  string
	Expr string // a ClassAd expression (captured verbatim)
}

// OrderTerm is one ORDER BY key: a column or aggregate, ascending unless Desc.
type OrderTerm struct {
	Item SelectItem
	Desc bool
}

// header returns the display header for a select item.
func (it SelectItem) Header() string {
	if it.Alias != "" {
		return it.Alias
	}
	if it.Star {
		return "*"
	}
	if it.Agg != "" {
		h := it.Agg + "(" + it.Col + ")"
		if aggTakesParam(it.Agg) && !isUserAggName(it.Agg) {
			h = it.Agg + "(" + it.Col + ", " + strconv.FormatFloat(it.AggParam, 'g', -1, 64) + ")"
		}
		if it.Agg == aggCountDistinct {
			h = "COUNT(DISTINCT " + it.Col + ")"
		}
		if it.AggFilter != "" {
			h += " FILTER (WHERE " + it.AggFilter + ")"
		}
		return h
	}
	if it.Bucket {
		return "time_bucket(" + it.Col + ", " + strconv.FormatInt(it.BucketWidth, 10) + ")"
	}
	if it.Window != "" {
		return it.windowText()
	}
	return it.Col
}

// Parse parses one statement. Trailing ';' is allowed. It returns a descriptive
// error for empty input, unsupported constructs (subqueries, RIGHT/FULL/NATURAL
// JOIN, ...), and syntax errors.
func Parse(input string) (*Statement, error) {
	toks, err := lex(input)
	if err != nil {
		return nil, err
	}
	if len(toks) == 0 {
		return nil, errEmpty
	}
	p := &parser{toks: toks, src: input}
	stmt, err := p.parseStatement()
	if err != nil {
		// A limit is about the whole statement, and each level it is reported through adds a prefix.
		var limit *LimitError
		if errors.As(err, &limit) {
			return nil, limit
		}
		return nil, err
	}
	if !p.atEnd() {
		// A set operator here is the common case of "trailing tokens", and deserves to say
		// what is missing rather than that something is unexpected.
		if serr := p.rejectSetOps(); serr != nil {
			return nil, serr
		}
		return nil, fmt.Errorf("unexpected %q after statement", p.peek().text)
	}
	return stmt, nil
}

var errEmpty = fmt.Errorf("empty statement")

// --- lexer ---

type tokKind int

const (
	tIdent  tokKind = iota // identifier or keyword (text is as-written)
	tNumber                // numeric literal
	tString                // string literal (text is the unquoted content)
	tOp                    // operator: == = != <> < <= > >= + - * / && || ! .
	tPunct                 // ( ) ,
)

type token struct {
	kind tokKind
	text string
	pos  int // start byte offset in the source
	end  int // end byte offset (exclusive), so src[pos:end] is the raw token
}

func lex(s string) ([]token, error) {
	var toks []token
	i, n := 0, len(s)
	emit := func(kind tokKind, text string, start, end int) {
		toks = append(toks, token{kind: kind, text: text, pos: start, end: end})
	}
	for i < n {
		c := s[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == ';':
			// A single trailing terminator is fine; anything after it is caller error.
			i++
		case c == '\'':
			// Single-quoted string; '' is an escaped quote.
			j := i + 1
			var sb strings.Builder
			for j < n {
				if s[j] == '\'' {
					if j+1 < n && s[j+1] == '\'' {
						sb.WriteByte('\'')
						j += 2
						continue
					}
					break
				}
				sb.WriteByte(s[j])
				j++
			}
			if j >= n {
				return nil, fmt.Errorf("unterminated string literal")
			}
			emit(tString, sb.String(), i, j+1)
			i = j + 1
		case c == '"':
			// Double-quoted: accepted as a string too (ClassAd-native spelling).
			j := i + 1
			for j < n && s[j] != '"' {
				j++
			}
			if j >= n {
				return nil, fmt.Errorf("unterminated string literal")
			}
			emit(tString, s[i+1:j], i, j+1)
			i = j + 1
		case isDigit(c) || (c == '.' && i+1 < n && isDigit(s[i+1])):
			j := i
			for j < n && (isDigit(s[j]) || s[j] == '.' || s[j] == 'e' || s[j] == 'E' ||
				((s[j] == '+' || s[j] == '-') && j > i && (s[j-1] == 'e' || s[j-1] == 'E'))) {
				j++
			}
			emit(tNumber, s[i:j], i, j)
			i = j
		case isIdentStart(c):
			j := i
			for j < n && isIdentPart(s[j]) {
				j++
			}
			emit(tIdent, s[i:j], i, j)
			i = j
		case c == '(' || c == ')' || c == ',':
			emit(tPunct, string(c), i, i+1)
			i++
		default:
			// ClassAd is-identical / is-not-identical (three chars) first.
			if i+2 < n {
				three := s[i : i+3]
				if three == "=?=" || three == "=!=" {
					emit(tOp, three, i, i+3)
					i += 3
					continue
				}
			}
			two := ""
			if i+1 < n {
				two = s[i : i+2]
			}
			switch two {
			case "==", "!=", "<>", "<=", ">=", "&&", "||":
				emit(tOp, two, i, i+2)
				i += 2
				continue
			}
			// Any remaining operator/punctuation byte is a single-char op. This is
			// deliberately permissive: WHERE and SET right-hand sides are captured
			// verbatim from the source and handed to the ClassAd engine, so the
			// lexer only needs to tokenize the surrounding statement without
			// choking on the full ClassAd operator set (? : % & | ^ ~ etc.).
			emit(tOp, string(c), i, i+1)
			i++
		}
	}
	return toks, nil
}

func isDigit(c byte) bool      { return c >= '0' && c <= '9' }
func isIdentStart(c byte) bool { return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }
func isIdentPart(c byte) bool  { return isIdentStart(c) || isDigit(c) }

// --- parser ---

type parser struct {
	toks []token
	pos  int
	src  string // original source, for verbatim WHERE / SET expression capture
	// inOrderBy marks that the SELECT-item grammar is being reused for an ORDER BY term,
	// where DESC/ASC/LIMIT terminate the term (see atSelectItemEnd).
	inOrderBy bool
	// inSubquery counts the parenthesized subqueries being parsed around the current
	// position. It is what tells every clause terminator that this statement ends at a
	// `)` rather than at the end of the input; see atSubqueryClose.
	inSubquery int
	// inWhere counts the WHERE clauses being captured around the current position. A
	// scalar subquery is recognised only inside one; elsewhere it is refused.
	inWhere int
	// scalarSubs collects the scalar subqueries found while capturing the clause, in
	// source order. parseWhereClause drains it after every conjunct, so it never outlives
	// one clause.
	scalarSubs []Subquery
	// scalarSeq names the next scalar subquery's placeholder. It is a counter of its own
	// rather than len(scalarSubs), which is reset by each conjunct's drain -- two scalars
	// in one clause would then both be called __sub_0, and the first value substituted
	// would answer for both.
	scalarSeq int
	// nesting counts the expressions and subqueries open around the current position; see
	// maxNesting.
	nesting int
	// caseBytes is how much ClassAd text the statement's CASE expressions come to, one nested in
	// another counted as part of it; see maxCaseBytes.
	caseBytes int
	// renameBytes is how much renaming derived tables' columns has added to the statement; see
	// maxRenameBytes.
	renameBytes int
}

// Bounds on what one statement may cost to parse. The daemon parses statements that arrive over
// Flight SQL, and neither running out of stack nor running out of memory can be recovered from, so
// each must be a refusal, a *LimitError. They are far past anything written by hand or by a query
// builder. A stored schedule is parsed again before each run, so lowering one can stop a schedule.
const (
	// maxNesting is how deeply expressions (a CASE arm, an aggregate's argument) and subqueries may
	// nest: the parser recurses once or more per level. An else-if chain written as CASEs nests
	// once per branch.
	maxNesting = 500
	// maxCaseBytes is how much ClassAd text a statement's CASE expressions may translate to.
	// `CASE x WHEN a ... WHEN b ...` repeats x for every WHEN, so a CASE inside x is repeated too,
	// and nesting them multiplies the text: the depth bound alone would not contain it.
	maxCaseBytes = 1 << 20
	// maxRenameBytes is how much a statement may grow by when a derived table is merged into it:
	// `(SELECT <long name> AS a FROM t) d` puts the long name wherever the statement says a.
	maxRenameBytes = 1 << 20
)

// LimitError refuses a statement that would cost too much to parse. It is SQL, so a caller with a
// second reading to fall back on should report this instead.
type LimitError struct{ msg string }

func (e *LimitError) Error() string { return e.msg }

func limitf(format string, args ...any) error { return &LimitError{fmt.Sprintf(format, args...)} }

// enter opens one level of nesting, refusing one past maxNesting. The caller defers leave.
func (p *parser) enter() error {
	if p.nesting++; p.nesting > maxNesting {
		return limitf("the statement nests expressions or subqueries more than %d deep", maxNesting)
	}
	return nil
}

func (p *parser) leave() { p.nesting-- }

func (p *parser) atEnd() bool { return p.pos >= len(p.toks) }

func (p *parser) peek() token {
	if p.atEnd() {
		return token{kind: tIdent}
	}
	return p.toks[p.pos]
}

func (p *parser) next() token {
	t := p.peek()
	p.pos++
	return t
}

// isKeyword reports whether the next token is the given keyword (case-insensitive).
func (p *parser) isKeyword(kw string) bool {
	t := p.peek()
	return t.kind == tIdent && strings.EqualFold(t.text, kw)
}

// takeKeyword consumes the next token if it is kw; returns whether it did.
func (p *parser) takeKeyword(kw string) bool {
	if p.isKeyword(kw) {
		p.pos++
		return true
	}
	return false
}

// expectKeyword consumes kw or errors.
func (p *parser) expectKeyword(kw string) error {
	if !p.takeKeyword(kw) {
		return fmt.Errorf("expected %s, got %q", kw, p.peek().text)
	}
	return nil
}

// expectPunct consumes the given punctuation or errors.
func (p *parser) expectPunct(s string) error {
	t := p.peek()
	if t.kind == tPunct && t.text == s {
		p.pos++
		return nil
	}
	return fmt.Errorf("expected %q, got %q", s, t.text)
}

func (p *parser) atPunct(s string) bool {
	t := p.peek()
	return t.kind == tPunct && t.text == s
}

func (p *parser) parseStatement() (*Statement, error) {
	switch {
	case p.takeKeyword("EXPLAIN"):
		return p.parseExplain()
	case p.takeKeyword("SELECT"):
		return p.parseSelectWithSetOps()
	case p.takeKeyword("INSERT"):
		return p.parseInsert()
	case p.takeKeyword("UPDATE"):
		return p.parseUpdate()
	case p.takeKeyword("DELETE"):
		return p.parseDelete()
	case p.takeKeyword("CREATE"):
		return p.parseCreate()
	case p.takeKeyword("ALTER"):
		return p.parseAlter()
	case p.takeKeyword("GRANT"):
		return p.parseGrant("grant")
	case p.takeKeyword("REVOKE"):
		return p.parseGrant("revoke")
	case p.isKeyword("SET") || p.isKeyword("RESET"):
		return p.parseRole()
	case p.takeKeyword("DROP"):
		return p.parseDrop()
	case p.takeKeyword("MATCH"):
		return p.parseMatch()
	case p.takeKeyword("WATCH"):
		return p.parseWatch()
	case p.takeKeyword("ADOPT"):
		if !p.takeKeyword("SCHEDULES") {
			return nil, fmt.Errorf("expected SCHEDULES after ADOPT")
		}
		return &Statement{Kind: StmtAdoptSchedules, Schedule: &ScheduleSpec{}}, nil
	case p.takeKeyword("BEGIN"), p.takeKeyword("START"):
		return p.parseTransaction(StmtBegin)
	case p.takeKeyword("COMMIT"), p.takeKeyword("END"):
		return p.parseTransaction(StmtCommit)
	case p.takeKeyword("ROLLBACK"), p.takeKeyword("ABORT"):
		return p.parseTransaction(StmtRollback)
	case p.isKeyword("WITH"):
		// Named separately from the list below: WITH is a construct this language does not
		// have, not a word the reader mistyped, and the two deserve different answers.
		return nil, fmt.Errorf("a common table expression (WITH ... AS (SELECT ...)) is not " +
			"supported; write the inner statement directly in the query that uses it, or, when " +
			"it groups or is used more than once, define it as a materialized view and select " +
			"from that")
	default:
		return nil, fmt.Errorf("unsupported statement %q (expected SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, GRANT, REVOKE, MATCH, WATCH, BEGIN, COMMIT, or ROLLBACK)", p.peek().text)
	}
}

// parseExplain parses EXPLAIN [ANALYZE] <statement>. Plain EXPLAIN reports the plan without
// running; EXPLAIN ANALYZE runs the statement and reports where the time and work went. Only a
// SELECT is meaningfully explainable today; other kinds are parsed and rejected in the executor
// with a clear message.
func (p *parser) parseExplain() (*Statement, error) {
	analyze := p.takeKeyword("ANALYZE")
	// Refused before parsing it, so a run of EXPLAINs is not recursed into.
	if p.isKeyword("EXPLAIN") {
		return nil, fmt.Errorf("EXPLAIN cannot wrap another EXPLAIN")
	}
	inner, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	return &Statement{Kind: StmtExplain, Analyze: analyze, Inner: inner}, nil
}

// parseTransaction parses a transaction-control statement. The noise words SQL allows
// after the verb -- BEGIN TRANSACTION, COMMIT WORK, ROLLBACK TRANSACTION -- are accepted
// and ignored, so statements copied from another dialect parse. Savepoints are not
// supported: the store has no nested-transaction concept to map them onto.
func (p *parser) parseTransaction(kind StmtKind) (*Statement, error) {
	p.takeKeyword("TRANSACTION")
	p.takeKeyword("WORK")
	return &Statement{Kind: kind}, nil
}

// parseWatch parses:
//
//	WATCH {* | <attr>[, <attr>...]} FROM <table>
//	     [WHERE <constraint>] [SINCE {NOW | BEGINNING}] [LIMIT <n>]
//
// It streams live changes to the table, projecting the named attributes and filtering
// upserts by the WHERE constraint (deletes are always shown). SINCE BEGINNING first
// replays the current contents; the default (NOW) shows only changes from now on.
func (p *parser) parseWatch() (*Statement, error) {
	st := &Statement{Kind: StmtWatch, Since: "now"}
	for { // projection list (mirrors SELECT)
		it, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		if it.GroupLevel() {
			return nil, fmt.Errorf("WATCH does not support aggregates")
		}
		st.Items = append(st.Items, it)
		if !p.atPunct(",") {
			break
		}
		p.pos++ // consume comma
	}
	if len(st.Items) > 1 {
		for _, it := range st.Items {
			if it.Star {
				return nil, fmt.Errorf("`*` cannot be combined with other columns")
			}
		}
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st.Table = table
	if p.takeKeyword("WHERE") {
		where, raw, err := p.parseWhere()
		if err != nil {
			return nil, err
		}
		st.Where = where
		st.WhereRaw = raw
	}
	if p.takeKeyword("SINCE") {
		switch {
		case p.takeKeyword("NOW"):
			st.Since = "now"
		case p.takeKeyword("BEGINNING"):
			st.Since = "beginning"
		default:
			return nil, fmt.Errorf("SINCE expects NOW or BEGINNING, got %q", p.peek().text)
		}
	}
	if p.takeKeyword("LIMIT") {
		t := p.next()
		if t.kind != tNumber {
			return nil, fmt.Errorf("LIMIT expects a number, got %q", t.text)
		}
		var lim int
		if _, err := fmt.Sscanf(t.text, "%d", &lim); err != nil || lim < 0 {
			return nil, fmt.Errorf("invalid LIMIT %q", t.text)
		}
		st.Limit = lim
	}
	return st, nil
}

// parseCreate parses CREATE TABLE <name> or
// CREATE [VALUE|CATEGORICAL|TEXT|FULLTEXT] INDEX ON <table> (<attr>, ... | *).
func (p *parser) parseCreate() (*Statement, error) {
	if p.takeKeyword("POLICY") {
		return p.parsePolicy("create")
	}
	if p.takeKeyword("SCHEDULE") {
		return p.parseCreateSchedule()
	}
	if p.takeKeyword("MATERIALIZED") {
		if err := p.expectKeyword("VIEW"); err != nil {
			return nil, fmt.Errorf("expected VIEW after MATERIALIZED")
		}
		name, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		maxSeries := 0 // 0 => the server's default cardinality
		if p.takeKeyword("MAXSERIES") {
			t := p.next()
			if t.kind != tNumber {
				return nil, fmt.Errorf("MAXSERIES expects a number, got %q", t.text)
			}
			if _, err := fmt.Sscanf(t.text, "%d", &maxSeries); err != nil || maxSeries <= 0 {
				return nil, fmt.Errorf("invalid MAXSERIES %q", t.text)
			}
		}
		if err := p.expectKeyword("AS"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("SELECT"); err != nil {
			return nil, fmt.Errorf("a materialized view must be defined by a SELECT")
		}
		sel, err := p.parseSelect() // reuses GROUP BY / aggregate / alias parsing
		if err != nil {
			return nil, err
		}
		grace, retention, err := p.parseViewOptions()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: StmtCreateView, ViewName: name, ViewSelect: sel, ViewMaxSeries: maxSeries,
			ViewGrace: grace, ViewRetention: retention}, nil
	}
	if p.takeKeyword("TABLE") {
		name, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		// Optional MEMORY: create the table as RAM-only (non-persistent).
		inMemory := p.takeKeyword("MEMORY")
		// Optional PRIMARY KEY (a, b): the columns a row's storage key is derived from.
		// Declaring it is what lets INSERT ... SELECT give derived rows a key, and what
		// makes re-running one replace its own previous rows rather than duplicate them.
		var pk []string
		if p.takeKeyword("PRIMARY") {
			if err := p.expectKeyword("KEY"); err != nil {
				return nil, fmt.Errorf("expected KEY after PRIMARY")
			}
			if err := p.expectPunct("("); err != nil {
				return nil, fmt.Errorf("PRIMARY KEY requires a column list: %w", err)
			}
			if pk, err = p.parseIdentList(); err != nil {
				return nil, err
			}
			if len(pk) == 0 {
				return nil, fmt.Errorf("PRIMARY KEY requires at least one column")
			}
		}
		return &Statement{Kind: StmtCreateTable, Table: name, InMemory: inMemory, PrimaryKey: pk}, nil
	}
	// Optional index kind before INDEX; default value.
	kind := "value"
	switch {
	case p.takeKeyword("VALUE"):
		kind = "value"
	case p.takeKeyword("CATEGORICAL"):
		kind = "categorical"
	case p.takeKeyword("TEXT"), p.takeKeyword("FULLTEXT"):
		kind = "text"
	}
	if err := p.expectKeyword("INDEX"); err != nil {
		return nil, fmt.Errorf("expected TABLE or [VALUE|CATEGORICAL|TEXT] INDEX after CREATE")
	}
	if kind == "text" {
		table, cols, err := p.parseTextIndexTarget()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: StmtCreateIndex, Table: table, IndexKind: kind, Columns: cols}, nil
	}
	table, cols, err := p.parseIndexTarget()
	if err != nil {
		return nil, err
	}
	return &Statement{Kind: StmtCreateIndex, Table: table, IndexKind: kind, Columns: cols}, nil
}

// parseViewOptions parses an optional continuous-aggregate options clause after a
// materialized view's SELECT: WITH (grace = '<dur>', retention = '<dur>'). Durations use the
// time_bucket width syntax ('30s', '5m', '1h', '1d', ...). Both keys are optional and each
// defaults to 0 (grace 0 = seal at the window's close; retention 0 = keep all history).
func (p *parser) parseViewOptions() (grace, retention int64, err error) {
	if !p.takeKeyword("WITH") {
		return 0, 0, nil
	}
	if err = p.expectPunct("("); err != nil {
		return 0, 0, err
	}
	for {
		key, kerr := p.parseIdent()
		if kerr != nil {
			return 0, 0, kerr
		}
		if t := p.peek(); !(t.kind == tOp && t.text == "=") {
			return 0, 0, fmt.Errorf("expected `=` after %q in WITH (...)", key)
		}
		p.pos++ // consume '='
		val, verr := p.parseStringLiteral()
		if verr != nil {
			return 0, 0, verr
		}
		secs, derr := parseBucketWidth(val)
		if derr != nil {
			return 0, 0, fmt.Errorf("invalid %s duration %q: %w", key, val, derr)
		}
		switch strings.ToLower(key) {
		case "grace":
			grace = secs
		case "retention":
			retention = secs
		default:
			return 0, 0, fmt.Errorf("unknown view option %q (expected grace or retention)", key)
		}
		if p.atPunct(",") {
			p.pos++
			continue
		}
		break
	}
	if err = p.expectPunct(")"); err != nil {
		return 0, 0, err
	}
	return grace, retention, nil
}

// parseDrop parses DROP TABLE <name> or DROP INDEX ON <table> (<attr>, ...).
// parseAlter parses ALTER TABLE <t> ADD PRIMARY KEY (a, b) and
// ALTER TABLE <t> DROP PRIMARY KEY.
//
// ADD and DROP rather than a single "SET", because that is how SQL spells it and because
// the asymmetry is useful here: ADD refuses to overwrite a declaration that already exists,
// so changing one is DROP then ADD -- two statements, which is the point. A table's key
// decides which writes are the same row, and replacing it in one step is the kind of change
// that should not be a typo away from a declaration that was already right.
func (p *parser) parseAlter() (*Statement, error) {
	if p.takeKeyword("POLICY") {
		return p.parsePolicy("alter")
	}
	if err := p.expectKeyword("TABLE"); err != nil {
		return nil, fmt.Errorf("expected TABLE after ALTER")
	}
	name, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st := &Statement{Kind: StmtAlterTable, Table: name}
	switch {
	case p.takeKeyword("OWNER"):
		return p.parseAlterOwner(name)
	case p.isKeyword("ENABLE") || p.isKeyword("DISABLE") || p.isKeyword("FORCE") || p.isKeyword("NO"):
		return p.parseAlterRLS(name)
	case p.takeKeyword("ADD"):
		if err := p.expectPrimaryKey(); err != nil {
			return nil, err
		}
		if err := p.expectPunct("("); err != nil {
			return nil, fmt.Errorf("ADD PRIMARY KEY requires a column list: %w", err)
		}
		cols, err := p.parseIdentList()
		if err != nil {
			return nil, err
		}
		if len(cols) == 0 {
			return nil, fmt.Errorf("ADD PRIMARY KEY requires at least one column")
		}
		st.AlterAction, st.PrimaryKey = "add-primary-key", cols
		return st, nil
	case p.takeKeyword("DROP"):
		if err := p.expectPrimaryKey(); err != nil {
			return nil, err
		}
		st.AlterAction = "drop-primary-key"
		return st, nil
	}
	return nil, fmt.Errorf("ALTER TABLE supports ADD PRIMARY KEY (...), DROP PRIMARY KEY and OWNER TO")
}

// expectPrimaryKey consumes the two words PRIMARY KEY.
func (p *parser) expectPrimaryKey() error {
	if !p.takeKeyword("PRIMARY") {
		return fmt.Errorf("expected PRIMARY KEY")
	}
	if err := p.expectKeyword("KEY"); err != nil {
		return fmt.Errorf("expected KEY after PRIMARY")
	}
	return nil
}

func (p *parser) parseDrop() (*Statement, error) {
	if p.takeKeyword("POLICY") {
		return p.parsePolicy("drop")
	}
	if p.takeKeyword("SCHEDULE") {
		return p.parseDropSchedule()
	}
	if p.takeKeyword("MATERIALIZED") {
		if err := p.expectKeyword("VIEW"); err != nil {
			return nil, fmt.Errorf("expected VIEW after MATERIALIZED")
		}
		name, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: StmtDropView, ViewName: name}, nil
	}
	if p.takeKeyword("TABLE") {
		name, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: StmtDropTable, Table: name}, nil
	}
	if p.takeKeyword("TEXT") || p.takeKeyword("FULLTEXT") {
		if err := p.expectKeyword("INDEX"); err != nil {
			return nil, fmt.Errorf("expected INDEX after DROP TEXT")
		}
		table, cols, err := p.parseTextIndexTarget()
		if err != nil {
			return nil, err
		}
		return &Statement{Kind: StmtDropIndex, Table: table, IndexKind: "text", Columns: cols}, nil
	}
	if err := p.expectKeyword("INDEX"); err != nil {
		return nil, fmt.Errorf("expected TABLE or INDEX after DROP")
	}
	table, cols, err := p.parseIndexTarget()
	if err != nil {
		return nil, err
	}
	return &Statement{Kind: StmtDropIndex, Table: table, Columns: cols}, nil
}

// parseIndexTarget parses "ON <table> (<attr>, ...)".
func (p *parser) parseIndexTarget() (table string, cols []string, err error) {
	if err = p.expectKeyword("ON"); err != nil {
		return "", nil, err
	}
	if table, err = p.parseIdent(); err != nil {
		return "", nil, err
	}
	if err = p.expectPunct("("); err != nil {
		return "", nil, err
	}
	if cols, err = p.parseIdentList(); err != nil {
		return "", nil, err
	}
	return table, cols, nil
}

// parseTextIndexTarget parses "ON <table> (<attr>, ...)" or "ON <table> (*)", the target of a
// text index: the attributes searched together, or every string attribute.
func (p *parser) parseTextIndexTarget() (table string, cols []string, err error) {
	if err = p.expectKeyword("ON"); err != nil {
		return "", nil, err
	}
	if table, err = p.parseIdent(); err != nil {
		return "", nil, err
	}
	if err = p.expectPunct("("); err != nil {
		return "", nil, err
	}
	if t := p.peek(); t.kind == tOp && t.text == "*" {
		p.pos++
		if err = p.expectPunct(")"); err != nil {
			return "", nil, err
		}
		return table, []string{"*"}, nil
	}
	if cols, err = p.parseIdentList(); err != nil {
		return "", nil, err
	}
	return table, cols, nil
}

// parseMatch parses MATCH <requestTable> TO <resourceTable>
// [WHERE <request-filter>] [WHERE TARGET <resource-filter>] [LIMIT k], and the
// single-request form MATCH KEY '<key>' IN <requestTable> TO <resourceTable> ...
func (p *parser) parseMatch() (*Statement, error) {
	st := &Statement{Kind: StmtMatch, Limit: 1}
	if p.takeKeyword("KEY") {
		key, err := p.parseStringLiteral()
		if err != nil {
			return nil, err
		}
		st.Key = key
		if err := p.expectKeyword("IN"); err != nil {
			return nil, err
		}
	}
	req, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st.Table = req
	if err := p.expectKeyword("TO"); err != nil {
		return nil, err
	}
	res, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st.MatchResource = res
	// Optional USING (attrs): significant attributes for autoclustering.
	if p.takeKeyword("USING") {
		if err := p.expectPunct("("); err != nil {
			return nil, err
		}
		cols, err := p.parseIdentList()
		if err != nil {
			return nil, err
		}
		st.MatchUsing = cols
	}
	// NOPREEMPT: only match resources that are not already claimed by a job.
	if p.takeKeyword("NOPREEMPT") {
		st.NoPreempt = true
	}
	// Zero, one, or two WHERE clauses: bare = request-side, WHERE TARGET =
	// resource-side (pushed down).
	for p.takeKeyword("WHERE") {
		if p.takeKeyword("TARGET") {
			expr, raw, err := p.captureExpr(matchExprStop(p), nil)
			if err != nil {
				return nil, err
			}
			st.TargetWhere = expr
			st.TargetWhereRaw = raw
		} else {
			expr, raw, err := p.captureExpr(matchExprStop(p), nil)
			if err != nil {
				return nil, err
			}
			st.Where = expr
			st.WhereRaw = raw
		}
	}
	if p.takeKeyword("LIMIT") {
		lim, err := p.parseLimitValue()
		if err != nil {
			return nil, err
		}
		st.Limit = lim
	}
	return st, nil
}

// matchExprStop stops a captured MATCH filter at the next WHERE/LIMIT or end.
func matchExprStop(p *parser) func() bool {
	return func() bool {
		return p.atEnd() || p.isKeyword("WHERE") || p.isKeyword("LIMIT")
	}
}

// parseStringLiteral consumes a string literal, returning its content.
func (p *parser) parseStringLiteral() (string, error) {
	t := p.peek()
	if t.kind != tString {
		return "", fmt.Errorf("expected a quoted string, got %q", t.text)
	}
	p.pos++
	return t.text, nil
}

// parseLimitValue parses a non-negative integer LIMIT value.
func (p *parser) parseLimitValue() (int, error) {
	t := p.next()
	if t.kind != tNumber {
		return 0, fmt.Errorf("LIMIT expects a number, got %q", t.text)
	}
	var lim int
	if _, err := fmt.Sscanf(t.text, "%d", &lim); err != nil || lim < 0 {
		return 0, fmt.Errorf("invalid LIMIT %q", t.text)
	}
	return lim, nil
}

func (p *parser) parseSelect() (*Statement, error) {
	st := &Statement{Kind: StmtSelect}
	if p.takeKeyword("DISTINCT") {
		st.Distinct = true
	}
	// Projection list.
	for {
		it, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		st.Items = append(st.Items, it)
		if !p.atPunct(",") {
			break
		}
		p.pos++ // consume comma
	}
	if len(st.Items) > 1 {
		for _, it := range st.Items {
			if it.Star {
				return nil, fmt.Errorf("`*` cannot be combined with other columns")
			}
		}
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	from, err := p.parseTableRef(st)
	if err != nil {
		return nil, err
	}
	st.Table = from.Table
	st.From = []TableRef{from}
	if err := p.parseJoins(st); err != nil {
		return nil, err
	}
	if err := validateJoinTables(st); err != nil {
		return nil, err
	}
	if p.takeKeyword("WHERE") {
		w, werr := p.parseWhereClause(p.whereEnd())
		if werr != nil {
			return nil, werr
		}
		st.Where = w.expr()
		// The dialect lowering is handed only the conjuncts that STAYED: a lifted
		// subquery is not part of the predicate any more, and asking a dialect to lower
		// text that is no longer in the clause would lower it twice.
		st.WhereRaw = w.rawExpr()
		st.Subqueries = w.subs
	}
	if p.takeKeyword("GROUP") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		cols, err := p.parseGroupCols()
		if err != nil {
			return nil, err
		}
		st.GroupBy = cols
		resolveGroupAliases(st)
	}
	if p.takeKeyword("HAVING") {
		having, aggs, _, err := p.captureSelectExpr(func() bool {
			return p.atEnd() || p.isKeyword("QUALIFY") || p.isKeyword("ORDER") ||
				p.isKeyword("LIMIT") || p.atSetOp()
		})
		if err != nil {
			return nil, fmt.Errorf("HAVING: %w", err)
		}
		st.Having, st.HavingAggs = having, aggs
	}
	if p.takeKeyword("QUALIFY") {
		qual, err := p.captureRawExpr(func() bool {
			return p.atEnd() || p.isKeyword("ORDER") || p.isKeyword("LIMIT") || p.atSetOp()
		})
		if err != nil {
			return nil, fmt.Errorf("QUALIFY: %w", err)
		}
		st.Qualify = qual
	}
	// Validate the projection against the (now known) GROUP BY and HAVING.
	if err := validateSelect(st); err != nil {
		return nil, err
	}
	if p.takeKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		terms, err := p.parseOrderBy()
		if err != nil {
			return nil, err
		}
		st.OrderBy = terms
	}
	if p.takeKeyword("LIMIT") {
		t := p.next()
		if t.kind != tNumber {
			return nil, fmt.Errorf("LIMIT expects a number, got %q", t.text)
		}
		var lim int
		if _, err := fmt.Sscanf(t.text, "%d", &lim); err != nil || lim < 0 {
			return nil, fmt.Errorf("invalid LIMIT %q", t.text)
		}
		st.Limit = lim
	}
	// Last, because flattening rewrites every clause that can name a derived column and so
	// needs them all parsed. After this the statement holds no derived table at all.
	if err := flattenDerivedTables(st, &p.renameBytes); err != nil {
		return nil, err
	}
	return st, nil
}

func (p *parser) parseSelectItem() (SelectItem, error) {
	it, err := p.parseSelectItemInner()
	if err != nil {
		return it, err
	}
	// A projected item is captured as a whole expression, so by the time an IN after it is
	// reached its left operand has been written through verbatim and can no longer be moved
	// inside a call -- the reason translateSQL refuses IN everywhere but a WHERE conjunct.
	// Caught here so the error names the spelling that works, rather than surfacing as
	// "expected FROM" and pointing at the wrong thing.
	if p.isKeyword("IN") || (p.isKeyword("NOT") && p.peekAheadKeyword(1, "IN")) {
		return it, fmt.Errorf("IN is only supported as a whole conjunct of a WHERE clause; " +
			"in a projection write ClassAd's membership function, e.g. " +
			"`member(x, {a, b})`")
	}
	return it, nil
}

func (p *parser) parseSelectItemInner() (SelectItem, error) {
	// "*"
	if t := p.peek(); t.kind == tOp && t.text == "*" {
		p.pos++
		return SelectItem{Star: true}, nil
	}
	// "alias.*" -- one side of a join, whole. Col carries the alias; it is caught here
	// because the expression path below would capture the text `j.*` and hand the ClassAd
	// parser something it cannot read.
	if t := p.peek(); t.kind == tIdent && p.peekAheadOp(1, ".") && p.peekAheadOp(2, "*") {
		p.pos += 3
		it := SelectItem{Star: true, Col: t.text}
		it.Alias = p.parseOptionalAlias()
		return it, nil
	}
	t := p.peek()
	if t.kind != tIdent {
		// A leading non-identifier (e.g. "(a - b)", "-x", a literal) begins a general
		// expression rather than a column/aggregate; capture and evaluate it per row.
		return p.parseSelectExpr()
	}
	// A ranking window function: IDENT '(' ')' OVER '(' ... ')'
	if isWindowName(strings.ToUpper(t.text)) && p.peekAheadPunct(1, "(") {
		return p.parseWindowItem()
	}
	// Aggregate?  IDENT '(' ... ')'
	if agg := strings.ToUpper(t.text); isAggName(agg) && p.peekAheadPunct(1, "(") {
		save := p.pos
		call, err := p.parseAggCall()
		if err != nil {
			return SelectItem{}, err
		}
		// A BARE aggregate ends the item here. An OPERATOR after it -- `SUM(Cpus) /
		// COUNT(*)`, `MAX(m) - MIN(m)`, `COUNT(*) > 3 ? ...` -- means the call is only the
		// first leaf of an expression, so rewind and parse the whole item as one (lifting
		// every aggregate out of it). Testing for an operator rather than for a terminator
		// keeps ORDER BY working: `SUM(Cpus) DESC` ends at the identifier DESC.
		if p.aggCallContinues() {
			p.pos = save
			return p.parseSelectExpr()
		}
		it := SelectItem{Agg: call.Func, Col: call.Arg, AggFilter: call.Filter, AggArgExpr: call.ArgExpr, AggParam: call.Param}
		it.Alias = p.parseOptionalAlias()
		return it, nil
	}
	// CASE ... END is an expression, not a column: route it to the expression path (a lone
	// identifier would otherwise be taken as a column name and stop at WHEN).
	if p.isKeyword("CASE") {
		return p.parseSelectExpr()
	}
	// time_bucket(attr, 'width') grouping expression.
	if strings.EqualFold(t.text, "time_bucket") && p.peekAheadPunct(1, "(") {
		attr, secs, isExpr, err := p.parseBucketCall()
		if err != nil {
			return SelectItem{}, err
		}
		it := SelectItem{Bucket: true, Col: attr, BucketWidth: secs, BucketExpr: isExpr}
		it.Alias = p.parseOptionalAlias()
		return it, nil
	}
	// A lone identifier NOT followed by an operator or '(' is a plain column; an identifier
	// followed by an operator (a - b) or '(' (a function call that is not an aggregate/
	// time_bucket, handled above) is a general expression.
	if nt := p.peekAt(1); nt.kind == tOp || (nt.kind == tPunct && nt.text == "(") {
		return p.parseSelectExpr()
	}
	p.pos++
	it := SelectItem{Col: t.text}
	it.Alias = p.parseOptionalAlias()
	return it, nil
}

// parseSelectExpr captures a general ClassAd expression SELECT item (up to a top-level
// comma, FROM, or AS). Aggregate calls inside it are lifted out (see captureSelectExpr), so
// `2 * COUNT(*)` becomes the expression `2 * __agg_0` over one COUNT aggregate. Without any,
// the expression is evaluated per row as before. An alias needs the explicit AS form, since a
// trailing bare identifier would be ambiguous with the expression itself.
func (p *parser) parseSelectExpr() (SelectItem, error) {
	expr, aggs, raw, err := p.captureSelectExpr(p.atSelectItemEnd)
	if err != nil {
		return SelectItem{}, err
	}
	it := SelectItem{Expr: expr, Col: raw, Aggs: aggs}
	it.Alias = p.parseOptionalAlias()
	return it, nil
}

// aggCallContinues reports whether the token after a complete aggregate call carries it into
// a larger expression. Only an operator can: `SUM(a) / COUNT(*)`, `MAX(m) - MIN(m)`,
// `COUNT(*) > 3 ? ...`. An identifier (an AS alias, ORDER BY's DESC, FROM, LIMIT), a comma,
// or end of input ends the item and leaves a bare aggregate.
func (p *parser) aggCallContinues() bool {
	return !p.atEnd() && p.peek().kind == tOp
}

// atSelectItemEnd reports whether the parser sits at the end of a SELECT item: a comma, FROM,
// AS, or end of input. Anything else continues the current expression.
//
// In an ORDER BY the sort direction terminates the term too, so `ORDER BY 2 * COUNT(*) DESC`
// does not swallow DESC into the expression. That is only safe in ORDER BY context, where
// DESC/ASC are keywords rather than possible attribute names.
func (p *parser) atSelectItemEnd() bool {
	if p.atEnd() {
		return true
	}
	pk := p.peek()
	if p.inOrderBy && (p.isKeyword("DESC") || p.isKeyword("ASC") || p.isKeyword("LIMIT")) {
		return true
	}
	return (pk.kind == tPunct && pk.text == ",") || p.isKeyword("FROM") || p.isKeyword("AS") ||
		p.atSubqueryClose()
}

// captureSelectExpr captures a SELECT expression and lifts every aggregate call out of it,
// returning the expression with each call replaced by a placeholder attribute (__agg_0,
// __agg_1, ... in source order), the lifted calls, and the original source text for the
// column header.
//
// The lifting happens at the token level rather than by rewriting the captured string,
// because `COUNT(*)` is not valid ClassAd syntax: handing the raw text to the ClassAd parser
// would fail before anything could be substituted. Consuming each call whole also keeps its
// parentheses out of the depth counter that decides where the item ends.
func (p *parser) captureSelectExpr(stop func() bool) (expr string, aggs []AggCall, raw string, err error) {
	lift := []AggCall{}
	expr, raw, err = p.captureExpr(stop, &lift)
	if err != nil {
		return "", nil, "", err
	}
	if len(lift) == 0 {
		lift = nil
	}
	return expr, lift, raw, nil
}

// parseAggCall consumes an aggregate call `NAME ( * | ident )` and returns it. The caller has
// already established that the next two tokens are an aggregate name and '('.
func (p *parser) parseAggCall() (AggCall, error) {
	name := strings.ToUpper(p.peek().text)
	p.pos += 2 // name + '('
	// A CASE argument is a conditional aggregate in the portable spelling; it lowers onto a
	// filtered one (see parseCaseAggCall) rather than being refused.
	if p.isKeyword("CASE") {
		return p.parseCaseAggCall(name)
	}
	// COUNT(DISTINCT attr): the number of distinct defined values, rather than of rows.
	distinct := false
	if p.takeKeyword("DISTINCT") {
		if name != "COUNT" {
			return AggCall{}, fmt.Errorf("DISTINCT is only supported for COUNT, not %s", name)
		}
		distinct = true
	}
	var arg string
	argStart := p.pos
	// The argument ends at the call's closing parenthesis or at a top-level comma: a second
	// argument is either a percentile's fraction or a mistake, and either way is not part of
	// the first.
	argEnd := func() bool { return p.atPunct(")") || p.atPunct(",") }
	name1 := false // the argument began as a bare (possibly dotted) name
	if pk := p.peek(); pk.kind == tOp && pk.text == "*" {
		arg = "*"
		p.pos++
	} else if col, err := p.parseIdent(); err == nil {
		arg, name1 = col, true
		// A qualified name -- SUM(h.Cpus) -- is one argument, not an expression: in a join
		// an attribute has to say which table it comes from, so the dotted form is the only
		// way to name one. It stays a single dotted string, and validateAggArgs refuses it
		// outside a join, where the store aggregates over a bare attribute name.
		for name1 && p.peek().kind == tOp && p.peek().text == "." {
			p.pos++
			part, perr := p.parseIdent()
			if perr != nil {
				name1 = false // not a dotted name after all; re-read it as an expression
				break
			}
			arg += "." + part
		}
	}
	// Anything but a bare name (or *) is an argument EXPRESSION, which the server evaluates
	// per row: `SUM(RemoteWallClockTime * RequestCpus)`, `SUM(2 * Cpus)`, `SUM(-Cpus)`. It is
	// captured with the same SQL-to-ClassAd translation as a WHERE clause.
	argExpr := false
	// A registered aggregate of the same name takes one argument, as every registered one does.
	takesParam := aggTakesParam(name) && !isUserAggName(name)
	if arg != "*" && (!name1 || !argEnd()) {
		p.pos = argStart
		lift := []AggCall{}
		expr, _, err := p.captureExpr(argEnd, &lift)
		if err != nil {
			return AggCall{}, fmt.Errorf("%s(...): %w", name, err)
		}
		if len(lift) > 0 {
			return AggCall{}, fmt.Errorf("%s(...): an aggregate cannot appear inside another", name)
		}
		if _, perr := vm.Parse(expr); perr != nil {
			return AggCall{}, fmt.Errorf("%s(...): the argument is not a ClassAd expression: %w", name, perr)
		}
		arg, argExpr = expr, true
	}
	var param float64
	if takesParam {
		if err := p.expectPunct(","); err != nil {
			return AggCall{}, fmt.Errorf("%s(x, p) takes a fraction p as its second argument: %w", name, err)
		}
		t := p.peek()
		if t.kind != tNumber {
			return AggCall{}, fmt.Errorf("%s(x, p): p must be a number in [0, 1], not %q", name, t.text)
		}
		f, err := strconv.ParseFloat(t.text, 64)
		if err != nil || f < 0 || f > 1 {
			return AggCall{}, fmt.Errorf("%s(x, p): p must be a number in [0, 1], not %q", name, t.text)
		}
		p.pos++
		param = f
	} else if p.atPunct(",") {
		hint := ""
		switch name {
		case "MEDIAN":
			hint = "; for a percentile use PERCENTILE(x, p)"
		case "APPROX_MEDIAN":
			hint = "; for a percentile use APPROX_PERCENTILE(x, p)"
		}
		fn := name
		if distinct {
			fn = "COUNT(DISTINCT ...)"
		}
		return AggCall{}, fmt.Errorf("%s takes one argument%s", fn, hint)
	}
	if err := p.expectPunct(")"); err != nil {
		return AggCall{}, err
	}
	if arg == "*" && name != "COUNT" {
		return AggCall{}, fmt.Errorf("%s(*) is not valid; %s needs an attribute", name, name)
	}
	if distinct {
		if arg == "*" {
			return AggCall{}, fmt.Errorf("COUNT(DISTINCT *) is not meaningful; name an attribute")
		}
		name = aggCountDistinct
	}
	call := AggCall{Func: name, Arg: arg, ArgExpr: argExpr, Param: param}
	filter, err := p.parseAggFilter(name)
	if err != nil {
		return AggCall{}, err
	}
	call.Filter = filter
	return call, nil
}

// parseAggFilter parses an optional `FILTER (WHERE <expr>)` after an aggregate call, the SQL
// spelling of a conditional aggregate: the aggregate sees only the rows of its group where
// the expression holds. The expression is captured with the same SQL-to-ClassAd translation
// as a WHERE clause, so 'text', AND/OR, IS NULL and CASE all read the same way.
func (p *parser) parseAggFilter(name string) (string, error) {
	if !p.takeKeyword("FILTER") {
		return "", nil
	}
	if err := p.expectPunct("("); err != nil {
		return "", fmt.Errorf("%s(...) FILTER: expected (WHERE ...): %w", name, err)
	}
	if !p.takeKeyword("WHERE") {
		return "", fmt.Errorf("%s(...) FILTER: expected WHERE, got %q", name, p.peek().text)
	}
	expr, err := p.captureRawExpr(func() bool { return p.atEnd() || p.atPunct(")") })
	if err != nil {
		return "", fmt.Errorf("%s(...) FILTER (WHERE ...): %w", name, err)
	}
	if err := p.expectPunct(")"); err != nil {
		return "", fmt.Errorf("%s(...) FILTER (WHERE ...): %w", name, err)
	}
	return expr, nil
}

// parseCaseAggCall lowers the portable conditional-aggregate spelling onto a filtered
// aggregate:
//
//	SUM(CASE WHEN c THEN 1 ELSE 0 END)     ->  COUNT(*) FILTER (WHERE c)
//	SUM(CASE WHEN c THEN Attr ELSE 0 END)  ->  SUM(Attr) FILTER (WHERE c)
//	COUNT(CASE WHEN c THEN Attr END)       ->  COUNT(Attr) FILTER (WHERE c)
//
// Only these shapes lower, because only these are provably the same question: one WHEN arm,
// a THEN that is a bare attribute or the literal 1, and an ELSE that is absent or the
// literal 0 (SUM skips undefined, and adding zero changes nothing). Anything else -- a
// second arm, an arithmetic THEN, a non-zero ELSE -- is reported rather than guessed at,
// since a wrong lowering would return a plausible number.
func (p *parser) parseCaseAggCall(name string) (AggCall, error) {
	expr, aggs, raw, err := p.captureSelectExpr(func() bool { return p.atEnd() || p.atPunct(")") })
	if err != nil {
		return AggCall{}, fmt.Errorf("%s(CASE ...): %w", name, err)
	}
	if err := p.expectPunct(")"); err != nil {
		return AggCall{}, err
	}
	if len(aggs) > 0 {
		return AggCall{}, fmt.Errorf("%s(...): an aggregate cannot appear inside another", name)
	}
	cond, then, els, ok := simpleCaseArms(expr)
	if !ok {
		return AggCall{}, fmt.Errorf("%s(%s) is not a conditional aggregate this store can "+
			"push down; use %s(...) FILTER (WHERE ...)", name, raw, name)
	}
	if els != "" && els != "0" && els != "undefined" {
		return AggCall{}, fmt.Errorf("%s(CASE ...) lowers to a filtered aggregate only with "+
			"ELSE 0 (or no ELSE); got ELSE %s", name, els)
	}
	arg := then
	if then == "1" {
		if name != "SUM" && name != "COUNT" {
			return AggCall{}, fmt.Errorf("%s(CASE WHEN ... THEN 1 ...) is only meaningful for SUM or COUNT", name)
		}
		return AggCall{Func: "COUNT", Arg: "*", Filter: cond}, nil
	}
	if !isBareIdent(arg) {
		return AggCall{}, fmt.Errorf("%s(CASE WHEN ... THEN %s ...): THEN must be an attribute "+
			"or the literal 1; use %s(...) FILTER (WHERE ...) instead", name, then, name)
	}
	return AggCall{Func: name, Arg: arg, Filter: cond}, nil
}

// simpleCaseArms decomposes the single-arm conditional the CASE translation produces --
// `((cond) ? (then) : (else))` -- back into its parts. It works on the TRANSLATED text
// (parseCaseExpr's output shape) rather than re-parsing, so anything with a second arm
// nests another conditional in the else slot and is rejected by the callers' checks.
func simpleCaseArms(expr string) (cond, then, els string, ok bool) {
	s := strings.TrimSpace(expr)
	if !strings.HasPrefix(s, "(") || !strings.HasSuffix(s, ")") {
		return "", "", "", false
	}
	s = strings.TrimSpace(s[1 : len(s)-1])
	cond, rest, ok := splitParen(s, " ? ")
	if !ok {
		return "", "", "", false
	}
	then, els, ok = splitParen(rest, " : ")
	if !ok {
		return "", "", "", false
	}
	return unwrap(cond), unwrap(then), unwrap(els), true
}

// splitParen splits s at the first occurrence of sep that sits outside parentheses.
func splitParen(s, sep string) (before, after string, ok bool) {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && strings.HasPrefix(s[i:], sep) {
			return strings.TrimSpace(s[:i+1]), strings.TrimSpace(s[i+len(sep):]), true
		}
	}
	return "", "", false
}

// unwrap strips one balanced enclosing paren pair.
func unwrap(s string) string {
	s = strings.TrimSpace(s)
	if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
		return s
	}
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i != len(s)-1 {
				return s // the parens do not enclose the whole string
			}
		}
	}
	return strings.TrimSpace(s[1 : len(s)-1])
}

// isBareIdent reports whether s is a single attribute name.
func isBareIdent(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isIdentPart(s[i]) {
			return false
		}
	}
	return !isDigit(s[0])
}

// peekAt returns the token n positions ahead (or a zero token past the end).
func (p *parser) peekAt(n int) token {
	if p.pos+n >= len(p.toks) {
		return token{}
	}
	return p.toks[p.pos+n]
}

// parseBucketCall parses "time_bucket ( <attr or expression> , '<width>' )" starting at the
// time_bucket identifier, returning the attribute name (or the translated expression, with
// isExpr set) and the width in seconds.
func (p *parser) parseBucketCall() (attr string, secs int64, isExpr bool, err error) {
	p.pos += 2 // time_bucket + '('
	start := p.pos
	if t := p.peek(); t.kind == tIdent && p.peekAheadPunct(1, ",") {
		attr, err = p.parseIdent()
		if err != nil {
			return "", 0, false, err
		}
	} else {
		p.pos = start
		lift := []AggCall{}
		attr, _, err = p.captureExpr(func() bool { return p.atPunct(",") }, &lift)
		if err != nil {
			return "", 0, false, fmt.Errorf("time_bucket(...): %w", err)
		}
		if len(lift) > 0 {
			return "", 0, false, fmt.Errorf("time_bucket(...): an aggregate cannot be bucketed")
		}
		if _, perr := vm.Parse(attr); perr != nil {
			return "", 0, false, fmt.Errorf("time_bucket(...): not a ClassAd expression: %w", perr)
		}
		isExpr = true
	}
	if err = p.expectPunct(","); err != nil {
		return "", 0, false, fmt.Errorf("time_bucket(attr, 'width') requires a width argument: %w", err)
	}
	width, err := p.parseStringLiteral()
	if err != nil {
		return "", 0, false, err
	}
	if secs, err = parseBucketWidth(width); err != nil {
		return "", 0, false, err
	}
	if err = p.expectPunct(")"); err != nil {
		return "", 0, false, err
	}
	return attr, secs, isExpr, nil
}

// parseOptionalAlias consumes an optional `AS name` (or bare `name`) alias.
func (p *parser) parseOptionalAlias() string {
	if p.takeKeyword("AS") {
		if t := p.peek(); t.kind == tIdent {
			p.pos++
			return t.text
		}
	}
	return ""
}

func (p *parser) parseInsert() (*Statement, error) {
	st := &Statement{Kind: StmtInsert}
	if err := p.expectKeyword("INTO"); err != nil {
		return nil, err
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st.Table = table

	// The column list is REQUIRED before VALUES (a bare list of literals says nothing
	// about which attribute each one is) and OPTIONAL before SELECT, where the SELECT's
	// own column names serve. So it is parsed when present and its absence is only an
	// error once we know VALUES follows.
	if p.atPunct("(") {
		if err := p.expectPunct("("); err != nil {
			return nil, err
		}
		cols, err := p.parseIdentList()
		if err != nil {
			return nil, err
		}
		st.Columns = cols
	}

	// INSERT ... SELECT: the rows come from a query rather than a literal list.
	if p.takeKeyword("SELECT") {
		sel, err := p.parseSelect()
		if err != nil {
			return nil, err
		}
		st.Source = sel
		if len(st.Columns) > 0 && len(st.Columns) != len(sel.Items) {
			return nil, fmt.Errorf("INSERT names %d columns but the SELECT returns %d",
				len(st.Columns), len(sel.Items))
		}
		return st, nil
	}

	if len(st.Columns) == 0 {
		return nil, fmt.Errorf("INSERT requires a column list")
	}
	if err := p.expectKeyword("VALUES"); err != nil {
		return nil, err
	}
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	vals, err := p.parseValueList()
	if err != nil {
		return nil, err
	}
	st.Values = vals
	if len(st.Columns) != len(st.Values) {
		return nil, fmt.Errorf("INSERT has %d columns but %d values", len(st.Columns), len(st.Values))
	}
	return st, nil
}

func (p *parser) parseUpdate() (*Statement, error) {
	st := &Statement{Kind: StmtUpdate}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st.Table = table
	if err := p.expectKeyword("SET"); err != nil {
		return nil, err
	}
	for {
		col, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		if t := p.peek(); !(t.kind == tOp && (t.text == "=" || t.text == "==")) {
			return nil, fmt.Errorf("expected `=` after %s, got %q", col, t.text)
		}
		p.pos++ // '='
		expr, err := p.captureRawExpr(func() bool {
			return p.atPunct(",") || p.isKeyword("WHERE") || p.atEnd()
		})
		if err != nil {
			return nil, err
		}
		st.Assignments = append(st.Assignments, Assignment{Col: col, Expr: expr})
		if p.atPunct(",") {
			p.pos++
			continue
		}
		break
	}
	if len(st.Assignments) == 0 {
		return nil, fmt.Errorf("UPDATE requires at least one assignment")
	}
	if p.takeKeyword("WHERE") {
		where, raw, err := p.parseWhere()
		if err != nil {
			return nil, err
		}
		st.Where = where
		st.WhereRaw = raw
	}
	return st, nil
}

func (p *parser) parseDelete() (*Statement, error) {
	st := &Statement{Kind: StmtDelete}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	table, err := p.parseIdent()
	if err != nil {
		return nil, err
	}
	st.Table = table
	if p.takeKeyword("WHERE") {
		where, raw, err := p.parseWhere()
		if err != nil {
			return nil, err
		}
		st.Where = where
		st.WhereRaw = raw
	}
	return st, nil
}

// parseWhere captures the WHERE clause (up to end/GROUP/ORDER/LIMIT/SINCE) verbatim as
// a ClassAd expression, so the full ClassAd language is available (==, =?=, =!=,
// undefined, member(), regexp(), ?:, ...). SINCE is a WATCH-only terminator; the other
// statements never use it, so listing it here is harmless for them.
// It also returns the clause's RAW text, before the SQL-spelling translation. The ANSI
// dialect needs that: its whole job is to translate the predicate differently, so it has to
// see what the user typed rather than the ClassAd expression this already produced.
func (p *parser) parseWhere() (string, string, error) {
	w, err := p.parseWhereClause(p.whereEnd())
	if err != nil {
		return "", "", err
	}
	if len(w.subs) > 0 {
		return "", "", fmt.Errorf("%s is only supported in a SELECT; this statement's WHERE "+
			"cannot contain a subquery", w.subs[0].Kind)
	}
	return w.expr(), w.rawAll, nil
}

// whereEnd reports where a WHERE clause stops: at the next clause keyword, at a set
// operator, at the end of the statement, or at the parenthesis closing an enclosing
// subquery. SINCE is a WATCH-only terminator; the other statements never use it, so listing
// it here is harmless for them.
func (p *parser) whereEnd() func() bool {
	return func() bool {
		return p.atEnd() || p.isKeyword("GROUP") || p.isKeyword("HAVING") ||
			p.isKeyword("QUALIFY") || p.isKeyword("ORDER") || p.isKeyword("LIMIT") ||
			p.isKeyword("SINCE") || p.atSetOp() || p.atSubqueryClose()
	}
}

// captureRawExpr captures an expression that is NOT a SELECT item -- a WHERE clause, an
// UPDATE assignment's right-hand side, a MATCH filter, an INSERT value. SQL spellings are
// translated for the ClassAd engine (see captureExpr); aggregates are not lifted, since only
// a SELECT list can contain them.
func (p *parser) captureRawExpr(stop func() bool) (string, error) {
	expr, _, err := p.captureExpr(stop, nil)
	return expr, err
}

// parseOrderBy parses "term [ASC|DESC] (, term [ASC|DESC])*". Each term is a
// column or aggregate (reusing the SELECT-item grammar).
func (p *parser) parseOrderBy() ([]OrderTerm, error) {
	p.inOrderBy = true
	defer func() { p.inOrderBy = false }()
	var terms []OrderTerm
	for {
		it, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		term := OrderTerm{Item: it}
		if p.takeKeyword("DESC") {
			term.Desc = true
		} else {
			p.takeKeyword("ASC")
		}
		terms = append(terms, term)
		if p.atPunct(",") {
			p.pos++
			continue
		}
		break
	}
	return terms, nil
}

func (p *parser) parseIdent() (string, error) {
	t := p.peek()
	if t.kind != tIdent {
		return "", fmt.Errorf("expected an identifier, got %q", t.text)
	}
	p.pos++
	return t.text, nil
}

func (p *parser) parseIdentList() ([]string, error) {
	var out []string
	for {
		id, err := p.parseIdent()
		if err != nil {
			return nil, err
		}
		out = append(out, id)
		if p.atPunct(",") {
			p.pos++
			continue
		}
		break
	}
	if err := p.expectPunct(")"); err != nil {
		return nil, err
	}
	return out, nil
}

// parseValueList parses a VALUES(...) list into ClassAd-literal expressions.
func (p *parser) parseValueList() ([]string, error) {
	var out []string
	for {
		v, err := p.parseValue()
		if err != nil {
			return nil, err
		}
		out = append(out, v)
		if p.atPunct(",") {
			p.pos++
			continue
		}
		break
	}
	if err := p.expectPunct(")"); err != nil {
		return nil, err
	}
	return out, nil
}

// parseValue parses a single literal value (string, number, bool, null, or a
// signed number) into its ClassAd expression text.
// parseValue parses one INSERT value: a literal (single-quoted strings become
// ClassAd strings) when it is a lone literal token, else a ClassAd expression
// captured verbatim -- so an attribute can be assigned an expression such as
// Requirements = TARGET.Cpus >= RequestCpus or Rank = TARGET.Cpus.
func (p *parser) parseValue() (string, error) {
	// A lone string the old-ClassAd format cannot hold is reported here rather than left
	// to fall through to expression capture, which would quote it for new-ClassAd rules
	// and store a mangled value instead of failing.
	if t := p.peek(); t.kind == tString {
		if _, terminates := p.peekValueTerminator(); terminates {
			if _, ok := quoteClassAdOld(t.text); !ok {
				return "", fmt.Errorf("string value cannot be written in old-ClassAd format: " +
					"it contains a newline, or ends in a backslash")
			}
		}
	}
	if lit, ok := p.tryLiteralValue(); ok {
		return lit, nil
	}
	// Not a lone literal: capture a ClassAd expression up to the next top-level
	// comma or the closing ')'.
	return p.captureRawExpr(func() bool {
		return p.atEnd() || p.atPunct(",") || p.atPunct(")")
	})
}

// peekValueTerminator reports whether the token after the current one ends a VALUES item,
// i.e. whether the current token is a lone literal rather than the start of an expression.
func (p *parser) peekValueTerminator() (token, bool) {
	if p.pos+1 >= len(p.toks) {
		return token{}, false
	}
	t := p.toks[p.pos+1]
	return t, t.kind == tPunct && (t.text == "," || t.text == ")")
}

// tryLiteralValue consumes a lone literal value (string/number/[+-]number/bool/
// null) only when it is immediately followed by ',' or ')'; otherwise it consumes
// nothing and returns ok=false (the value is an expression). Single-quoted (and
// double-quoted) strings are rendered as ClassAd string literals.
func (p *parser) tryLiteralValue() (string, bool) {
	start := p.pos
	lit, ok := p.literalToken()
	if !ok || !(p.atPunct(",") || p.atPunct(")")) {
		p.pos = start // not a lone literal; rewind for expression capture
		return "", false
	}
	return lit, true
}

// literalToken consumes a single literal token and returns its ClassAd rendering.
func (p *parser) literalToken() (string, bool) {
	t := p.next()
	switch t.kind {
	case tString:
		// An INSERT value is rendered into old-ClassAd text by execInsert, so it takes
		// old-format quoting. A value that format cannot hold is reported by the caller.
		lit, ok := quoteClassAdOld(t.text)
		if !ok {
			return "", false
		}
		return lit, true
	case tNumber:
		return t.text, true
	case tOp:
		if (t.text == "-" || t.text == "+") && p.peek().kind == tNumber {
			return t.text + p.next().text, true
		}
	case tIdent:
		switch strings.ToUpper(t.text) {
		case "TRUE", "FALSE":
			return strings.ToLower(t.text), true
		case "NULL", "UNDEFINED":
			return "undefined", true
		}
	}
	return "", false
}

func (p *parser) peekAheadPunct(n int, s string) bool {
	if p.pos+n >= len(p.toks) {
		return false
	}
	t := p.toks[p.pos+n]
	return t.kind == tPunct && t.text == s
}

// --- helpers ---

func isAggName(up string) bool {
	switch up {
	case "COUNT", "SUM", "AVG", "MIN", "MAX",
		"MEDIAN", "PERCENTILE", "APPROX_MEDIAN", "APPROX_PERCENTILE", "STDDEV":
		return true
	}
	return isUserAggName(up)
}

// isUserAggName reports whether the site has installed an aggregate by this name.
//
// IT ASKS THIS PROCESS'S REGISTRY, which is the client's, while the aggregate that will actually
// run is the SERVER's. They are the same set when both read the same configuration, which is how
// the modules are meant to be deployed -- but a name registered only on the server does not parse
// here, and the error says the function is unknown rather than anything about the server. That is
// the honest failure: the parser has to decide whether `p95(Cpus)` is an aggregate call or a scalar
// one before any request exists, and nothing it could ask the server would come back in time.
//
// The lookup folds case, as every ClassAd function name does, so the upper-cased token matches a
// name registered in any spelling.
func isUserAggName(name string) bool {
	_, ok := db.LookupAggregate(name)
	return ok
}

// parseGroupCols parses the comma-separated GROUP BY term list. Each term is a
// plain column name or a time_bucket(attr, 'width') expression, which is stored
// as its canonical key so validateSelect can match it against a projected item.
func (p *parser) parseGroupCols() ([]string, error) {
	var cols []string
	for {
		t := p.peek()
		switch {
		case strings.EqualFold(t.text, "time_bucket") && p.peekAheadPunct(1, "("):
			attr, secs, _, err := p.parseBucketCall()
			if err != nil {
				return nil, err
			}
			cols = append(cols, canonicalBucketKey(attr, secs))
		case p.groupTermIsExpr():
			// A computed group key -- `GROUP BY CASE WHEN ... END`. Captured and translated
			// exactly as the matching SELECT item is, so the two texts compare equal and the
			// term can be resolved to the column it groups.
			expr, _, _, err := p.captureSelectExpr(p.atGroupTermEnd)
			if err != nil {
				return nil, fmt.Errorf("GROUP BY: %w", err)
			}
			cols = append(cols, expr)
		default:
			id, err := p.parseIdent()
			if err != nil {
				return nil, err
			}
			cols = append(cols, id)
		}
		if p.atPunct(",") {
			p.pos++
			continue
		}
		break
	}
	return cols, nil
}

// canonicalBucketKey is the case-insensitive identity of a time_bucket grouping
// term -- "time_bucket(<attr>,<seconds>)" -- so a SELECT item and a GROUP BY term
// over the same attribute and width compare equal.
func canonicalBucketKey(attr string, secs int64) string {
	return "time_bucket(" + strings.ToLower(attr) + "," + strconv.FormatInt(secs, 10) + ")"
}

// groupTermIsExpr reports whether the GROUP BY term at the cursor is a computed expression
// rather than a plain attribute name: it starts with something other than an identifier, or
// the identifier is followed by an operator or a call. A lone identifier -- possibly a SELECT
// alias -- stays a name, so it can be resolved against the projection.
func (p *parser) groupTermIsExpr() bool {
	t := p.peek()
	if t.kind != tIdent || p.isKeyword("CASE") {
		return true
	}
	nt := p.peekAt(1)
	return nt.kind == tOp || (nt.kind == tPunct && nt.text == "(")
}

// atGroupTermEnd reports whether the parser sits at the end of a GROUP BY term.
func (p *parser) atGroupTermEnd() bool {
	if p.atEnd() {
		return true
	}
	pk := p.peek()
	return (pk.kind == tPunct && pk.text == ",") || p.isKeyword("HAVING") ||
		p.isKeyword("ORDER") || p.isKeyword("LIMIT")
}

// groupItemKey is a select item's identity for GROUP BY matching: the canonical
// bucket key for a time_bucket item, else the lower-cased column name.
func groupItemKey(it SelectItem) string {
	if it.Bucket {
		return canonicalBucketKey(it.Col, it.BucketWidth)
	}
	if it.Expr != "" {
		return strings.ToLower(it.Expr) // the translated text, as parseGroupCols stores it
	}
	return strings.ToLower(it.Col)
}

// resolveGroupAliases rewrites a GROUP BY term that names a projected column's AS alias into
// the thing the alias stands for, so everything downstream sees one spelling: an attribute
// name the server can group by, or the expression the client-side grouping evaluates.
//
// Without this, `SELECT Owner AS o, COUNT(*) FROM jobs GROUP BY o` would pass validation on
// the alias and then ask the server to group by an attribute named "o" -- which no ad has,
// giving one group with an empty key and every row in it. Silently, which is the point.
func resolveGroupAliases(st *Statement) {
	for i, g := range st.GroupBy {
		for _, it := range st.Items {
			if it.GroupLevel() || it.Alias == "" || !strings.EqualFold(g, it.Alias) {
				continue
			}
			st.GroupBy[i] = groupTermFor(it)
			break
		}
	}
}

// groupTermFor is the GROUP BY spelling of a projected item.
func groupTermFor(it SelectItem) string {
	if it.Bucket {
		return canonicalBucketKey(it.Col, it.BucketWidth)
	}
	if it.Expr != "" {
		return it.Expr
	}
	return it.Col
}

// groupItemMatches reports whether a GROUP BY term names this projected item. A term may be
// the attribute name, the item's AS alias, or -- for a computed column -- the expression
// itself, so both of these say the same thing:
//
//	SELECT CASE WHEN Memory > 4096 THEN 'big' ELSE 'small' END AS sz, COUNT(*)
//	  FROM jobs GROUP BY sz
//	  FROM jobs GROUP BY CASE WHEN Memory > 4096 THEN 'big' ELSE 'small' END
func groupItemMatches(it SelectItem, term string) bool {
	t := strings.ToLower(term)
	if t == groupItemKey(it) {
		return true
	}
	return it.Alias != "" && t == strings.ToLower(it.Alias)
}

// groupByHasExpr reports whether any GROUP BY term is a computed key rather than a plain
// attribute -- an expression, or an alias standing for one. The server aggregate groups by
// raw attribute values only, so such a query is grouped client-side (as time_bucket is).
func groupByHasExpr(st *Statement) bool {
	for _, it := range st.Items {
		if it.GroupLevel() || it.Expr == "" {
			continue
		}
		for _, g := range st.GroupBy {
			if groupItemMatches(it, g) {
				return true
			}
		}
	}
	return false
}

// computedGroupKey reports whether a grouped SELECT groups by a computed key -- a GROUP BY
// expression or a DISTINCT over one. The server groups by attribute values only, so such a
// statement is grouped client-side over fetched rows; execSelect routes on this and
// describePlan reports on it, so the two cannot disagree.
func computedGroupKey(st *Statement) bool {
	return groupByHasExpr(st) || distinctHasExpr(st)
}

// distinctHasExpr reports whether a DISTINCT supplies the grouping and at least one of the
// columns it de-duplicates on is computed rather than a plain attribute.
//
// `SELECT DISTINCT a, b` is `GROUP BY a, b`, and effectiveGroupBy spells it exactly that way
// so the server can group by those attributes. A computed item has no attribute for the
// server to group by: its name is the source text, `Used * 2`, which no ad carries. Asking
// for it anyway yields one group whose key is undefined for every row -- a single row reading
// `undefined` where the same SELECT without DISTINCT prints the arithmetic, with no error to
// say so. Such a query is grouped client-side instead, where the expression is evaluated per
// row, which is what a computed GROUP BY key already does.
func distinctHasExpr(st *Statement) bool {
	// effectiveGroupBy returns the projected columns only when DISTINCT is the thing doing
	// the grouping; an explicit GROUP BY, an aggregate or `*` each rule that out, and
	// groupByHasExpr answers for the first of those.
	if len(st.GroupBy) > 0 || len(effectiveGroupBy(st)) == 0 {
		return false
	}
	for _, it := range st.Items {
		if it.Expr != "" {
			return true
		}
	}
	return false
}

// parseBucketWidth parses a time_bucket width literal into whole seconds. It
// accepts a bare integer (seconds) or an integer with a unit suffix: s (second),
// m (minute), h (hour), d (day), w (week) -- e.g. "30s", "5m", "1h", "1d". This
// matches Grafana's interval syntax (its $__interval expands to values like these).
func parseBucketWidth(s string) (int64, error) {
	orig := s
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, fmt.Errorf("empty time_bucket width")
	}
	mult := int64(1)
	switch s[len(s)-1] {
	case 's', 'S':
		s = s[:len(s)-1]
	case 'm', 'M':
		mult, s = 60, s[:len(s)-1]
	case 'h', 'H':
		mult, s = 3600, s[:len(s)-1]
	case 'd', 'D':
		mult, s = 86400, s[:len(s)-1]
	case 'w', 'W':
		mult, s = 604800, s[:len(s)-1]
	}
	n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("invalid time_bucket width %q", orig)
	}
	return n * mult, nil
}

// validateSelect enforces the SELECT/GROUP BY rules: `*` stands alone; without
// GROUP BY, aggregates cannot mix with plain columns; with GROUP BY, every plain
// column must appear in the GROUP BY list and `*` is not allowed.
func validateSelect(st *Statement) error {
	if err := validateWindow(st); err != nil {
		return err
	}
	if err := validateAggArgs(st); err != nil {
		return err
	}
	var aggs, plains, buckets int
	for _, it := range st.Items {
		switch {
		case it.GroupLevel(): // a bare aggregate, or an expression over aggregates
			aggs++
		case it.Bucket:
			buckets++
		case !it.Star:
			plains++
		}
	}
	bucketing := buckets > 0 || groupByHasBucket(st) || groupByHasExpr(st)
	if (buckets > 0 || groupByHasBucket(st)) && len(st.GroupBy) == 0 {
		return fmt.Errorf("time_bucket(...) requires a matching GROUP BY")
	}
	if len(st.GroupBy) == 0 {
		if aggs > 0 && plains > 0 {
			return fmt.Errorf("cannot mix aggregates with plain columns without GROUP BY")
		}
		// HAVING with no GROUP BY filters the single implicit group, so a plain column
		// would have no defined value -- the same rule as mixing one with an aggregate.
		if st.Having != "" && plains > 0 {
			return fmt.Errorf("cannot use HAVING with plain columns without GROUP BY")
		}
		return validateHaving(st)
	}
	if err := validateHaving(st); err != nil {
		return err
	}
	// GROUP BY present.
	inGroup := map[string]bool{}
	for _, g := range st.GroupBy {
		inGroup[strings.ToLower(g)] = true
	}
	itemKeys := map[string]bool{}
	for _, it := range st.Items {
		if it.Star {
			return fmt.Errorf("`*` cannot be used with GROUP BY")
		}
		if it.GroupLevel() {
			continue
		}
		key := groupItemKey(it)
		matched := false
		for _, g := range st.GroupBy {
			if groupItemMatches(it, g) {
				itemKeys[strings.ToLower(g)] = true
				matched = true
			}
		}
		itemKeys[key] = true
		if !matched {
			if it.Bucket {
				return fmt.Errorf("time_bucket(%s, ...) must appear in GROUP BY", it.Col)
			}
			return fmt.Errorf("column %q must appear in GROUP BY or be used in an aggregate", it.Col)
		}
	}
	// A time_bucket query aggregates client-side over the projected group columns
	// (§ Phase 0), so every GROUP BY term must be one of them -- no grouping by a
	// column that isn't selected.
	// The client-side grouping paths (time_bucket, computed keys) group by the PROJECTED
	// non-aggregate items, so every GROUP BY term has to be one of them.
	if bucketing {
		for g := range inGroup {
			if !itemKeys[g] {
				return fmt.Errorf("GROUP BY term %q must also be selected when grouping by "+
					"time_bucket or an expression", g)
			}
		}
	}
	return nil
}

// groupByHasBucket reports whether any GROUP BY term is a time_bucket expression
// (stored as its canonical "time_bucket(...)" key).
func groupByHasBucket(st *Statement) bool {
	for _, g := range st.GroupBy {
		if strings.HasPrefix(strings.ToLower(g), "time_bucket(") {
			return true
		}
	}
	return false
}

// quoteClassAdOld renders s as a string literal for OLD-ClassAd text, where the escaping
// rules are not the ones quoteClassAd uses.
//
// The old-ClassAd tokenizer does no escape processing (C++ Lexer::tokenizeStringOld): a
// backslash is a literal backslash, and the only special sequence is a backslash directly
// before the closing quote, which makes that quote part of the value. So escaping a
// backslash here -- as quoteClassAd does, correctly, for an expression the store parses
// with new-ClassAd rules -- writes two characters where the reader will see two, turning
// one backslash into two on every pass through the format.
//
// ok is false when s cannot be represented at all, which old-ClassAd format has two of:
// a newline or carriage return would end the attribute mid-string, since the format is
// newline-separated; and a value ending in a backslash is unreadable, because that
// backslash lands directly before the closing quote and so makes the quote part of the
// value, running the string on to the end of the ad. C++ has both limitations. The caller
// reports them rather than writing an ad that fails to parse on the way back.
func quoteClassAdOld(s string) (string, bool) {
	if strings.ContainsAny(s, "\n\r") || strings.HasSuffix(s, `\`) {
		return "", false
	}
	var sb strings.Builder
	sb.WriteByte('"')
	for i := 0; i < len(s); i++ {
		if s[i] == '"' {
			sb.WriteByte('\\')
		}
		sb.WriteByte(s[i])
	}
	sb.WriteByte('"')
	return sb.String(), true
}

// unquoteClassAdOld is the inverse of quoteClassAdOld: only a backslash-escaped quote is
// a sequence; every other byte, backslash included, is literal.
func unquoteClassAdOld(lit string) string {
	if len(lit) < 2 || lit[0] != '"' || lit[len(lit)-1] != '"' {
		return lit
	}
	inner := lit[1 : len(lit)-1]
	var sb strings.Builder
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) && inner[i+1] == '"' {
			sb.WriteByte('"')
			i++
			continue
		}
		sb.WriteByte(inner[i])
	}
	return sb.String()
}

// quoteClassAd renders s as a ClassAd double-quoted string literal.
func quoteClassAd(s string) string {
	var sb strings.Builder
	sb.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			sb.WriteString("\\\"")
		case '\\':
			sb.WriteString("\\\\")
		case '\n':
			sb.WriteString("\\n")
		case '\t':
			sb.WriteString("\\t")
		default:
			sb.WriteRune(r)
		}
	}
	sb.WriteByte('"')
	return sb.String()
}
