package repl

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/PelicanPlatform/classad/dbrpc"
)

// session holds the mutable REPL state the meta-commands change: the current
// output target and serialization format.
type session struct {
	exec    *Executor
	base    io.Writer // the original output (restored by `.output stdout`)
	out     io.Writer // current output target
	outFile *os.File  // non-nil when output is redirected to a file
	outPath string
	// arrowWrote records that an Arrow stream has already gone to the current output.
	// `.output` holds one file handle across queries, so a second stream would be
	// CONCATENATED onto the first -- a file most readers will read only the head of,
	// silently. Worth a warning rather than a refusal: concatenated streams are a real
	// thing to want, and the one who wants them should be the one who said so.
	arrowWrote bool
	format     Format
	table      string   // current table for meta-commands (.use changes it)
	readLine   ReadLine // input source, for interactive prompts (e.g. .suggest -i)
}

// ReadLine reads one input line (without the trailing newline), returning io.EOF
// at end of input. Implementations own their own prompting and editing: the CLI
// supplies a readline-backed one (arrow-key history, line editing) for an
// interactive terminal, and ScanLines for piped input.
type ReadLine func() (string, error)

// ScanLines returns a ReadLine over r: one line per call, io.EOF at the end, with
// no prompting or editing. Use it for piped/non-interactive input.
func ScanLines(r io.Reader) ReadLine {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	return func() (string, error) {
		if sc.Scan() {
			return sc.Text(), nil
		}
		if err := sc.Err(); err != nil {
			return "", err
		}
		return "", io.EOF
	}
}

// Run drives the read/execute/print loop: it reads statements via readLine and
// writes results to the session output (console by default, redirectable with
// .output), until io.EOF, ctx cancellation, or a quit meta-command. Each
// non-empty line is one statement (an optional trailing ';' is allowed); lines
// beginning with '.' or '\' are meta-commands. Errors are printed to console and
// do not stop the loop.
func Run(ctx context.Context, e *Executor, readLine ReadLine, console io.Writer) error {
	s := &session{exec: e, base: console, out: console, format: FormatTable, table: DefaultTable, readLine: readLine}
	defer s.closeOutput()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		raw, err := readLine()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if isMeta(line) {
			if quit := s.runMeta(console, line); quit {
				return nil
			}
			continue
		}
		// WATCH is a long-lived stream, not a one-shot result: run it directly so it can
		// stream rows and be interrupted with Ctrl+C back to the prompt.
		if st, perr := Parse(line); perr == nil && st.Kind == StmtWatch {
			s.runWatch(ctx, console, st)
			continue
		}
		res, execErr := e.ExecString(line)
		if execErr != nil {
			fmt.Fprintf(console, "error: %v\n", execErr) // errors go to the console
			if h := HintFor(execErr); h != "" {
				fmt.Fprintf(console, "  hint: %s\n", h)
			}
			s.explainOwner(console, execErr)
			continue
		}
		if s.format == FormatArrow {
			s.writeArrow(console, e, line, res)
			continue
		}
		FormatResult(s.out, res, s.format)
	}
}

// writeArrow encodes a result as Arrow IPC, or says why it cannot.
//
// It REFUSES A TERMINAL. An Arrow stream is binary, and every other format here is text, so
// the mistake -- `.format arrow` with no `.output` -- is an easy one to make and its result is
// a screenful of control characters and a wedged terminal. Refusing names the missing step.
//
// The statement is parsed again rather than threaded out of the executor: the typing needs the
// SELECT list, and the executor returns display headers. Re-parsing is the same work the WATCH
// check above already does, and the clause this needs -- the projection -- is not one the
// dialect translation rewrites.
func (s *session) writeArrow(console io.Writer, e *Executor, line string, res *Result) {
	if !res.IsSelect {
		// A write or a DDL has no rows to encode. Its note still belongs on screen
		// rather than being silently swallowed by a format that cannot hold it.
		FormatResult(console, res, FormatTable)
		return
	}
	if isCharDevice(s.out) {
		fmt.Fprintf(console, "error: arrow output is binary; redirect it first "+
			"(`.output results.arrows`) or use `.format table`\n")
		return
	}
	st, err := Parse(line)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	if s.arrowWrote {
		fmt.Fprintf(console, "note: appending a second Arrow stream to %s; most readers "+
			"will see only the first. `.output <file>` again to start a new one\n", s.outPath)
	}
	if err := e.WriteArrow(s.out, st, res); err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	s.arrowWrote = true
	fmt.Fprintf(console, "arrow: %d row(s)\n", len(res.Rows))
}

// isCharDevice reports whether w is a terminal. A pipe or a file is fine for binary; a tty is
// not, and this is the only thing that tells them apart from inside the session.
func isCharDevice(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	info, err := f.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

func isMeta(line string) bool {
	return strings.HasPrefix(line, ".") || strings.HasPrefix(line, "\\")
}

// ReadOnlyTable returns the table a dbrpc.ErrTableReadOnly refusal names, or "" when err is not
// one (or does not carry the name).
func ReadOnlyTable(err error) string {
	var se *dbrpc.ServerError
	if !errors.Is(err, dbrpc.ErrTableReadOnly) || !errors.As(err, &se) {
		return ""
	}
	rest, ok := strings.CutPrefix(se.Msg, "read-only table ")
	if !ok {
		return ""
	}
	q, qerr := strconv.QuotedPrefix(rest)
	if qerr != nil {
		return ""
	}
	t, _ := strconv.Unquote(q)
	return t
}

// explainOwner follows a dbrpc.ErrTableReadOnly refusal with which writer owns the table and what
// to run instead, asked of the daemon (DBSyncControl "owner"). Silent when err is another error,
// or the session cannot ask (no transport, or not DAEMON-authorized) -- the generic hint stands.
func (s *session) explainOwner(console io.Writer, err error) {
	table := ReadOnlyTable(err)
	if table == "" || !s.exec.HasSyncControl() {
		return
	}
	if note, cerr := s.exec.SyncControl("owner", table); cerr == nil && note != "" {
		fmt.Fprintf(console, "  owner: %s\n", note)
	}
}

// HintFor returns an actionable hint for common, confusing errors, or "".
func HintFor(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, dbrpc.ErrTableReadOnly) {
		return "the table is maintained by a writer inside the daemon (schedd sync, replication, or a managed " +
			"history importer), or written only by the identities its HTCONDORDB_TABLE_<NAME>_OWNER setting names, " +
			"so every other client -- DAEMON included -- may read and watch it but not modify it. " +
			"Write to another table. Operators: `.truncate`, `.rotate` and `.retention` on it are routed through its " +
			"owner, and `.resync` rebuilds a schedd-sync table from the schedd's files."
	}
	if strings.Contains(err.Error(), "read-only connection") {
		return "the daemon authorized this connection READ-only, so writes are refused. " +
			"Writing (INSERT/UPDATE/DELETE) needs WRITE authorization: check the daemon's " +
			"ALLOW_WRITE / DENY_WRITE and that your client authenticated (an anonymous client " +
			"typically only gets READ). If the daemon is a leader-follower follower or a " +
			"consistent replica it serves reads only -- direct writes to the leader (or use -consistent)."
	}
	return ""
}

// runMeta handles a meta-command; it returns true if the loop should quit.
// console is where status/help/errors print (always the terminal, even when
// query output is redirected to a file).
func (s *session) runMeta(console io.Writer, line string) bool {
	fields := strings.Fields(line)
	cmd := strings.ToLower(fields[0])
	arg := strings.TrimSpace(strings.TrimPrefix(line, fields[0]))
	switch cmd {
	case ".quit", ".q", "\\q", ".exit":
		return true
	case ".help", "\\h", ".h", "\\?":
		fmt.Fprint(console, helpText)
	case ".version", ".ver":
		runVersion(console)
	case ".format", ".mode":
		s.setFormat(console, arg)
	case ".dialect":
		s.setDialect(console, arg)
	case ".output", ".out", "\\o":
		s.setOutput(console, arg)
	default:
		if !s.runDiagMeta(console, cmd, arg) {
			fmt.Fprintf(console, "unknown command %q (try .help)\n", cmd)
		}
	}
	return false
}

// setFormat switches the serialization format, or reports it when no arg given.
func (s *session) setFormat(console io.Writer, arg string) {
	if arg == "" {
		fmt.Fprintf(console, "format: %s\n", s.format)
		return
	}
	f, err := ParseFormat(arg)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	s.format = f
	fmt.Fprintf(console, "format: %s\n", s.format)
}

// setDialect switches how predicates are read, or reports it when no arg given.
func (s *session) setDialect(console io.Writer, arg string) {
	if arg == "" {
		fmt.Fprintf(console, "dialect: %s\n", s.exec.Dialect())
		if s.exec.Dialect() == DialectClassAd {
			fmt.Fprint(console, "  (`.dialect ansi` reads predicates as the Flight SQL "+
				"endpoint does: string = becomes case-SENSITIVE, and anything that cannot "+
				"be lowered faithfully is refused rather than approximated)\n")
		}
		return
	}
	d, err := ParseDialect(arg)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	s.exec.SetDialect(d)
	fmt.Fprintf(console, "dialect: %s\n", d)
	if d == DialectANSI {
		fmt.Fprint(console, "  string comparisons are now case-sensitive, and a predicate "+
			"this dialect cannot lower faithfully is refused. `.dialect classad` to go back.\n")
	}
}

// setOutput redirects query output to a file, or back to the console with
// `.output` / `.output stdout`.
func (s *session) setOutput(console io.Writer, arg string) {
	s.closeOutput()
	if arg == "" || strings.EqualFold(arg, "stdout") || strings.EqualFold(arg, "-") {
		s.out = s.base
		fmt.Fprintln(console, "output: stdout")
		return
	}
	path := stripQuotes(arg)
	f, err := os.Create(path)
	if err != nil {
		fmt.Fprintf(console, "error: %v\n", err)
		s.out = s.base
		return
	}
	s.outFile = f
	s.outPath = path
	s.out = f
	s.arrowWrote = false
	fmt.Fprintf(console, "output: %s\n", path)
}

// closeOutput closes any open output file and resets to the console.
func (s *session) closeOutput() {
	if s.outFile != nil {
		_ = s.outFile.Close()
		s.outFile = nil
		s.outPath = ""
	}
	s.out = s.base
}

func stripQuotes(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && (s[0] == '\'' || s[0] == '"') && s[len(s)-1] == s[0] {
		return s[1 : len(s)-1]
	}
	return s
}

const helpText = `htcondordb SQL-like shell. Each table is a ClassAd collection;
a row's primary key lives in the "Key" attribute.

  CREATE TABLE machines;   CREATE TABLE scratch MEMORY;   -- MEMORY = RAM-only, not persisted
  CREATE VALUE INDEX ON machines (Cpus);
  CREATE TEXT INDEX ON history (HoldReason);   -- also (a, b) or (*) for every string attr
  SELECT * FROM machines WHERE Cpus >= 8 ORDER BY Cpus DESC LIMIT 10;
  SELECT ClusterId FROM history WHERE MATCH(HoldReason) AGAINST ('memory -disk');
  SELECT DISTINCT Owner FROM jobs ORDER BY Owner;
  SELECT Owner, COUNT(*), AVG(Cpus) FROM jobs GROUP BY Owner ORDER BY COUNT(*) DESC;
  SELECT Owner, SUM(Cpus) AS c FROM jobs GROUP BY Owner HAVING SUM(Cpus) > 100;
  INSERT INTO machines (Key, Name, Cpus) VALUES ('slot1', 'slot1@ep', 8);
  UPDATE jobs SET JobStatus = 2 WHERE Owner == "alice";
  DELETE FROM jobs WHERE JobStatus == 4;
  DROP INDEX ON machines (Cpus);   DROP TABLE machines;

  BEGIN;  INSERT INTO jobs ...;  INSERT INTO jobs ...;  COMMIT;   -- one atomic apply
  BEGIN;  DELETE FROM jobs WHERE JobStatus == 4;  ROLLBACK;       -- discard the writes

  CREATE MATERIALIZED VIEW cluster_usage AS
    SELECT Owner AS label_owner, JobStatus AS label_status,
           COUNT(*) AS metric_jobs, SUM(RequestMemory) AS metric_memory
    FROM jobs GROUP BY Owner, JobStatus;   -- live, in-memory, Prometheus-oriented
  DROP MATERIALIZED VIEW cluster_usage;

  MATCH jobs TO machines WHERE Owner == "alice" WHERE TARGET Arch == "X86_64" LIMIT 10;
  MATCH jobs TO machines USING (RequestCpus, RequestMemory, Requirements, Rank) LIMIT 100;
  MATCH KEY '1.0' IN jobs TO machines;

  WATCH * FROM jobs;                                    -- live tail of all changes
  WATCH Owner, JobStatus FROM jobs WHERE Owner == "alice";
  WATCH Key, State FROM machines SINCE BEGINNING LIMIT 20;

Notes:
  - WHERE is a ClassAd expression (==, =?=, =!=, undefined, regexp(), ...),
    evaluated by the store. SQL spellings are accepted too: 'text', =, <>,
    AND/OR/NOT, IS [NOT] NULL, and CASE WHEN ... THEN ... ELSE ... END.
  - Aggregates: COUNT, SUM, AVG, MIN, MAX, with GROUP BY over one+ columns
    (evaluated server-side); DISTINCT and ORDER BY (ASC/DESC) are supported.
    A projected column may be an expression over aggregates, e.g.
    SELECT SUM(Cpus) / COUNT(*) AS avg_cpus FROM jobs.
  - EXPLAIN [ANALYZE] <SELECT> shows the chosen execution plan (read path,
    projection/LIMIT push-down, client-side ordering); ANALYZE also runs the
    query and reports where the time and rows went:
    EXPLAIN ANALYZE SELECT ClusterId FROM history WHERE ProcId == 5
      ORDER BY ClusterId DESC LIMIT 1;
  - Ranking windows: ROW_NUMBER()/RANK()/DENSE_RANK() OVER (PARTITION BY cols
    ORDER BY cols), filtered with QUALIFY -- "top N per group":
    SELECT Owner, ClusterId,
      ROW_NUMBER() OVER (PARTITION BY Owner ORDER BY QDate DESC) AS n
      FROM jobs QUALIFY n <= 5;
    ORDER BY inside OVER is required; the ranking is client-side over the whole
    match, so narrow it with WHERE rather than LIMIT.
  - COUNT(DISTINCT attr) counts distinct values, exactly; it keeps one entry per
    distinct value per group during the scan, so use it on bounded-cardinality
    attributes rather than a unique-per-row one over a large history.
  - An aggregate may carry FILTER (WHERE cond) -- a conditional aggregate, so one
    query can pivot by status:  SELECT Owner, COUNT(*) AS total,
    COUNT(*) FILTER (WHERE JobStatus == 2) AS running FROM jobs GROUP BY Owner.
    SUM(CASE WHEN cond THEN 1 ELSE 0 END) is accepted and means the same.
  - GROUP BY accepts an expression or a projected column's AS alias, e.g.
    SELECT CASE WHEN Memory > 4096 THEN 'big' ELSE 'small' END AS sz, COUNT(*)
    FROM jobs GROUP BY sz;  such a key is grouped client-side, so every GROUP BY
    term must also be selected.
  - HAVING filters groups after aggregation (WHERE filters rows before it):
    SELECT Owner, SUM(Cpus) FROM jobs GROUP BY Owner HAVING SUM(Cpus) > 100;
  - JOIN reads two or more tables (each JOIN folds in another, up to eight); its ON
    clause is a ClassAd expression, like WHERE, and every attribute must be
    alias-qualified (SELECT j.Owner FROM jobs j JOIN hist h ON
    j.ClusterId == h.ClusterId). UNION [ALL] stacks two results where a JOIN would pair
    them -- live jobs plus completed ones is a UNION. Subqueries are not supported.
    Matchmaking is MATCH, which is bilateral, not a join.
  - BEGIN batches the writes of the statements up to COMMIT into one atomic apply;
    ROLLBACK discards them. Two limits, both from the store: a transaction covers
    one table (it binds to the first table written), and SELECT -- along with the
    row matching that UPDATE and DELETE do -- reads committed state, so it does not
    see the transaction's own uncommitted writes. DDL is not transactional.
  - CREATE INDEX kind is VALUE (numeric+range), CATEGORICAL (string eq) or TEXT
    (words; MATCH(cols) AGAINST ('q'), MATCH(*) for every string attribute).
  - MATCH <requests> TO <resources>: greedy assignment, one resource per request.
    Each request (in table order) takes its best-ranked bilaterally-matching
    resource not already claimed; the resource is then removed from the pool.
    LIMIT bounds the number of REQUESTS assigned (the first N), not resources per
    request; one row per request (Resource blank when it could not be placed).
    Bare WHERE filters requests; WHERE TARGET filters resources (pushed down).
    USING (attrs) autoclusters identical requests (rank once, reuse; still consumed).
    NOPREEMPT excludes already-claimed resources (State =!= "Claimed").
  - WATCH <projection> FROM <table> [WHERE ...] [SINCE {NOW|BEGINNING}] [LIMIT n]:
    live-tails changes; Ctrl+C returns to the prompt. WHERE filters upserts (deletes
    are always shown); SINCE BEGINNING first replays current contents (default NOW).
  - CREATE MATERIALIZED VIEW <name> [MAXSERIES n] AS <grouped SELECT>: a cardinality-
    limited, in-memory aggregate kept live from the base table's change stream. Only
    COUNT/SUM/AVG (delta-maintainable; MIN/MAX rejected). Column aliases label_<x> become
    a Prometheus label <x>; metric_<y> becomes a sample of the metric <name>_<y>; a
    column with neither prefix is not exported. Exceeding MAXSERIES is a hard error.
    Query it like a table (SELECT ... FROM <name>); it is read-only.
  - CREATE SCHEDULE <name> EVERY '<interval>' AS INSERT INTO <t> SELECT ...: the daemon
    reruns the roll-up every interval (needs ADMINISTRATOR); DROP SCHEDULE <name> stops it.
  - GRANT/REVOKE {SELECT|INSERT|UPDATE|DELETE|DECRYPT|ALL} ON <t> {TO|FROM} {PUBLIC|'<id>'};
    ALTER TABLE <t> OWNER TO {'<id>'|SESSION_USER|NONE}: table privileges, decided by the daemon.
  - ALTER TABLE <t> {ENABLE|DISABLE|[NO] FORCE} ROW LEVEL SECURITY; CREATE|ALTER|DROP POLICY
    <name> ON <t> ... USING (<expr>) WITH CHECK (<expr>): row-level security, policies in ClassAd
    with current_user(), session_user(), same_user(a, b).
  - GRANT|REVOKE IMPERSONATE ON USERS '<entry>' TO|FROM '<service>'; SET [LOCAL] ROLE '<user>';
    RESET ROLE: a service connection acting for one of its users.
    Only INSERT ... SELECT may be scheduled, and one schedule owns its target table.

Meta-commands:
  .help                 show this help
  .tables               list tables (* marks the current one)
  .use <table>          set the current table for the commands below
  .format <mode>        table (default) | json | classad | classad-new | arrow
                        (arrow is binary Arrow IPC; redirect it with .output)
  .dialect <d>          classad (default) | ansi -- how WHERE expressions are read.
                        ansi matches the Flight SQL endpoint: string = is case-
                        SENSITIVE, and anything it cannot lower faithfully is refused
  .output <file>        send query output to a file; .output stdout to restore
  .views                list materialized views
  .schedules            list scheduled roll-ups and their status (CREATE SCHEDULE)
  .acl <table>          a table's owner and privileges, as the statements that recreate them
  .acl unverified       (DAEMON) list table_acls, with a digest of its rows
  .acl finalize <digest> (DAEMON) keep the rows that digest names, which this daemon cannot establish
  .acl discard          (DAEMON) remove them; see docs/authorization.md
  .access explain <identity>[/host] <table> [op]
                        what an identity may do to a table, and the rule that decides it
  .export [view]        Prometheus text exposition for a view (all views if omitted)
  .version              this build: release, revision, and component versions
  .quit                 exit

Diagnostics (current table, or an explicit one where noted):
  .stats [table]        storage stats (ads, segments, bytes)
  .indexes [table]      configured indexes (+ demand-based suggestions)
  .hot [table]          hot attributes (front-loaded in each ad)
  .schema [table]       the columnar accelerator's derived schema, field by field
  .schema fit [table]   whether that schema still fits the data (per-field escape rates)
  .schema groups [table] committed secondary schemas + their churn history (READ)
  .schema groups sample [table] candidate secondary schemas from a fresh sample
                        (needs ADMINISTRATOR or DAEMON)
  .schema require [table] attributes required in the schema whatever their presence rate
  .slow [table] [n]     costliest query shapes, ranked by total time (all tables by
                        default); each shape lists the slowest actual queries that
                        match it, which need DAEMON to see
  .slow reset [table]   clear the aggregation window (needs ADMINISTRATOR or DAEMON)
  .suggest [table]      index add/drop suggestions from observed demand
  .suggest -i [table]   review suggestions interactively and apply the accepted ones
  .explain <expr>       how the current table's planner would run a constraint
  .explain MATCH KEY '<k>' IN <req> TO <res>   how matchmaking one request would run

Management (needs ADMINISTRATOR or DAEMON). A leading [table] targets that table -- a mutable table
or an append-only history archive (e.g. .retrain history, .addindex history value
CompletionDate); with none, the current table:
  .addindex [table] value|categorical|text <attr>[, ...]  create an index
  .dropindex [table] [text] <attr>[, ...]                 drop an index
  .reindex [table|-all]                                rebuild indexes
  .addhot <attr>[, ...]                        pin hot attributes
  .refreshhot [-all] [<sampleMax> <topN>]      recompute the hot set
  .analyze [table|-all] [<topN>]               self-tune now: hot set + indexes + histograms
  .rewrite [table|-all]                        re-encode all ads with the hot set
  .schema require add|drop <attr>...           require/unrequire a schema attribute on the
                                               current table (then .schema rebuild)
  .schema rebuild [table] [<max> <topN>]       re-derive the columnar schema and rebuild
                                               every sealed segment's block (heavy)
  .compact [table|-all]                        reclaim dead space
  .retrain [table|-all] [<sampleMax>]          train/refresh ZSTD compression
  .rotate [table|-all]                         drop history segments outside retention now
  .retention [table] [maxSegments maxBytes [attr ageSecs]]
                                               show/set an archive's retention bounds
                                               (maxBytes takes a KiB/MiB/GiB suffix; 0=none)
  .truncate <table>                            empty a table (needs ADMINISTRATOR or
                                               DAEMON, destructive);
                                               a schedd-sync history archive is wiped and
                                               re-read from the history file by the sync
  .resync <jobs|history|epoch|exporter>        re-read/re-export a sync source from the start
                                               (needs DAEMON, non-destructive: heals a mirror
                                               or re-exports without wiping the target)
  .backup [path]                               write a snapshot now instead of waiting for
                                               the periodic timer (needs DAEMON); no path
                                               means the configured snapshot directory.
                                               Mutable tables only -- archives are not in it
  .verify [path]                               check snapshots against their manifests
                                               (size, then sha256); no path checks every
                                               snapshot in the configured directory
  .retire <schedd>                             federation hub: delete that AP's rows from
                                               jobs/syncstatus/federation_sources now (needs
                                               DAEMON; archives age out with retention)
  .memory [table]                              drop a table's on-disk backing, keeping
                                               its data in RAM only (needs ADMINISTRATOR
                                               or DAEMON)
  .timetravel on <window> [checkpoint] | off   enable/disable point-in-time queries on
                                               the current table (needs ADMINISTRATOR or
                                               DAEMON), e.g.
                                               .timetravel on 168h 1m
  (-all runs the command on every table)

Point-in-time query (when time travel is enabled):
  SELECT ... FROM <table> FOR SYSTEM_TIME AS OF '<ts>' WHERE ...
  (or the shorter "AS OF '<ts>'"); <ts> is RFC3339, "2006-01-02 15:04:05", or a
  relative look-back like '-1h'. Example:
  SELECT count(*) FROM jobs AS OF '-1h' WHERE JobStatus == 2
`
