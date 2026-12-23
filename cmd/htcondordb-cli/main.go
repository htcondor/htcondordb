// Command htcondordb-cli is an interactive SQL-like shell for an htcondordb
// daemon. It connects over CEDAR (authenticated and encrypted like any HTCondor
// client), then accepts SELECT / INSERT / UPDATE / DELETE against the ClassAd
// store. See package repl for the language.
//
// Usage:
//
//	htcondordb-cli                       # interactive, auto-locate the daemon
//	htcondordb-cli -addr '<host:port>'   # interactive against a specific daemon
//	htcondordb-cli -pool cm.example.com -name db.example.com   # locate via the collector
//	htcondordb-cli -e "SELECT COUNT(*) FROM ads"   # one-shot
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/chzyer/readline"

	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/userfunc"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/dbdir"
	"github.com/htcondor/htcondordb/dbpeer"
	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/locate"
	"github.com/htcondor/htcondordb/repl"
)

const usageText = `htcondordb-cli - interactive SQL-like shell and loader for an htcondordb daemon.

Usage:
  htcondordb-cli [flags]                 start an interactive shell
  htcondordb-cli [flags] -e "<sql>"      run one statement and exit
  htcondordb-cli [flags] load [-key A]   load a ClassAd stream from stdin
  htcondordb-cli fsck [-dir D] [-table T] check the database files on disk
  htcondordb-cli quarantine-copies -table T -identity A,B,... [-apply]
                                         set aside archive segments that only repeat records

Flags:
  -addr <host:port>   daemon address (default: HTCONDORDB_ADDRESS_FILE / HTCONDORDB_HOST,
                      from the environment or the configuration)
  -pool <host:port>   collector to locate the daemon through (default: COLLECTOR_HOST)
  -name <name>        daemon to locate in that pool, as a name or a host; required when
                      more than one database advertises there
  -e <sql>            execute one statement, print the result, and exit
  -format <mode>      output format for -e: table (default) | json | classad | classad-new
  -dialect <d>        how WHERE expressions are read: classad (default) | ansi. ansi matches
                      the Flight SQL endpoint -- string = is case-SENSITIVE, and a predicate
                      it cannot lower faithfully is refused rather than approximated
  -key-attr <name>    attribute holding each row's primary key (default: Key)
  -consistent         route writes through the raft cluster (consistent HA mode)
  -debug              log at DEBUG (default is WARNING; quiets library chatter)
  -h, -help           show this help

fsck subcommand:
  Reads the database's files directly and reports what is intact, what is damaged,
  and what is unreadable. It never writes, and it does not contact a daemon -- the
  situation it exists for is the one where the database will not open. Run it with
  the daemon stopped; a report taken while something is appending describes a moment
  that has already passed. Exits non-zero when any table is damaged.
  -dir <path>         database directory (default: HTCONDORDB_DIR, else $(SPOOL)/htcondordb)
  -table <name>       inspect only this table (e.g. jobs, or archives/history)

quarantine-copies subcommand:
  htcondordb-cli quarantine-copies -table audit -identity Source,StreamId,Seq,Type
  htcondordb-cli quarantine-copies -table audit -identity Source,StreamId,Seq,Type -apply
  htcondordb-cli quarantine-copies -restore <manifest> [-apply]
  Reads an archive table's segment files with htcondordb stopped, holding the daemon's lock
  on the database directory, and finds the segments whose every record has the same identity
  as a record in another kept segment. Those segments move, with their sidecars, under the
  archive's quarantine/ directory, which the store does not load. Dry run unless -apply.
  -dir <path>          database directory (default: HTCONDORDB_DIR, else $(SPOOL)/htcondordb,
                       from the configuration as the daemon reads it)
  -local-name <name>   the daemon's -local-name, so its <name>.-scoped configuration applies
  -table <name>        the archive table
  -identity <a,b,...>  attributes whose values together identify a record; required. The audit
                       archive htcondor-auditd writes: Source,StreamId,Seq,Type
  -apply               move the segments; a manifest of the moves is written to quarantine/ first
  -restore <manifest>  move the segments a manifest lists back (dry run unless -apply)

  Each identity attribute must be a string, integer, real or boolean literal (a number may
  have a leading minus); an expression is not evaluated.
  A segment is kept when it is unreadable, damaged, or empty; when any record does not decode,
  is not a whole ad, or lacks an identity attribute or has one that is not such a literal; when
  an identity repeats within it; or when one of its identities is in no other kept segment.
  Segments are considered lowest file number first. The shard's write target is never moved.
  Nothing moves while a kept segment names a dictionary that dicts/ does not hold. After the
  moves the archive is read again; if an identity, or any of the records the plan keeps, is
  missing, the segments are moved back and the command fails.
  -restore moves back whatever of the manifest is still under quarantine/, so it can be run
  again after an interruption; it moves nothing if a file is both there and in place, or in
  neither. A dictionary the daemon set aside in dicts/attic/ meanwhile is moved back with it.

load subcommand:
  condor_status -long        | htcondordb-cli load -table machines
  condor_status -any -long   | htcondordb-cli load -auto        # route by MyType
  condor_q -global -long     | htcondordb-cli load -table jobs -key GlobalJobId
  -table <name>       target table (default: ads); created if absent
  -auto               route each ad to a table named for its MyType
  -key <attr>         source attribute used as the primary key (default: Name)

arrow subcommand:
  htcondordb-cli arrow -table jobs -o jobs.arrows
  htcondordb-cli arrow -table history -where 'Owner == "alice"' | duckdb -c "..."
  -table <name>       table to export (default: ads)
  -o <file>           write the stream here (default: stdout, refused to a terminal)
  -where <expr>       export only the rows this constraint matches
  -limit <n>          export at most n rows

  Writes Arrow IPC: DuckDB reads it with read_arrow(), pyarrow with
  ipc.open_stream. A report of what got no column, and of any value altered
  or nulled to fit one, goes to stderr so it cannot corrupt the stream.

function subcommand:
  htcondordb-cli function list
  htcondordb-cli function register pctUsed -file pct.cas
  htcondordb-cli function register mean -kind wasm -file mean.wasm -arity 2
  htcondordb-cli function replace pctUsed -file pct2.cas
  htcondordb-cli function remove pctUsed
  -file <path>        the source: ClassAd Script text, or a .wasm module
  -kind <k>           script | wasm (default: wasm for a .wasm file, else script)
  -arity <n>          argument count; required for wasm, read off the def for a script
  -max-arity <n>      largest accepted count (-1 variadic); default: -arity

  User functions stored in the database, registered at start-up and callable from
  any query. A replacement may not change the argument count -- a compiled query
  has already captured it. Registering requires DAEMON or ADMINISTRATOR.

  -version            print version and exit

Interactive meta-commands: .tables .use .help .format .dialect .output .quit
  (type .help in the shell)

Language: SELECT / INSERT / UPDATE / DELETE with DISTINCT, aggregates
(COUNT/SUM/AVG/MIN/MAX), GROUP BY, HAVING, ORDER BY, LIMIT; INNER/LEFT/CROSS
JOIN and UNION [ALL] across tables; CREATE/DROP TABLE and CREATE/DROP INDEX.
WHERE, and a JOIN's ON, are ClassAd expressions (==, =?=, undefined,
regexp(), ...). Writing requires WRITE at the daemon.
`

// version is stamped at build time via `-ldflags "-X main.version=..."` (see the
// Makefile); it is "dev" for a plain `go build`.
var version = "dev"

func main() {
	// The shell's .version command reports this alongside the
	// component versions the toolchain embeds.
	repl.BuildVersion = version

	if err := run(); err != nil {
		// Damage found is a RESULT, not a failure to run: the report has already
		// described it in full, so exit non-zero without a second line that reads
		// like the command crashed.
		if !errors.Is(err, errDamageFound) {
			fmt.Fprintln(os.Stderr, "htcondordb-cli:", err)
		}
		os.Exit(1)
	}
}

func run() error {
	fs, err := parseFlags()
	if err != nil {
		return err
	}
	if fs.version {
		fmt.Println("htcondordb-cli", version)
		return nil
	}
	if fs.help {
		fmt.Print(usageText)
		return nil
	}

	// Default to WARNING so the CLI is quiet; -debug turns on DEBUG. This governs
	// the slog default the CEDAR client and other libraries log through.
	level := slog.LevelWarn
	if fs.debug {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	// Run as subsystem TOOL (like C++ command-line tools) so operator config scoped with
	// a TOOL. prefix -- e.g. TOOL.SEC_CLIENT_AUTHENTICATION_METHODS -- is honored. A bare
	// config.New() leaves the subsystem empty, which disables all <SUBSYS>.PARAM resolution.
	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "TOOL"})
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	// Subcommand: `fsck` inspects files on disk. It runs before the daemon is
	// located, because the case it exists for is the one where there is no daemon to
	// locate -- the database will not open.
	if len(fs.args) > 0 && fs.args[0] == "fsck" {
		dir := strings.TrimSpace(fs.fsckDir)
		if dir == "" && len(fs.args) > 1 {
			dir = fs.args[1] // allow `fsck <dir>` as well as `-dir <dir> fsck`
		}
		if dir == "" {
			dir = dbdir.Resolve(cfg)
		}
		damaged, err := runFsck(os.Stdout, dir, strings.TrimSpace(fs.loadTable))
		if err != nil {
			return err
		}
		if damaged > 0 {
			// Exit non-zero so this is usable from monitoring, without making damage
			// look like a failure to run.
			return errDamageFound
		}
		return nil
	}

	// Subcommand: `quarantine-copies` reads and moves an archive's files with the daemon
	// stopped, so like fsck it contacts no daemon.
	if len(fs.args) > 0 && fs.args[0] == quarantineCopiesCmd {
		return runQuarantineCommand(os.Stdout, fs)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Load the same user functions the daemon loads, into THIS process. Both kinds: a wasm module
	// and a ClassAd Script function are the same thing to a query.
	//
	// It is the same configuration and the same files, because a query is evaluated in two
	// places: a WHERE clause goes to the server as an expression, but a SELECT item is computed
	// here, over the records that came back. A function loaded only on the server would work in
	// one half of a query and be unknown in the other -- `WHERE f(x) > 1` fine, `SELECT f(x)`
	// an error -- which is not a distinction anyone writing SQL should have to know about.
	//
	// A failure is reported and does not stop the tool: a function that will not load breaks the
	// queries that call it, and refusing to start would break the ones that do not.
	if werr := userfunc.New(ctx, slog.Default()).Apply(cfg); werr != nil {
		slog.Warn("user functions not loaded; queries calling one will fail", "err", werr.Error())
	}

	addr, err := resolveAddress(ctx, cfg, fs)
	if err != nil {
		return err
	}

	// Subcommand: `load` ingests a ClassAd stream from stdin.
	if len(fs.args) > 0 && fs.args[0] == "load" {
		return runLoad(ctx, cfg, addr, fs)
	}

	// Subcommand: `arrow` writes a table out as an Arrow IPC stream.
	if len(fs.args) > 0 && fs.args[0] == "arrow" {
		return runArrow(ctx, cfg, addr, fs)
	}

	// Subcommand: `function` is the administrative path to the user functions stored in the
	// database -- register, replace, remove, list. It carries a file, which is why it is a
	// subcommand rather than a shell meta-command, and it is authorized at DAEMON or
	// ADMINISTRATOR rather than WRITE.
	if len(fs.args) > 0 && fs.args[0] == "function" {
		return runFunction(ctx, cfg, addr, fs.args[1:])
	}

	dbc, closeConn, err := connectDB(ctx, cfg, addr)
	if err != nil {
		return err
	}
	defer closeConn()

	execCfg := repl.ExecConfig{KeyAttr: fs.keyAttr}
	if fs.consistent {
		// Consistent mode: route writes through the raft cluster's DBControl
		// endpoint, following leader redirects. Reads still use the dbrpc session.
		execCfg.ApplyBatch = consistentWriter(ctx, cfg, addr)
	}
	// `.resync <target>`, `.retire <schedd>` (federation hub), and truncate/rotate/retention on a table a writer inside the daemon
	// owns, reach the daemon's sync managers over the DBSyncControl command.
	execCfg.SyncControl = syncControlClient(ctx, cfg, addr)
	// `.backup [path]` and `.verify [path]` reach the daemon over DBBackupControl. A backup reads
	// every mutable table, so it gets a much longer deadline than a control request.
	execCfg.Backup = backupControlClient(ctx, cfg, addr, "backup", 30*time.Minute)
	execCfg.Verify = backupControlClient(ctx, cfg, addr, "verify", 10*time.Minute)
	// CREATE SCHEDULE / DROP SCHEDULE reach the daemon over DBScheduleControl (ADMINISTRATOR).
	execCfg.ScheduleControl = scheduleControlClient(ctx, cfg, addr)
	// GRANT, REVOKE, ALTER TABLE ... OWNER TO, `.acl` and `.access explain` reach the daemon over
	// DBTableACL, which decides who may run each.
	execCfg.ACLControl = aclControlClient(ctx, cfg, addr)
	exec := repl.NewExecutor(dbc, execCfg)
	// Set before either path runs, so -dialect applies to a one-shot statement and is the
	// starting dialect of an interactive session (where `.dialect` can still change it).
	if derr := applyDialectFlag(exec, fs.dialect); derr != nil {
		return derr
	}

	// One-shot mode: -e, or statements passed as arguments.
	if oneShot := oneShotStatements(fs); oneShot != "" {
		res, err := exec.ExecString(oneShot)
		if err != nil {
			if h := repl.HintFor(err); h != "" {
				fmt.Fprintf(os.Stderr, "hint: %s\n", h)
			}
			return err
		}
		format := repl.FormatTable
		if fs.format != "" {
			format, err = repl.ParseFormat(fs.format)
			if err != nil {
				return err
			}
		}
		repl.FormatResult(os.Stdout, res, format)
		return nil
	}

	// Line input: a readline instance (arrow-key history + editing) on an
	// interactive terminal, else a plain scanner for piped input.
	readLine := repl.ScanLines(os.Stdin)
	if isInteractive() {
		rl, rlErr := readline.NewEx(&readline.Config{
			Prompt:          "htcondordb> ",
			HistoryFile:     historyFile(),
			InterruptPrompt: "^C",
			EOFPrompt:       "exit",
			HistoryLimit:    1000,
		})
		if rlErr == nil {
			defer func() { _ = rl.Close() }()
			readLine = func() (string, error) {
				line, err := rl.Readline()
				if err == readline.ErrInterrupt {
					// Ctrl-C abandons the current line and keeps the shell open.
					return "", nil
				}
				return line, err // io.EOF on Ctrl-D exits the loop
			}
		}
		fmt.Printf("Connected to htcondordb at %s. Type .help for help, .quit to exit.\n", addr)
	} else {
		// Piped input: Ctrl-C / SIGTERM cancels the loop cleanly (a readline
		// terminal handles Ctrl-C itself via ErrInterrupt).
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		go func() { <-sigCh; cancel() }()
	}

	err = repl.Run(ctx, exec, readLine, os.Stdout)
	if err == context.Canceled {
		return nil
	}
	return err
}

// historyFile is where the interactive shell persists command history
// ($HOME/.htcondordb_history), or "" if the home directory is unavailable.
func historyFile() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return ""
	}
	return filepath.Join(home, ".htcondordb_history")
}

type flags struct {
	addr       string
	pool       string // collector to locate the daemon through (-pool)
	name       string // daemon to locate in that pool (-name)
	keyAttr    string
	stmt       string
	consistent bool
	loadKey    string // `load`: source attribute used as the primary key
	format     string // one-shot output format (-format)
	dialect    string // how WHERE expressions are read (-dialect)
	loadTable  string // -table: `load`'s target table (default "ads"), or `fsck`'s filter
	loadAuto   bool   // `load`: route each ad to a table named for its MyType
	fsckDir    string // `fsck`: database directory to inspect (default: from config)
	arrowOut   string // `arrow`: file to write the Arrow IPC stream to (default: stdout)
	arrowWhere string // `arrow`: constraint restricting the exported rows
	arrowLimit int    // `arrow`: cap on exported rows (0 = all)
	help       bool
	debug      bool
	version    bool
	args       []string
}

// applyDialectFlag sets the executor's predicate dialect from -dialect; an empty name leaves
// the default.
//
// Extracted from run so the wiring is testable. A flag that parses into the struct and is never
// applied to the executor is a silent no-op -- the flag appears to work, every query keeps its
// old meaning, and nothing says so. That is exactly what a mutation of this call revealed when
// the only test checked that parseFlags stored the string.
func applyDialectFlag(exec *repl.Executor, name string) error {
	if name == "" {
		return nil
	}
	d, err := repl.ParseDialect(name)
	if err != nil {
		return err
	}
	exec.SetDialect(d)
	return nil
}

func parseFlags() (*flags, error) { return parseArgs(os.Args[1:]) }

// parseArgs reads the global flags; what it does not recognize is left in args, in order, for
// the statement or the subcommand. A flag that takes a value and has none is an error, not a
// flag silently ignored.
func parseArgs(args []string) (*flags, error) {
	f := &flags{}
	// Minimal hand-rolled flag handling so a bare statement can follow.
	var rest []string
	for i := 0; i < len(args); i++ {
		flag := args[i]
		value := func() (string, error) {
			if i+1 >= len(args) {
				return "", fmt.Errorf("%s needs a value", flag)
			}
			i++
			return args[i], nil
		}
		var dst *string
		switch flag {
		case "-addr", "--addr":
			dst = &f.addr
		case "-pool", "--pool":
			dst = &f.pool
		case "-dir", "--dir":
			dst = &f.fsckDir
		case "-name", "--name":
			dst = &f.name
		case "-e", "--execute":
			dst = &f.stmt
		case "-key-attr", "--key-attr":
			dst = &f.keyAttr
		case "-consistent", "--consistent":
			f.consistent = true
		case "-debug", "--debug":
			f.debug = true
		case "-key", "--key":
			dst = &f.loadKey
		case "-format", "--format":
			dst = &f.format
		case "-dialect", "--dialect":
			dst = &f.dialect
		case "-table", "--table":
			dst = &f.loadTable
		case "-o", "--o", "-out", "--out":
			dst = &f.arrowOut
		case "-where", "--where":
			dst = &f.arrowWhere
		case "-limit", "--limit":
			v, err := value()
			if err != nil {
				return nil, err
			}
			n, err := strconv.Atoi(v)
			if err != nil {
				return nil, fmt.Errorf("%s %q: not an integer", flag, v)
			}
			f.arrowLimit = n
		case "-auto", "--auto":
			f.loadAuto = true
		case "-version", "--version":
			f.version = true
		case "-h", "-help", "--help":
			f.help = true
		default:
			rest = append(rest, flag)
		}
		if dst != nil {
			v, err := value()
			if err != nil {
				return nil, err
			}
			*dst = v
		}
	}
	f.args = rest
	return f, nil
}

func oneShotStatements(f *flags) string {
	if strings.TrimSpace(f.stmt) != "" {
		return f.stmt
	}
	if len(f.args) > 0 {
		return strings.Join(f.args, " ")
	}
	return ""
}

// collectorLookupTimeout bounds the -pool/-name query. The collector answers in milliseconds
// when it is up; this is only here so an unreachable one fails with its own message instead of
// hanging before the shell ever prints a prompt.
const collectorLookupTimeout = 20 * time.Second

// resolveAddress decides which daemon this invocation talks to. Three ways name one, in
// descending order of directness: -addr is the address itself; -pool/-name ask a collector,
// the way condor_status and friends locate a daemon; otherwise the daemon is whichever one
// this host is configured for. Resolved once -- the CLI is short-lived and does not reconnect.
func resolveAddress(ctx context.Context, cfg *config.Config, fs *flags) (string, error) {
	named := fs.pool != "" || fs.name != ""
	if fs.addr != "" {
		if named {
			// Both name a daemon, and they can name different ones. Refuse rather than
			// silently honoring one: the query would run somewhere the user did not ask for.
			return "", fmt.Errorf("-addr and -pool/-name both name a daemon; pass one")
		}
		return fs.addr, nil
	}
	if named {
		lookupCtx, cancel := context.WithTimeout(ctx, collectorLookupTimeout)
		defer cancel()
		return locate.DaemonInPool(lookupCtx, cfg, fs.pool, fs.name)
	}
	return locateDaemon(cfg)
}

// locateDaemon resolves the daemon's command address through package locate, so this CLI,
// the Python driver and history-import all agree on where the daemon is and on which
// environment variables redirect them.
func locateDaemon(cfg *config.Config) (string, error) {
	addr, err := locate.Daemon(cfg)
	if err != nil {
		return "", fmt.Errorf("%w -- or pass -addr, or -pool/-name to find it through a collector", err)
	}
	return addr, nil
}

func getConfig(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return v
}

// connectDB opens an authenticated DBSession and returns a dbrpc client plus a
// cleanup that closes it and the underlying CEDAR connection.
func connectDB(ctx context.Context, cfg *config.Config, addr string) (*dbrpc.Client, func(), error) {
	sec, err := htcondor.GetSecurityConfig(cfg, command.DBSession, "CLIENT")
	if err != nil {
		return nil, nil, fmt.Errorf("building client security config: %w", err)
	}
	sec.Command = command.DBSession
	// Prefer authentication so the client maps to its user (e.g. via FS) and can
	// be authorized for WRITE; OPTIONAL on both ends would negotiate to no auth,
	// leaving the connection anonymous and read-only. PREFERRED still connects
	// (read-only) when no method is mutually available.
	if sec.Authentication == security.SecurityOptional {
		sec.Authentication = security.SecurityPreferred
	}

	connCtx, connCancel := context.WithTimeout(ctx, 30*time.Second)
	defer connCancel()
	sec.WantSessionAttrs = dbrpc.ClientSessionAttrNames()
	cl, err := cedarclient.ConnectAndAuthenticate(connCtx, addr, sec)
	if err != nil {
		return nil, nil, fmt.Errorf("connecting to %s: %w", addr, err)
	}
	dbc := dbrpc.NewClient(dbrpc.NewCedarConn(ctx, cl.GetStream()),
		dbrpc.WithPeerSessionAttrs(dbpeer.Attrs(cl)))
	cleanup := func() { _ = dbc.Close(); _ = cl.Close() }
	return dbc, cleanup, nil
}

// runLoad ingests a ClassAd stream (native `condor_status -long` / `condor_q
// -long` output, ads separated by blank lines) from stdin into the store. Each
// ad is keyed by the -key attribute (default "Name"); that value is also stamped
// into the row's "Key" attribute so the REPL can address it.
// maxLoadReconnects bounds how many times a load batch reconnects and replays after
// a dropped connection before giving up.
const maxLoadReconnects = 8

func runLoad(ctx context.Context, cfg *config.Config, addr string, fs *flags) error {
	dbc, closeConn, err := connectDB(ctx, cfg, addr)
	if err != nil {
		return err
	}
	// closeConn is reassigned when a batch reconnects below, so defer through the
	// variable rather than capturing the original.
	defer func() { closeConn() }()

	defaultTable := fs.loadTable
	if defaultTable == "" {
		defaultTable = dbrpc.DefaultTable
	}
	// tableFor decides each ad's table: by MyType with -auto, else the fixed table.
	tableFor := func(ad *classad.ClassAd) string { return defaultTable }
	if fs.loadAuto {
		tableFor = func(ad *classad.ClassAd) string { return tableForType(ad, defaultTable) }
	}

	// Each batch commits idempotently: a per-run id plus a batch counter form a
	// stable idempotency key, so a batch replayed after a mid-load connection drop
	// applies exactly once (the server deduplicates it). This is the general-purpose
	// CommitIdempotent path -- a bulk load's inserts are not idempotent-by-key, so
	// exactly-once matters here, unlike the collector's ad store (which opts out).
	var runID [8]byte
	_, _ = rand.Read(runID[:])
	runTag := hex.EncodeToString(runID[:])
	batchSeq := 0

	// Per-table batch commit: ensure the table exists (once), then commit the ads,
	// reconnecting and replaying the batch (same idempotency key) on a dropped
	// connection.
	created := map[string]bool{}
	commit := func(table string, ops []repl.WriteOp) error {
		batchSeq++
		idemKey := fmt.Sprintf("cli-load-%s-%d", runTag, batchSeq)
		backoff := 100 * time.Millisecond
		for attempt := 0; ; attempt++ {
			err := func() error {
				if !created[table] {
					if e := dbc.CreateTable(ctx, table); e != nil {
						return e
					}
					created[table] = true
				}
				tx, e := dbc.BeginTable(ctx, table)
				if e != nil {
					return e
				}
				for _, op := range ops {
					if e := tx.NewClassAd(ctx, op.Key, op.Value); e != nil {
						_ = tx.Abort(ctx)
						return e
					}
				}
				return tx.CommitIdempotent(ctx, idemKey)
			}()
			if err == nil {
				return nil
			}
			// Retry only a dropped connection: replaying the batch under the same
			// idempotency key is exactly-once. Reconnect and try again, bounded.
			if !errors.Is(err, dbrpc.ErrConnClosed) || attempt >= maxLoadReconnects {
				return err
			}
			closeConn()
			if ndbc, nclose, derr := connectDB(ctx, cfg, addr); derr == nil {
				dbc, closeConn = ndbc, nclose
			}
			time.Sleep(backoff)
			if backoff *= 2; backoff > 2*time.Second {
				backoff = 2 * time.Second
			}
		}
	}

	srcKey := fs.loadKey
	if srcKey == "" {
		srcKey = "Name"
	}
	loaded, skipped, perTable, err := loadAds(os.Stdin, srcKey, tableFor, 200, commit)
	fmt.Printf("loaded %d ads (%d skipped for a missing %s key)\n", loaded, skipped, srcKey)
	if fs.loadAuto || fs.loadTable != "" {
		for t, n := range perTable {
			fmt.Printf("  %s: %d\n", t, n)
		}
	}
	return err
}

// tableForType maps an ad's MyType to a table name (lowercased and pluralized:
// Machine -> machines, Job -> jobs), falling back to fallback for a missing or
// unusable type.
func tableForType(ad *classad.ClassAd, fallback string) string {
	v := ad.EvaluateAttr("MyType")
	if !v.IsString() {
		return fallback
	}
	mt, _ := v.StringValue()
	if mt == "" {
		return fallback
	}
	name := strings.ToLower(mt)
	if !strings.HasSuffix(name, "s") {
		name += "s"
	}
	if !db.ValidTableName(name) {
		return fallback
	}
	return name
}

// loadAds reads blank-line-separated old-ClassAd blocks, keys each by srcKey,
// stamps a matching Key attribute, routes it to tableFor(ad), and commits per
// table in batches of batchSize. perTable counts loaded ads per table.
func loadAds(in io.Reader, srcKey string, tableFor func(*classad.ClassAd) string, batchSize int,
	commit func(table string, ops []repl.WriteOp) error) (loaded, skipped int, perTable map[string]int, err error) {

	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	perTable = map[string]int{}
	batches := map[string][]repl.WriteOp{}
	var block strings.Builder

	flush := func(table string) error {
		ops := batches[table]
		if len(ops) == 0 {
			return nil
		}
		if err := commit(table, ops); err != nil {
			return err
		}
		loaded += len(ops)
		perTable[table] += len(ops)
		batches[table] = ops[:0]
		return nil
	}
	flushAll := func() error {
		for table := range batches {
			if err := flush(table); err != nil {
				return err
			}
		}
		return nil
	}

	emit := func(text string) error {
		if strings.TrimSpace(text) == "" {
			return nil
		}
		ad, perr := classad.ParseOld(text)
		if perr != nil {
			skipped++
			return nil // skip an unparseable block rather than abort the whole load
		}
		key := keyString(ad.EvaluateAttr(srcKey))
		if key == "" {
			skipped++
			return nil
		}
		adText := text
		if _, ok := ad.Lookup("Key"); !ok {
			adText = strings.TrimRight(text, "\n") + "\nKey = " + quoteClassAd(key) + "\n"
		}
		table := tableFor(ad)
		batches[table] = append(batches[table], repl.WriteOp{Kind: repl.WNewClassAd, Key: key, Value: adText})
		if len(batches[table]) >= batchSize {
			return flush(table)
		}
		return nil
	}

	for sc.Scan() {
		line := sc.Text()
		if strings.TrimSpace(line) == "" { // blank line terminates an ad
			if e := emit(block.String()); e != nil {
				return loaded, skipped, perTable, e
			}
			block.Reset()
			continue
		}
		block.WriteString(line)
		block.WriteByte('\n')
	}
	if e := sc.Err(); e != nil {
		return loaded, skipped, perTable, e
	}
	if e := emit(block.String()); e != nil { // trailing ad with no final blank line
		return loaded, skipped, perTable, e
	}
	return loaded, skipped, perTable, flushAll()
}

// keyString renders a key attribute value as a db key string.
func keyString(v classad.Value) string {
	if v.IsString() {
		s, _ := v.StringValue()
		return s
	}
	if v.IsUndefined() || v.IsError() {
		return ""
	}
	return v.String()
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
		default:
			sb.WriteRune(r)
		}
	}
	sb.WriteByte('"')
	return sb.String()
}

// syncControlClient builds a repl.SyncControl that sends one DBSyncControl request to the
// connected daemon (the one running the sync): a {Action, Target, Args} ClassAd. It returns the
// server's Note, or its Error as the error.
func syncControlClient(ctx context.Context, cfg *config.Config, addr string) func(action, target string, args []string) (string, error) {
	return func(action, target string, args []string) (string, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBSyncControl, "CLIENT")
		if err != nil {
			return "", err
		}
		sec.Command = command.DBSyncControl
		dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		cl, err := cedarclient.ConnectAndAuthenticate(dctx, addr, sec)
		if err != nil {
			return "", fmt.Errorf("connecting to %s: %w", addr, err)
		}
		defer func() { _ = cl.Close() }()
		s := cl.GetStream()
		req := classad.New()
		req.InsertAttrString("Action", action)
		req.InsertAttrString("Target", target)
		if len(args) > 0 {
			req.InsertAttrString("Args", strings.Join(args, " "))
		}
		out := message.NewMessageForStream(s)
		if err := out.PutClassAd(dctx, req); err != nil {
			return "", err
		}
		if err := out.FinishMessage(dctx); err != nil {
			return "", err
		}
		respAd, err := message.NewMessageFromStream(s).GetClassAd(dctx)
		if err != nil {
			return "", err
		}
		if ok, _ := respAd.EvaluateAttrBool("Ok"); !ok {
			msg, _ := respAd.EvaluateAttrString("Error")
			if msg == "" {
				msg = action + " failed"
			}
			return "", fmt.Errorf("%s", msg)
		}
		note, _ := respAd.EvaluateAttrString("Note")
		return note, nil
	}
}

// consistentWriter builds a repl.ApplyBatch that submits write batches to the
// consistent-mode cluster via the DBControl command, following leader redirects.
func consistentWriter(ctx context.Context, cfg *config.Config, addr string) func([]repl.WriteOp) error {
	exchange := func(ectx context.Context, target string, req *classad.ClassAd) (*classad.ClassAd, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBControl, "CLIENT")
		if err != nil {
			return nil, err
		}
		sec.Command = command.DBControl
		cl, err := cedarclient.ConnectAndAuthenticate(ectx, target, sec)
		if err != nil {
			return nil, err
		}
		defer func() { _ = cl.Close() }()
		s := cl.GetStream()
		out := message.NewMessageForStream(s)
		if err := out.PutClassAd(ectx, req); err != nil {
			return nil, err
		}
		if err := out.FinishMessage(ectx); err != nil { // flush the frame (EOM); PutClassAd only buffers
			return nil, err
		}
		return message.NewMessageFromStream(s).GetClassAd(ectx)
	}

	cc := consistent.NewControlClient(addr, exchange)
	return func(ops []repl.WriteOp) error {
		b := consistent.NewBatch()
		for _, op := range ops {
			switch op.Kind {
			case repl.WNewClassAd:
				b.NewClassAd(op.Key, op.Value)
			case repl.WSetAttribute:
				b.SetAttribute(op.Key, op.Name, op.Value)
			case repl.WDestroyClassAd:
				b.DestroyClassAd(op.Key)
			}
		}
		return cc.Apply(ctx, b)
	}
}

func isInteractive() bool {
	fi, err := os.Stdin.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}

// backupControlClient dials the daemon's DBBackupControl command and renders the response for the
// REPL. action is "backup" or "verify"; path may be empty.
//
// The timeout is generous because a snapshot of a large database is not a quick request -- it
// reads every mutable table -- and the operator asking for one before an upgrade would rather wait
// than be told the connection timed out while the daemon is still writing the file.
func backupControlClient(ctx context.Context, cfg *config.Config, addr string, action string, timeout time.Duration) func(path string) (string, error) {
	return func(path string) (string, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBBackupControl, "CLIENT")
		if err != nil {
			return "", err
		}
		sec.Command = command.DBBackupControl
		dctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		cl, err := cedarclient.ConnectAndAuthenticate(dctx, addr, sec)
		if err != nil {
			return "", fmt.Errorf("connecting to %s: %w", addr, err)
		}
		defer func() { _ = cl.Close() }()
		s := cl.GetStream()
		req := classad.New()
		req.InsertAttrString("Action", action)
		if path != "" {
			req.InsertAttrString("Path", path)
		}
		out := message.NewMessageForStream(s)
		if err := out.PutClassAd(dctx, req); err != nil {
			return "", err
		}
		if err := out.FinishMessage(dctx); err != nil {
			return "", err
		}
		respAd, err := message.NewMessageFromStream(s).GetClassAd(dctx)
		if err != nil {
			return "", err
		}
		if ok, _ := respAd.EvaluateAttrBool("Ok"); !ok {
			msg, _ := respAd.EvaluateAttrString("Error")
			// A verify that found damage answers Ok=false with no Error: the detail is the report.
			if detail, _ := respAd.EvaluateAttrString("Detail"); msg == "" && detail != "" {
				return "", fmt.Errorf("%s", strings.TrimRight(detail, "\n"))
			}
			if msg == "" {
				msg = action + " failed"
			}
			return "", fmt.Errorf("%s", msg)
		}
		return renderBackupResponse(action, respAd), nil
	}
}

// scheduleControlClient dials the daemon's DBScheduleControl command for CREATE SCHEDULE and
// DROP SCHEDULE and returns the daemon's Note.
func scheduleControlClient(ctx context.Context, cfg *config.Config, addr string) func(repl.ScheduleRequest) (string, error) {
	return func(r repl.ScheduleRequest) (string, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBScheduleControl, "CLIENT")
		if err != nil {
			return "", err
		}
		sec.Command = command.DBScheduleControl
		dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		cl, err := cedarclient.ConnectAndAuthenticate(dctx, addr, sec)
		if err != nil {
			return "", fmt.Errorf("connecting to %s: %w", addr, err)
		}
		defer func() { _ = cl.Close() }()
		s := cl.GetStream()
		req := classad.New()
		req.InsertAttrString("Action", r.Action)
		req.InsertAttrString("Name", r.Name)
		if r.Action == "create" {
			req.InsertAttrString("Every", r.EveryText)
			req.InsertAttrString("Statement", r.Statement)
			req.InsertAttrString("Dialect", r.Dialect)
		}
		out := message.NewMessageForStream(s)
		if err := out.PutClassAd(dctx, req); err != nil {
			return "", err
		}
		if err := out.FinishMessage(dctx); err != nil {
			return "", err
		}
		respAd, err := message.NewMessageFromStream(s).GetClassAd(dctx)
		if err != nil {
			return "", err
		}
		if ok, _ := respAd.EvaluateAttrBool("Ok"); !ok {
			msg, _ := respAd.EvaluateAttrString("Error")
			if msg == "" {
				msg = r.Action + " schedule failed"
			}
			return "", fmt.Errorf("%s", msg)
		}
		note, _ := respAd.EvaluateAttrString("Note")
		return note, nil
	}
}

// renderBackupResponse turns the daemon's response ad into the lines the REPL prints.
func renderBackupResponse(action string, respAd *classad.ClassAd) string {
	var b strings.Builder
	if action == "verify" {
		checked, _ := respAd.EvaluateAttrInt("Checked")
		good, _ := respAd.EvaluateAttrInt("Good")
		bad, _ := respAd.EvaluateAttrInt("Bad")
		unver, _ := respAd.EvaluateAttrInt("Unverifiable")
		if detail, _ := respAd.EvaluateAttrString("Detail"); detail != "" {
			b.WriteString(detail)
		}
		fmt.Fprintf(&b, "%d checked, %d ok, %d damaged, %d unverifiable\n", checked, good, bad, unver)
		return b.String()
	}
	file, _ := respAd.EvaluateAttrString("File")
	bytes, _ := respAd.EvaluateAttrInt("Bytes")
	secs, _ := respAd.EvaluateAttrReal("DurationSeconds")
	sum, _ := respAd.EvaluateAttrString("SHA256")
	fmt.Fprintf(&b, "wrote %s (%d bytes) in %.1fs\n", file, bytes, secs)
	if sum != "" {
		fmt.Fprintf(&b, "sha256 %s\n", sum)
	}
	if tables, _ := respAd.EvaluateAttrString("Tables"); tables != "" {
		fmt.Fprintf(&b, "tables: %s\n", tables)
	}
	// The snapshot holds mutable tables only. Saying so in the artifact's own report is the point
	// at which an operator learns their history is not in this file.
	if skipped, _ := respAd.EvaluateAttrString("SkippedArchives"); skipped != "" {
		fmt.Fprintf(&b, "NOT in this snapshot (archives -- back these up separately): %s\n", skipped)
	}
	return b.String()
}

// aclControlClient dials the daemon's DBTableACL command for the table ACL statements and
// questions. A daemon without the command answers that ACL statements are not supported.
func aclControlClient(ctx context.Context, cfg *config.Config, addr string) func(repl.ACLRequest) (repl.ACLResponse, error) {
	return func(r repl.ACLRequest) (repl.ACLResponse, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBTableACL, "CLIENT")
		if err != nil {
			return repl.ACLResponse{}, err
		}
		sec.Command = command.DBTableACL
		dctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		cl, err := cedarclient.ConnectAndAuthenticate(dctx, addr, sec)
		if err != nil {
			var ae *security.AuthorizationError
			if errors.As(err, &ae) && ae.ReturnCode == "CMD_NOT_FOUND" {
				return repl.ACLResponse{}, repl.ErrACLUnsupported
			}
			return repl.ACLResponse{}, fmt.Errorf("connecting to %s: %w", addr, err)
		}
		defer func() { _ = cl.Close() }()
		s := cl.GetStream()
		out := message.NewMessageForStream(s)
		if err := out.PutClassAd(dctx, aclRequestAd(r)); err != nil {
			return repl.ACLResponse{}, err
		}
		if err := out.FinishMessage(dctx); err != nil {
			return repl.ACLResponse{}, err
		}
		respAd, err := message.NewMessageFromStream(s).GetClassAd(dctx)
		if err != nil {
			return repl.ACLResponse{}, err
		}
		if ok, _ := respAd.EvaluateAttrBool("Ok"); !ok {
			msg, _ := respAd.EvaluateAttrString("Error")
			if code, _ := respAd.EvaluateAttrString("Code"); code != "" {
				msg += " [" + code + "]"
			}
			if msg == "" {
				msg = r.Action + " failed"
			}
			return repl.ACLResponse{}, fmt.Errorf("%s", msg)
		}
		var resp repl.ACLResponse
		resp.Note, _ = respAd.EvaluateAttrString("Note")
		resp.Text, _ = respAd.EvaluateAttrString("Text")
		return resp, nil
	}
}

// aclRequestAd is the DBTableACL request for r.
func aclRequestAd(r repl.ACLRequest) *classad.ClassAd {
	req := classad.New()
	req.InsertAttrString("Action", r.Action)
	set := func(name string, v []string) {
		if len(v) > 0 {
			_ = req.Set(name, v)
		}
	}
	set("Tables", r.Tables)
	set("Privileges", r.Privileges)
	set("Principals", r.Principals)
	for name, v := range map[string]string{"OwnerTo": r.OwnerTo, "Statement": r.Statement, "Table": r.Table,
		"Identity": r.Identity, "Host": r.Host, "Op": r.Op, "Digest": r.Digest} {
		if v != "" {
			req.InsertAttrString(name, v)
		}
	}
	r.AddRowSecurityAttrs(req)
	return req
}
