// Command history-import pulls completed-job history from every schedd in a pool
// (selected by a requirements expression) into an htcondordb archive table, via
// remote condor_history. It is the out-of-process runner for one configured import
// job; the htcondordb daemon's importer manager launches and supervises it, though
// it also runs standalone.
//
//	history-import run -name <job> [-addr HOST:PORT] [-cursor-file PATH] [-debug]
//
// The named job's settings come from CONDOR_CONFIG
// (HTCONDORDB_HISTORY_IMPORT_<NAME>_*). Pool discovery and history queries
// authenticate from that same ambient config; the DB write connection resumes the
// CEDAR session the manager hands down via CONDOR_PRIVATE_INHERIT (or authenticates
// normally when run by hand).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/PelicanPlatform/classad/dbrpc"
	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/security"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/dbpeer"
	"github.com/htcondor/htcondordb/historyimport"
	"github.com/htcondor/htcondordb/locate"
)

// dbSessionCommand is the CEDAR command for htcondordb's multiplexed dbrpc
// session (command.DBSession). Duplicated here so this command need not import the
// htcondordb command package, matching kafkasync.
const dbSessionCommand = 74000

// statusBeatInterval is how often the runner refreshes its liveness beat. It must
// be well under the manager's liveness timeout so a healthy runner is never killed.
const statusBeatInterval = 20 * time.Second

// exitTableReadOnly is the exit status when the daemon refused a write because the
// target table belongs to another writer (dbrpc.ErrTableReadOnly). A supervisor must
// not restart on it: only a configuration change can fix it. Keep in sync with the
// daemon's importer manager.
const exitTableReadOnly = 3

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "history-import:", err)
		if errors.Is(err, dbrpc.ErrTableReadOnly) {
			os.Exit(exitTableReadOnly)
		}
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return usage()
	}
	switch os.Args[1] {
	case "run":
		return cmdRun(os.Args[2:])
	case "-h", "--help", "help":
		return usage()
	default:
		return fmt.Errorf("unknown subcommand %q (want run)", os.Args[1])
	}
}

func usage() error {
	fmt.Fprint(os.Stderr, `history-import — pull schedd history from a pool into htcondordb

  history-import run -name <job> [-addr HOST:PORT] [-cursor-file PATH] [-debug]

The job's settings come from CONDOR_CONFIG (HTCONDORDB_HISTORY_IMPORT_<NAME>_*).
-addr defaults to HTCONDORDB_ADDRESS_FILE / $(LOG)/.htcondordb_address / HTCONDORDB_HOST.
-cursor-file defaults to $(LOG)/history-import-<name>.cursors.json.
`)
	return nil
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	addr := fs.String("addr", "", "htcondordb address (host:port)")
	name := fs.String("name", "", "import job name (required)")
	cursorFile := fs.String("cursor-file", "", "path to the durable cursor file")
	skippedDir := fs.String("skipped-dir", "", "directory keeping records skipped because the database's archive append cannot carry them exactly, as an archive dropbox (default: history-import-<name>.skipped beside the cursor file)")
	statusFile := fs.String("status-file", "", "path to the status/liveness file (the manager sets this)")
	debug := fs.Bool("debug", false, "verbose logging")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *name == "" {
		return errors.New("run: -name required")
	}

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	cfg, err := config.NewWithOptions(config.ConfigOptions{Subsystem: "TOOL"})
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	// Resolve this job from the ambient config.
	jobs, err := historyimport.JobsFromConfig(cfg.Get)
	if err != nil {
		return err
	}
	var job historyimport.Job
	found := false
	for _, j := range jobs {
		if strings.EqualFold(j.Name, *name) {
			job, found = j, true
			break
		}
	}
	if !found {
		return fmt.Errorf("no import job named %q in HTCONDORDB_HISTORY_IMPORT", *name)
	}

	cursorPath := *cursorFile
	if cursorPath == "" {
		cursorPath = defaultCursorFile(cfg, job.Name)
	}
	cursors, err := historyimport.NewFileCursors(cursorPath)
	if err != nil {
		return err
	}
	skipped := *skippedDir
	if skipped == "" {
		skipped = filepath.Join(filepath.Dir(cursorPath), "history-import-"+job.Name+".skipped")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// The status beater publishes liveness + progress for the daemon's importer
	// manager. It runs for the whole process lifetime (across DB reconnects) so a
	// transient DB outage does not read as a wedged child.
	var beater *historyimport.StatusBeater
	if *statusFile != "" {
		beater = historyimport.NewStatusBeater(*statusFile)
		go beater.Run(ctx, statusBeatInterval)
	}

	// The DB write connection is re-dialed by the outer loop so a transient DB
	// outage backs off and reconnects rather than killing the importer.
	backoff := time.Second
	for ctx.Err() == nil {
		err := runJob(ctx, cfg, *addr, job, cursors, &historyimport.SkippedDropbox{Dir: skipped}, beater, log)
		if err == nil || ctx.Err() != nil {
			break // clean shutdown
		}
		if errors.Is(err, dbrpc.ErrTableReadOnly) {
			// Terminal: reconnecting writes to the same owned table again.
			return fmt.Errorf("job %q: table %q is owned by another writer in the daemon (schedd sync, replication, or a managed importer) and is read-only to this importer; point TABLE at another archive: %w",
				job.Name, job.Table, err)
		}
		log.Warn("history-import: stopped; reconnecting", "job", job.Name, "err", err)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
	return nil
}

// runJob dials the DB, builds the importer, and runs the job's loop until the DB
// connection drops (returns the error to reconnect) or ctx is cancelled (nil).
func runJob(ctx context.Context, cfg *config.Config, addrFlag string, job historyimport.Job, cursors historyimport.Cursors, skipped historyimport.SkipStore, beater *historyimport.StatusBeater, log *slog.Logger) error {
	client, cleanup, err := dial(ctx, cfg, addrFlag)
	if err != nil {
		return err
	}
	defer cleanup()

	src := historyimport.ScheddHistorySource{}
	if job.Source == historyimport.SourceEpoch {
		src.HistorySource = htcondor.HistorySourceJobEpoch
	}
	im := &historyimport.Importer{
		Disc:    historyimport.CollectorDiscovery{},
		Src:     src,
		W:       &historyimport.DBWriter{Client: client},
		Cur:     cursors,
		Skipped: skipped,
		Log:     log,
	}
	if beater != nil {
		im.OnCycle = beater.RecordCycle
	}
	log.Info("history-import: starting", "job", job.Name, "source", job.Source, "pool", job.Pool, "table", job.Table, "interval", job.Interval)
	return im.RunLoop(ctx, job)
}

// dial connects to the htcondordb daemon, resuming the manager-supplied inherited
// session when present, else authenticating normally.
func dial(ctx context.Context, cfg *config.Config, addrFlag string) (*dbrpc.Client, func(), error) {
	addr, err := resolveAddr(cfg, addrFlag)
	if err != nil {
		return nil, nil, err
	}
	sec, err := htcondor.GetSecurityConfig(cfg, dbSessionCommand, "CLIENT")
	if err != nil {
		return nil, nil, fmt.Errorf("building client security config: %w", err)
	}
	sec.Command = dbSessionCommand
	if sec.Authentication == security.SecurityOptional {
		sec.Authentication = security.SecurityPreferred
	}
	if sid := security.GetParentSessionID(); sid != "" {
		sec.SessionID = sid
		sec.SessionCache = security.GetSessionCache()
	}
	connCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	sec.WantSessionAttrs = dbrpc.ClientSessionAttrNames()
	cl, err := cedarclient.ConnectAndAuthenticate(connCtx, addr, sec)
	if err != nil {
		return nil, nil, fmt.Errorf("connecting to htcondordb at %s: %w", addr, err)
	}
	dbc := dbrpc.NewClient(dbrpc.NewCedarConn(ctx, cl.GetStream()),
		dbrpc.WithPeerSessionAttrs(dbpeer.Attrs(cl)))
	return dbc, func() { _ = dbc.Close(); _ = cl.Close() }, nil
}

// resolveAddr finds the daemon address: the flag, else package locate, which owns the knob
// precedence and the environment overrides for every client in the tree.
func resolveAddr(cfg *config.Config, addrFlag string) (string, error) {
	if addrFlag != "" {
		return addrFlag, nil
	}
	addr, err := locate.Daemon(cfg)
	if err != nil {
		return "", fmt.Errorf("%w -- or pass -addr", err)
	}
	return addr, nil
}

// defaultCursorFile places the cursor file under $(LOG) (writable by the importer's
// service user), one file per job.
func defaultCursorFile(cfg *config.Config, name string) string {
	dir, _ := cfg.Get("LOG")
	if dir == "" {
		dir = os.TempDir()
	}
	return filepath.Join(dir, "history-import-"+name+".cursors.json")
}
