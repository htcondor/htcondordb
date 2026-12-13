package repl

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/collections/vm"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/htcondordb/watchfeed"
)

// DefaultKeyAttr is the attribute a row's primary key is stored under when none
// is configured.
const DefaultKeyAttr = "Key"

// DefaultTable is the table the shell starts on and targets when none is named.
const DefaultTable = dbrpc.DefaultTable

// ExecConfig configures an Executor.
type ExecConfig struct {
	// KeyAttr is the ad attribute that carries a row's primary key (the db key).
	// Defaults to DefaultKeyAttr. INSERT stamps the key here; UPDATE and DELETE
	// recover a matched row's key from it.
	KeyAttr string

	// GenKey generates a key for an INSERT that does not supply the key column.
	// Defaults to a monotonic "row-<n>" generator.
	GenKey func() string

	// ApplyBatch, if set, replaces the local dbrpc transaction as the write path:
	// INSERT/UPDATE/DELETE build a batch of WriteOps and hand it to ApplyBatch
	// instead of committing over the dbrpc session. This routes writes through a
	// consistent-mode cluster (the CLI wires it to a consistent.ControlClient that
	// proposes the batch to raft and follows leader redirects). Reads still use
	// the dbrpc client. When nil, writes commit locally over dbrpc.
	ApplyBatch func([]WriteOp) error

	// Resync, if set, backs the `.resync <target>` command: it asks the daemon to re-read/re-export
	// a sync source (a schedd-sync tailer "jobs"/"history", or an exporter by name) from the start.
	// The CLI wires it to a DBSyncControl dial. When nil, `.resync` falls back to SyncControl,
	// and reports it is unavailable when both are nil.
	Resync func(target string) error

	// Backup, if set, backs `.backup [path]`: it asks the daemon to write a snapshot now rather
	// than at the next tick of the periodic timer. It returns the daemon's rendered report. The
	// CLI wires it to a DBBackupControl dial. When nil, `.backup` reports it is unavailable.
	Backup func(path string) (string, error)

	// Verify, if set, backs `.verify [path]`: it asks the daemon to check snapshots against their
	// sidecar manifests. An empty path checks every snapshot in the configured snapshot directory.
	Verify func(path string) (string, error)

	// SyncControl, if set, sends one DBSyncControl request (Action, Target, space-joined Args)
	// to the daemon and returns its Note. It is how the session reaches a table's owner: the
	// data-removing admin actions on an owned table (truncate, rotate, retention.set), which the
	// dbrpc session refuses with dbrpc.ErrTableReadOnly, are re-sent here, and "owner" explains a
	// refused write. The CLI wires it to a DBSyncControl dial (DAEMON-authorized).
	SyncControl func(action, target string, args []string) (string, error)

	// ScheduleControl, if set, carries CREATE SCHEDULE and DROP SCHEDULE to the daemon, which
	// validates, stores and runs them, and returns its Note. The CLI wires it to a
	// DBScheduleControl dial (ADMINISTRATOR). When nil, both statements report that schedules
	// are not available on this connection.
	ScheduleControl func(req ScheduleRequest) (string, error)

	// ACLControl, if set, carries the table ACL statements (GRANT, REVOKE, ALTER TABLE ... OWNER
	// TO) and the questions `.acl` and `.access explain` ask to the daemon, which decides them.
	// The CLI wires it to a DBTableACL dial. When nil, they report ErrACLUnsupported.
	ACLControl func(req ACLRequest) (ACLResponse, error)

	// Retire, if set, backs the `.retire <schedd>` command on a federation hub: it deletes the
	// named source's rows from the hub's mutable tables. When nil, `.retire` falls back to
	// SyncControl, and reports it is unavailable when both are nil.
	Retire func(schedd string) error

	// ServerSideJoin forces the store to pair a join's rows whenever the statement's shape
	// can be sent at all, whatever the conditional below would have chosen. It is the
	// long-standing spelling of JoinPlacement: JoinPlacementStore, kept because it is what
	// existing configurations set; the two are read together and either one forces the store.
	//
	// It also skips the handshake check, so it reaches a store that serves the join opcode
	// without advertising it. A store that refuses the opcode still falls back to pairing
	// here, so forcing it on cannot fail a statement.
	ServerSideJoin bool

	// JoinPlacement overrides where a join's rows are paired. The zero value decides per
	// statement from the expansion factor and the link (see joinplace.go); the other two
	// force one arm or the other, in both directions, for an operator who has measured their
	// own deployment and disagrees.
	JoinPlacement JoinPlacement

	// AttrNDV, if set, reports how many distinct values a table's attribute takes, from index
	// metadata rather than by reading records. It is what lets the key-batch decision price
	// the half of its trade that the ratio of two table sizes cannot see: a join key the right
	// side repeats many times, where narrowing the scan to the left side's keys excludes
	// nothing and the constraint is paid for nothing (see joinbatch.go).
	//
	// A FUNCTION rather than a client call because this is not on the wire. The store computes
	// it from per-segment index summaries -- db.Catalog.AttrNDV -- and no dbrpc opcode carries
	// it, so a session reaching a store over a connection has no way to ask and leaves this
	// nil. Nil is a supported state and not a degraded one: the decision then rests on the key
	// count and the right side's size alone, which is what it rested on before NDV existed.
	// The alternative on offer over the wire, COUNT(DISTINCT), is a scan, and a planning
	// decision that scans the table it is deciding whether to scan is worse than not deciding.
	AttrNDV func(table, attr string) (collections.NDVEstimate, bool)

	// LinkCapacityMbps is how much bandwidth this session's connection to the store has, in
	// megabits per second. It describes the LINK, not the join: it is the one input the
	// placement decision cannot learn by asking the store, because it is a property of the
	// deployment rather than of the statement or the data.
	//
	// Zero means unstated, and an unstated link is assumed to carry
	// defaultLinkCapacityMbps. Raising it moves the placement decision towards the store,
	// which is faster but ships more whenever a join expands; the reasoning, and what each
	// capacity was measured to do, is in joinplace.go.
	LinkCapacityMbps int

	// MaxInListValues bounds the distinct values a subquery predicate will inline into the
	// outer query's constraint before refusing. Zero means defaultMaxInListValues. See
	// subqueryexec.go for what the cap is protecting against.
	MaxInListValues int
}

// WriteKind identifies a mutation in a write batch.
type WriteKind int

const (
	// WNewClassAd stores Value (old-ClassAd text) under Key.
	WNewClassAd WriteKind = iota
	// WSetAttribute sets Key's attribute Name to the ClassAd expression Value.
	WSetAttribute
	// WDestroyClassAd removes Key.
	WDestroyClassAd
)

// WriteOp is one mutation produced by an INSERT/UPDATE/DELETE.
type WriteOp struct {
	Kind  WriteKind
	Key   string
	Name  string
	Value string
}

// Executor runs parsed statements against a dbrpc client.
type Executor struct {
	c          *dbrpc.Client
	keyAttr    string
	genKey     func() string
	applyBatch func([]WriteOp) error
	resync     func(target string) error
	backup     func(path string) (string, error)
	verify     func(path string) (string, error)
	syncCtl    func(action, target string, args []string) (string, error)
	retire     func(schedd string) error
	schedCtl   func(req ScheduleRequest) (string, error)
	aclCtl     func(req ACLRequest) (ACLResponse, error)
	// maxInList caps the values a subquery predicate inlines (see ExecConfig.MaxInListValues).
	maxInList int
	// storeArmTakesRenderedReply lets the store arm take the RENDERED joined-row reply on
	// its first attempt, which the measurement otherwise rules out (see
	// BenchmarkSubqueryArms and trySubqueryStoreArm's allowText).
	//
	// It exists for the differential test. Against a store that cannot serve wire rows for
	// a semi join the store arm is never taken at all, so the test that holds the two arms
	// to the same rows would compare the membership arm with itself -- which is exactly
	// what its first version did.
	storeArmTakesRenderedReply bool
	// serverJoin forces a join into the store (see ExecConfig.ServerSideJoin), placement
	// overrides the per-statement decision (ExecConfig.JoinPlacement), and linkMbps is the
	// capacity that decision prices the extra bytes against (ExecConfig.LinkCapacityMbps).
	serverJoin bool
	placement  JoinPlacement
	linkMbps   int
	// attrNDV is the session's statistics source for distinct-value counts, and is nil when
	// it has none. See ExecConfig.AttrNDV.
	attrNDV ndvSource

	// rowCounts memoizes the cheap whole-table row counts one statement asks for, so the
	// placement decision and the key-batch decision that follows it do not each pay a round
	// trip for the same number. Held for one statement only -- execJoin installs it and
	// clears it -- because a count is a fact about the store at a moment, not a fact about
	// the table.
	rowCounts map[string]int

	// dialect selects how a predicate's expressions are read: as ClassAd expressions (the
	// default and the historical behaviour) or lowered from ANSI SQL as the Flight SQL
	// endpoint does. See dialect.go for why the two differ.
	dialect Dialect

	// wireRowsOff forces reads onto the old-ClassAd text path even where the wire-form
	// relay would serve them. It exists so a test can run the same query over both
	// transports and compare, and as an escape hatch if a wire row ever decodes wrong in
	// the field. Not settable from config.
	wireRowsOff bool

	// explain, when non-nil, collects execution-phase timings and row counts during an
	// EXPLAIN ANALYZE run of a SELECT (set by execExplain, read back to render the report).
	explain *explainTrace

	// archives caches the set of append-only (history) table names, so a SELECT can be routed
	// to the archive query path -- archives are not mutable tables and the regular query op
	// does not resolve them. Loaded lazily; archivesOK gates a successful load so a transient
	// list error just retries next time.
	archives   map[string]bool
	archivesOK bool

	// numericOrderCols caches, per table, the attributes that are safe and efficient to order by
	// on the server: value-indexed / zone-mapped attributes, which the collection guarantees are
	// numeric (a value index / zone map is a numeric [min,max] structure). Server-side TopK orders
	// numerically, so routing a string order key to it would wrongly skip every row -- this set is
	// how execSelect knows an ORDER BY column is a valid TopK key. Loaded lazily (a Diagnostics
	// call) only when a query shape could actually use TopK, then reused; a table absent from the
	// map has not been probed yet.
	numericOrderCols map[string]map[string]bool

	// role is the user SET ROLE made the connection act for ("" for none); localRole says it
	// was SET LOCAL ROLE, reset when the transaction ends (rls.go).
	role      string
	localRole bool
	// prevRole is the role SET LOCAL ROLE replaced, put back when its transaction ends.
	prevRole string

	// Explicit-transaction state, set by BEGIN and cleared by COMMIT/ROLLBACK. txActive
	// is the flag BEGIN sets; tx is the server-side transaction, opened lazily on the
	// first write because a dbrpc transaction needs a table and BEGIN does not name one;
	// txTable is the table it bound to. txBuf accumulates ops in consistent mode, where
	// there is no server-side transaction to hold open. See stage.
	txActive bool
	tx       *dbrpc.Tx
	txTable  string
	txBuf    []WriteOp

	// opContext bounds the server operations a statement issues, so a caller can put a
	// deadline on a query. nil means context.Background(), which is what every caller got
	// before this existed and what the CLI and daemon still get.
	//
	// Statement-scoped by design: it is set around one statement and restored after, which is
	// safe because an Executor serves one statement at a time (its caller holds a lock for the
	// duration -- including for a whole stream, whose producer holds it until drained).
	opContext context.Context
}

// opCtx is the context this Executor's server operations run under.
func (e *Executor) opCtx() context.Context {
	if e.opContext == nil {
		return context.Background()
	}
	return e.opContext
}

// SetOpContext bounds this Executor's server operations by ctx until the returned function is
// called, which restores the previous one. Pass a context with a deadline to time-limit a
// statement:
//
//	restore := ex.SetOpContext(ctx)
//	defer restore()
//
// Deliberately not applied to writes by their callers: cancelling a write mid-flight can leave
// a transaction open on the server, so a deadline that covers a COMMIT trades a hang for a
// worse problem. See capi, which sets this for SELECT only.
func (e *Executor) SetOpContext(ctx context.Context) func() {
	previous := e.opContext
	e.opContext = ctx
	return func() { e.opContext = previous }
}

// isArchive reports whether table is an append-only history table, loading (and caching) the
// archive-table set from the server on first use.
func (e *Executor) isArchive(table string) bool {
	if !e.archivesOK {
		names, err := e.c.ArchiveTables(e.opCtx())
		if err != nil {
			return false // couldn't list; treat as a normal table (retry next call)
		}
		e.archives = make(map[string]bool, len(names))
		for _, n := range names {
			e.archives[n] = true
		}
		e.archivesOK = true
	}
	return e.archives[table]
}

// NewExecutor builds an Executor over an established dbrpc client.
func NewExecutor(c *dbrpc.Client, cfg ExecConfig) *Executor {
	keyAttr := cfg.KeyAttr
	if keyAttr == "" {
		keyAttr = DefaultKeyAttr
	}
	genKey := cfg.GenKey
	if genKey == nil {
		var seq atomic.Uint64
		genKey = func() string { return fmt.Sprintf("row-%d", seq.Add(1)) }
	}
	return &Executor{c: c, keyAttr: keyAttr, genKey: genKey, applyBatch: cfg.ApplyBatch, resync: cfg.Resync, backup: cfg.Backup, verify: cfg.Verify, syncCtl: cfg.SyncControl, retire: cfg.Retire, schedCtl: cfg.ScheduleControl, aclCtl: cfg.ACLControl, serverJoin: cfg.ServerSideJoin, placement: cfg.JoinPlacement, linkMbps: cfg.LinkCapacityMbps, attrNDV: cfg.AttrNDV, maxInList: cfg.MaxInListValues}
}

// SyncControl sends one DBSyncControl request to the daemon (see ExecConfig.SyncControl).
func (e *Executor) SyncControl(action, target string, args ...string) (string, error) {
	if e.syncCtl == nil {
		return "", fmt.Errorf("sync control is not available in this session")
	}
	return e.syncCtl(action, target, args)
}

// HasSyncControl reports whether SyncControl has a transport.
func (e *Executor) HasSyncControl() bool { return e.syncCtl != nil }

// Backup asks the daemon to write a snapshot now. An empty path puts a timestamped file in the
// daemon's configured snapshot directory, alongside the periodic ones.
func (e *Executor) Backup(path string) (string, error) {
	if e.backup == nil {
		return "", fmt.Errorf("on-demand backup is not available on this connection")
	}
	return e.backup(path)
}

// Verify asks the daemon to check snapshots against their manifests. An empty path checks every
// snapshot in the configured snapshot directory.
func (e *Executor) Verify(path string) (string, error) {
	if e.verify == nil {
		return "", fmt.Errorf("snapshot verification is not available on this connection")
	}
	return e.verify(path)
}

// Resync asks the daemon to re-read/re-export the named sync source ("jobs", "history", or an
// exporter name) from the start. Returns an error if no resync transport is configured.
func (e *Executor) Resync(target string) error {
	if e.resync == nil {
		if e.syncCtl != nil {
			_, err := e.syncCtl("resync", target, nil)
			return err
		}
		return fmt.Errorf("resync is not available in this session")
	}
	return e.resync(target)
}

// Retire asks a federation hub to retire the named source and returns the daemon's note (empty
// when the transport carries none). Returns an error if no transport is configured.
func (e *Executor) Retire(schedd string) (string, error) {
	if e.retire == nil {
		if e.syncCtl != nil {
			return e.syncCtl("retire", schedd, nil)
		}
		return "", fmt.Errorf("retire is not available in this session")
	}
	return "", e.retire(schedd)
}

// commit applies a batch of write ops to table. Inside an explicit transaction (BEGIN)
// the ops are staged and applied at COMMIT; otherwise each statement commits on its own,
// through ApplyBatch (consistent mode) if configured, else as one local dbrpc transaction.
func (e *Executor) commit(table string, ops []WriteOp) error {
	if e.txActive {
		return e.stage(table, ops)
	}
	if e.applyBatch != nil {
		return e.applyBatch(ops)
	}
	tx, err := e.c.BeginTable(e.opCtx(), table)
	if err != nil {
		return err
	}
	if err := applyOps(tx, ops); err != nil {
		_ = tx.Abort(e.opCtx())
		return err
	}
	return tx.Commit(e.opCtx())
}

// applyOps issues a batch of write ops against an open transaction, without committing.
func applyOps(tx *dbrpc.Tx, ops []WriteOp) error {
	for _, op := range ops {
		var err error
		switch op.Kind {
		case WNewClassAd:
			err = tx.NewClassAd(context.Background(), op.Key, op.Value)
		case WSetAttribute:
			err = tx.SetAttribute(context.Background(), op.Key, op.Name, op.Value)
		case WDestroyClassAd:
			err = tx.DestroyClassAd(context.Background(), op.Key)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// --- explicit transactions (BEGIN / COMMIT / ROLLBACK) ---

// stage adds a statement's writes to the open transaction.
//
// The transaction binds to the first table written, not to BEGIN: a dbrpc transaction is
// scoped to one table (opBegin carries the table name), and BEGIN does not name one. A
// later statement against a different table is refused rather than silently split across
// two transactions, which would not be atomic.
func (e *Executor) stage(table string, ops []WriteOp) error {
	if e.txTable == "" {
		e.txTable = table
	} else if !strings.EqualFold(e.txTable, table) {
		return fmt.Errorf(
			"this transaction is writing to table %q; a transaction cannot span tables "+
				"(COMMIT or ROLLBACK before writing to %q)", e.txTable, table)
	}

	// Consistent mode proposes a whole batch to raft at once, so there is no server-side
	// transaction to hold open; accumulate and propose the lot at COMMIT instead.
	if e.applyBatch != nil {
		e.txBuf = append(e.txBuf, ops...)
		return nil
	}

	if e.tx == nil {
		tx, err := e.c.BeginTable(e.opCtx(), table)
		if err != nil {
			return err
		}
		e.tx = tx
	}
	return applyOps(e.tx, ops)
}

// execBegin opens an explicit transaction.
func (e *Executor) execBegin() (*Result, error) {
	if e.txActive {
		return nil, fmt.Errorf("a transaction is already open (COMMIT or ROLLBACK it first); nested transactions are not supported")
	}
	e.txActive = true
	return &Result{Note: "BEGIN"}, nil
}

// execCommit applies the open transaction's writes.
//
// A transaction that wrote nothing commits successfully without any server round trip --
// there is no transaction to apply, and failing would penalize the common
// BEGIN/SELECT/COMMIT shape a connection in non-autocommit mode produces.
func (e *Executor) execCommit() (*Result, error) {
	if !e.txActive {
		return nil, fmt.Errorf("no transaction is open (COMMIT without BEGIN)")
	}
	tx, buf := e.tx, e.txBuf
	e.resetTxn()

	switch {
	case tx != nil:
		if err := tx.Commit(e.opCtx()); err != nil {
			return nil, err
		}
	case len(buf) > 0:
		if err := e.applyBatch(buf); err != nil {
			return nil, err
		}
	}
	return &Result{Note: "COMMIT"}, nil
}

// execRollback discards the open transaction's writes.
func (e *Executor) execRollback() (*Result, error) {
	if !e.txActive {
		return nil, fmt.Errorf("no transaction is open (ROLLBACK without BEGIN)")
	}
	tx := e.tx
	e.resetTxn()

	if tx != nil {
		// The transaction is discarded either way: a failed Abort leaves it for the
		// server's idle reaper (or the connection close), and reporting the error would
		// only make a caller believe its writes might still land.
		_ = tx.Abort(e.opCtx())
	}
	return &Result{Note: "ROLLBACK"}, nil
}

// txReads reports whether a read of table should go through the open transaction.
//
// Only the transaction's own table: a dbrpc transaction is scoped to one table, and it
// binds to the first table WRITTEN, so a SELECT against any other table has to read the
// committed store. Consistent mode buffers writes client-side rather than opening a
// server-side transaction (e.tx stays nil), so a read there also sees committed state --
// a statement cannot observe writes the raft proposal has not carried yet.
func (e *Executor) txReads(table string) bool {
	return e.tx != nil && strings.EqualFold(e.txTable, table)
}

// InTransaction reports whether an explicit transaction is open.
func (e *Executor) InTransaction() bool { return e.txActive }

// resetTxn clears transaction state, leaving the executor in autocommit mode.
func (e *Executor) resetTxn() {
	e.endLocalRole(e.opCtx())
	e.txActive = false
	e.tx = nil
	e.txTable = ""
	e.txBuf = nil
}

// Result is the outcome of executing a statement.
type Result struct {
	IsSelect bool
	Columns  []string   // SELECT column headers
	Rows     [][]string // SELECT rows (cells aligned to Columns)
	Affected int        // rows written by INSERT/UPDATE/DELETE
	Note     string     // human-readable summary line (e.g. "UPDATE 3")

	// Ads are the matched ads of a plain (non-aggregate) SELECT, in result
	// order and after LIMIT. They are the whole matched ads, every attribute the
	// query touched and the ones it did not. Nil for aggregates.
	Ads []*classad.ClassAd
	// Projected holds one ad per row of a SELECT that named its columns: each
	// selected item under its header, holding the value that item evaluated to.
	// It is what the ad-shaped output formats serialize, so they answer the
	// question the SELECT asked rather than the one the scan answered. Nil for
	// `SELECT *`, whose ads already are the projection.
	//
	// An aggregate carries one too, though its rows belong to groups rather than to
	// any one ad: a group key arrives as a value beside its label, a computed item is
	// evaluated here, and an aggregate's own output is read back from the text it
	// crosses as. It is all or nothing across a result -- every row or none -- because
	// a format that reads it reads it for every row.
	//
	// A projected attribute is named by the SELECT, so an alias can carry a private
	// attribute's value under a name that is not private. The formats that read these
	// ads serialize private attributes anyway -- the REPL is an admin tool against a
	// store the caller can already read whole -- so nothing here reaches a reader that
	// the matched ad would not. Anything that redacts by attribute name must redact the
	// source ad, not this one.
	Projected []*classad.ClassAd
	// Star is true when the SELECT was `SELECT *`.
	Star bool
	// Duration is the wall-clock time to execute the statement (set by ExecString).
	Duration time.Duration
}

// SetDialect selects how predicates are read. The zero value is DialectClassAd, so an
// Executor nobody configures behaves exactly as it did before dialects existed.
func (e *Executor) SetDialect(d Dialect) { e.dialect = d }

// Dialect reports the current predicate dialect.
func (e *Executor) Dialect() Dialect { return e.dialect }

// Exec executes one statement.
func (e *Executor) Exec(st *Statement) (*Result, error) {
	// Translate the predicates FIRST, so everything below -- the scan, EXPLAIN, a
	// DELETE's selector -- works from one constraint. Lowering at each use would let the
	// plan EXPLAIN shows differ from the one that ran.
	if err := e.applyDialect(st); err != nil {
		return nil, err
	}
	// Subquery predicates are answered first, so every path below -- the scan, the
	// aggregate, EXPLAIN -- sees one constraint and need not know a subquery was there.
	// The store arm answers the predicate by pairing the two tables and returns the rows
	// directly; the membership arm folds it into the WHERE clause.
	//
	// A set operation answers NOTHING here. execSetOp runs each branch back through this
	// function with SetBranches cleared, so every branch reaches both arms on its own
	// terms. Resolving here instead would walk into each branch (walkStatements descends
	// SetBranches) and settle it with the membership arm alone -- which turns a predicate
	// past the inlining cap from one the store arm serves into a hard failure, for no
	// reason except that the branch sits inside a UNION.
	switch {
	case st.Kind == StmtSelect && st.IsSetOp():
	case st.Kind == StmtSelect && len(st.Subqueries) > 0:
		res, ok, err := e.trySubqueryStoreArm(st, e.storeArmTakesRenderedReply)
		if err != nil {
			return nil, err
		}
		if ok {
			return res, nil
		}
		// The membership arm is tried next, and it is the one that can refuse: a key set
		// past the inlining cap. The store arm's RENDERED reply can still answer that, so
		// it is retried with the reply it was not allowed before -- slower than inlining,
		// and faster than not answering. The statement is restored first, because
		// resolving mutates its predicate as it goes.
		where, subs := st.Where, st.Subqueries
		if rerr := e.resolveAllSubqueries(st); rerr != nil {
			if !errors.Is(rerr, errSubqueryKeySetTooLarge) {
				return nil, rerr
			}
			st.Where, st.Subqueries = where, subs
			res, ok, terr := e.trySubqueryStoreArm(st, true)
			if terr != nil {
				return nil, terr
			}
			if !ok {
				return nil, rerr // neither arm can answer it; the cap's message is the useful one
			}
			return res, nil
		}
	default:
		if err := e.resolveAllSubqueries(st); err != nil {
			return nil, err
		}
	}
	switch st.Kind {
	case StmtSelect:
		if st.IsSetOp() {
			return e.execSetOp(st)
		}
		return e.execSelect(st)
	case StmtInsert:
		return e.execInsert(st)
	case StmtUpdate:
		return e.execUpdate(st)
	case StmtDelete:
		return e.execDelete(st)
	case StmtCreateTable:
		return e.execCreateTable(st)
	case StmtAlterTable:
		return e.execAlterTable(st)
	case StmtDropTable:
		return e.execDropTable(st)
	case StmtCreateIndex:
		return e.execCreateIndex(st)
	case StmtDropIndex:
		return e.execDropIndex(st)
	case StmtCreateView:
		return e.execCreateView(st)
	case StmtDropView:
		return e.execDropView(st)
	case StmtMatch:
		return e.execMatch(st)
	case StmtBegin:
		return e.execBegin()
	case StmtCommit:
		return e.execCommit()
	case StmtRollback:
		return e.execRollback()
	case StmtExplain:
		return e.execExplain(st)
	case StmtCreateSchedule, StmtDropSchedule, StmtAdoptSchedules:
		return e.execSchedule(st)
	case StmtGrant, StmtRevoke, StmtAlterOwner, StmtRowSecurity:
		return e.execACL(st)
	case StmtSetRole:
		return e.execRole(st)
	default:
		return nil, fmt.Errorf("unknown statement kind")
	}
}

// --- DDL ---

func (e *Executor) execCreateTable(st *Statement) (*Result, error) {
	if st.InMemory {
		if err := e.c.CreateTableInMemory(e.opCtx(), st.Table); err != nil {
			return nil, err
		}
		if err := e.applyPrimaryKey(st); err != nil {
			return nil, err
		}
		return &Result{Note: "CREATE TABLE " + st.Table + " MEMORY" + primaryKeyNote(st)}, nil
	}
	if err := e.c.CreateTable(e.opCtx(), st.Table); err != nil {
		return nil, err
	}
	if err := e.applyPrimaryKey(st); err != nil {
		return nil, err
	}
	return &Result{Note: "CREATE TABLE " + st.Table + primaryKeyNote(st)}, nil
}

// applyPrimaryKey declares the table's key for a CREATE TABLE that named one.
//
// CREATE TABLE is idempotent -- it returns the existing table when the name is taken -- so
// this statement reaches tables that already exist, and re-running a setup script is a
// normal thing to do. What it must NOT do is silently change a declaration that is already
// there: the key decides which writes are the same row, so replacing it on a populated
// table leaves the stored rows under keys the new rule would never derive, and the next
// roll-up writes beside them instead of replacing them. Nothing reports that afterwards.
//
// So: declare it when there is none, accept a re-run that says the same thing, and refuse a
// different one with the statement that exists to make the change deliberate.
func (e *Executor) applyPrimaryKey(st *Statement) error {
	if len(st.PrimaryKey) == 0 {
		return nil
	}
	existing, err := e.c.PrimaryKey(e.opCtx(), st.Table)
	if err != nil {
		return err
	}
	switch {
	case len(existing) == 0:
		return e.c.SetPrimaryKey(e.opCtx(), st.Table, st.PrimaryKey)
	case samePrimaryKey(existing, st.PrimaryKey):
		return nil // a re-run saying what the table already says
	default:
		return fmt.Errorf(
			"table %s already declares PRIMARY KEY (%s); CREATE TABLE will not change it to "+
				"(%s). Use ALTER TABLE %s DROP PRIMARY KEY then ADD PRIMARY KEY (...), and note "+
				"that rows already stored keep the keys they were written under",
			st.Table, strings.Join(existing, ", "), strings.Join(st.PrimaryKey, ", "), st.Table)
	}
}

// samePrimaryKey compares two declarations. Order matters -- (Day, Owner) and (Owner, Day)
// derive different keys -- but case does not, since ClassAd attribute names are
// case-insensitive and the two spellings name one attribute.
func samePrimaryKey(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(a[i], b[i]) {
			return false
		}
	}
	return true
}

func primaryKeyNote(st *Statement) string {
	if len(st.PrimaryKey) == 0 {
		return ""
	}
	return " PRIMARY KEY (" + strings.Join(st.PrimaryKey, ", ") + ")"
}

func (e *Executor) execDropTable(st *Statement) (*Result, error) {
	if err := e.c.DropTable(e.opCtx(), st.Table); err != nil {
		return nil, err
	}
	return &Result{Note: "DROP TABLE " + st.Table}, nil
}

// defaultViewCardinality caps the number of distinct groups (label combinations) a
// materialized view may hold when the definition omits an explicit MAXSERIES clause.
const defaultViewCardinality = 10000

func (e *Executor) execCreateView(st *Statement) (*Result, error) {
	spec, err := viewSpecFromSelect(st)
	if err != nil {
		return nil, err
	}
	if err := e.c.CreateView(e.opCtx(), st.ViewName, spec); err != nil {
		return nil, err
	}
	return &Result{Note: "CREATE MATERIALIZED VIEW " + st.ViewName}, nil
}

func (e *Executor) execDropView(st *Statement) (*Result, error) {
	if err := e.c.DropView(e.opCtx(), st.ViewName); err != nil {
		return nil, err
	}
	return &Result{Note: "DROP MATERIALIZED VIEW " + st.ViewName}, nil
}

// viewSpecFromSelect turns the embedded SELECT of a CREATE MATERIALIZED VIEW into a
// db.ViewSpec. Non-aggregate projected columns become the grouping labels and must match the
// GROUP BY set; aggregate columns (COUNT/SUM/AVG only) become the maintained metrics. The
// column names carry their aliases (e.g. label_owner, metric_jobs), which the Prometheus
// exporter interprets by prefix.
func viewSpecFromSelect(st *Statement) (db.ViewSpec, error) {
	sel := st.ViewSelect
	if sel == nil || sel.Kind != StmtSelect {
		return db.ViewSpec{}, fmt.Errorf("a materialized view must be defined by a SELECT")
	}
	if sel.Table == "" {
		return db.ViewSpec{}, fmt.Errorf("a materialized view requires a FROM table")
	}
	if len(sel.GroupBy) == 0 {
		return db.ViewSpec{}, fmt.Errorf("a materialized view requires GROUP BY")
	}
	if sel.Where != "" || len(sel.OrderBy) != 0 || sel.Limit != 0 {
		return db.ViewSpec{}, fmt.Errorf("a materialized view SELECT may not use WHERE, ORDER BY, or LIMIT")
	}

	// A view stores raw metrics that the reader combines later, so a metric must be a plain
	// aggregate -- there is nowhere to put the surrounding arithmetic.
	if err := rejectAggExprs(sel.Items, "a materialized view"); err != nil {
		return db.ViewSpec{}, err
	}
	// A view is refreshed incrementally into stored metrics; there is no point at which a
	// post-aggregation filter could be applied without changing what the view means.
	if sel.Having != "" {
		return db.ViewSpec{}, fmt.Errorf("a materialized view does not support HAVING; " +
			"filter when querying the view instead")
	}
	var groups []db.ViewGroupCol
	var metrics []db.ViewMetric
	for _, it := range sel.Items {
		if it.Star {
			return db.ViewSpec{}, fmt.Errorf("SELECT * is not allowed in a materialized view; project explicit columns")
		}
		if it.IsAggregate() {
			fn, err := viewAggFunc(it.Agg)
			if err != nil {
				return db.ViewSpec{}, err
			}
			metrics = append(metrics, db.ViewMetric{Func: fn, Arg: it.Col, Alias: it.Header()})
			continue
		}
		// A time_bucket(attr, 'w') group column carries its width, so the view groups
		// by the floored timestamp -- a continuous aggregate (time series) rather than a
		// current-state gauge.
		groups = append(groups, db.ViewGroupCol{Attr: it.Col, Alias: it.Header(), BucketWidth: it.BucketWidth})
	}
	if len(metrics) == 0 {
		return db.ViewSpec{}, fmt.Errorf("a materialized view requires at least one aggregate (COUNT, SUM, or AVG)")
	}
	// Every non-aggregate projected column must be a GROUP BY column, and vice versa, so the
	// view's grouping and its labels agree.
	if err := groupsMatchGroupBy(groups, sel.GroupBy); err != nil {
		return db.ViewSpec{}, err
	}

	card := st.ViewMaxSeries
	if card <= 0 {
		card = defaultViewCardinality
	}
	spec := db.ViewSpec{
		BaseTable:   sel.Table,
		Groups:      groups,
		Metrics:     metrics,
		Cardinality: card,
		SelectText:  renderViewSelect(sel),
		Grace:       st.ViewGrace,
		Retention:   st.ViewRetention,
	}
	// grace/retention only apply to a continuous aggregate (a view with a time_bucket).
	if (spec.Grace > 0 || spec.Retention > 0) && !spec.IsContinuous() {
		return db.ViewSpec{}, fmt.Errorf("WITH (grace/retention) applies only to a continuous aggregate (a view with a time_bucket GROUP BY)")
	}
	return spec, nil
}

// groupsMatchGroupBy verifies the projected non-aggregate columns are exactly the GROUP BY
// columns (order-independent).
func groupsMatchGroupBy(groups []db.ViewGroupCol, groupBy []string) error {
	if len(groups) != len(groupBy) {
		return fmt.Errorf("every non-aggregate column must appear in GROUP BY and vice versa")
	}
	want := make(map[string]bool, len(groupBy))
	for _, g := range groupBy {
		want[g] = true
	}
	for _, g := range groups {
		// A time-bucketed column appears in GROUP BY as its canonical time_bucket key,
		// not its raw attribute name.
		key := g.Attr
		if g.BucketWidth > 0 {
			key = canonicalBucketKey(g.Attr, g.BucketWidth)
		}
		if !want[key] {
			return fmt.Errorf("column %q is projected but not in GROUP BY", g.Attr)
		}
	}
	return nil
}

func viewAggFunc(name string) (db.ViewAggFunc, error) {
	switch strings.ToUpper(name) {
	case "COUNT":
		return db.ViewCount, nil
	case "SUM":
		return db.ViewSum, nil
	case "AVG":
		return db.ViewAvg, nil
	case "MIN", "MAX":
		return "", fmt.Errorf("%s is not supported in a materialized view: the change stream has no before-image, so it cannot be maintained on delete; use COUNT, SUM, or AVG", strings.ToUpper(name))
	default:
		return "", fmt.Errorf("unsupported aggregate %q in a materialized view", name)
	}
}

// renderViewSelect reconstructs a readable form of the view's defining SELECT for display
// (the parser does not retain the raw source text).
func renderViewSelect(sel *Statement) string {
	items := make([]string, 0, len(sel.Items))
	for _, it := range sel.Items {
		items = append(items, it.Header())
	}
	return fmt.Sprintf("SELECT %s FROM %s GROUP BY %s",
		strings.Join(items, ", "), sel.Table, strings.Join(sel.GroupBy, ", "))
}

func (e *Executor) execCreateIndex(st *Statement) (*Result, error) {
	action := "index.add.value"
	switch st.IndexKind {
	case "categorical":
		action = "index.add.categorical"
	case "text":
		action = "index.add.text"
	}
	msg, err := e.c.AdminTable(e.opCtx(), st.Table, action, st.Columns...)
	if err != nil {
		return nil, err
	}
	return &Result{Note: msg}, nil
}

func (e *Executor) execDropIndex(st *Statement) (*Result, error) {
	action := "index.drop"
	if st.IndexKind == "text" {
		action = "index.drop.text"
	}
	msg, err := e.c.AdminTable(e.opCtx(), st.Table, action, st.Columns...)
	if err != nil {
		return nil, err
	}
	return &Result{Note: msg}, nil
}

// execMatch runs cross-table matchmaking as a greedy assignment: walking the
// requests in st.Table matching the request-side WHERE (or the single KEY), it
// gives each one the best-ranked bilaterally-matching resource in st.MatchResource
// that no earlier request has claimed, with the resource-side filter (WHERE TARGET)
// pushed down. LIMIT bounds the number of requests assigned. One row per request
// (Resource empty when it could not be placed).
func (e *Executor) execMatch(st *Statement) (*Result, error) {
	reqWhere := st.Where
	if st.Key != "" {
		kf := fmt.Sprintf("%s == %s", e.keyAttr, quoteClassAd(st.Key))
		if reqWhere == "" {
			reqWhere = kf
		} else {
			reqWhere = "(" + reqWhere + ") && " + kf
		}
	}
	// NOPREEMPT excludes resources already claimed by a job (so a placement never
	// requires preempting a running job), as an extra resource-side filter.
	targetWhere := st.TargetWhere
	if st.NoPreempt {
		const free = `State =!= "Claimed"`
		if targetWhere == "" {
			targetWhere = free
		} else {
			targetWhere = "(" + targetWhere + ") && (" + free + ")"
		}
	}
	rows, err := e.c.MatchTables(e.opCtx(), st.Table, st.MatchResource, e.keyAttr, reqWhere, targetWhere, st.Limit, st.MatchUsing)
	if err != nil {
		return nil, err
	}
	res := &Result{IsSelect: true, Columns: []string{"Request", "Resource", "Rank"}}
	for _, m := range rows {
		res.Rows = append(res.Rows, []string{m.Request, m.Resource, m.Rank})
	}
	return res, nil
}

// ExecString parses then executes a single statement, timing the execution
// (Result.Duration).
func (e *Executor) ExecString(s string) (*Result, error) {
	st, err := Parse(s)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	res, err := e.Exec(st)
	if res != nil {
		res.Duration = time.Since(start)
	}
	return res, err
}

// Diagnostics returns a table's storage stats, hot set, indexes, and tuning
// suggestions (the .indexes/.suggest commands).
func (e *Executor) Diagnostics(table string) (*dbrpc.Diagnostics, error) {
	return e.c.DiagnosticsTable(e.opCtx(), table)
}

// DiagnosticsBasic returns the same report WITHOUT the index suggestions, the per-attribute
// index sizes and the sidecar structural breakdown, for the commands that print none of them.
// Those three are measured, between them, by decoding a sample of records and reading scattered
// header words out of every sealed sidecar -- on a large archive with a cold page cache, more
// than the rest of the report costs put together.
func (e *Executor) DiagnosticsBasic(table string) (*dbrpc.Diagnostics, error) {
	return e.c.DiagnosticsBasicTable(e.opCtx(), table)
}

// QueryStats returns the daemon's aggregated query report: every query it has served
// bucketed by shape and ranked by total time (.slow). table filters to one table ("" =
// all). Exemplars come back only on a DAEMON-authorized connection.
func (e *Executor) QueryStats(table string) (*dbrpc.QueryStatsReport, error) {
	return e.c.QueryStats(e.opCtx(), table)
}

// ResetQueryStats clears the aggregation window, returning the report as it stood
// before (.slow reset). DAEMON-authorized.
func (e *Executor) ResetQueryStats(table string) (*dbrpc.QueryStatsReport, error) {
	return e.c.ResetQueryStats(e.opCtx(), table)
}

// Explain reports how a table would execute a constraint query (.explain).
func (e *Executor) Explain(table, constraint string) (*db.QueryExplain, error) {
	return e.c.ExplainTable(e.opCtx(), table, constraint)
}

// MatchExplain reports the matchmaking plan for the request st identifies (its KEY,
// or the first ad matching its WHERE) in st.Table against st.MatchResource: how the
// job's Requirements rewrite over the slot and which probes an index prunes.
func (e *Executor) MatchExplain(st *Statement) (*db.MatchExplain, error) {
	selector := st.Where
	if st.Key != "" {
		kf := fmt.Sprintf("%s == %s", e.keyAttr, quoteClassAd(st.Key))
		if selector == "" {
			selector = kf
		} else {
			selector = "(" + selector + ") && " + kf
		}
	}
	// The resource-side filter shown in the explain must match execMatch: WHERE TARGET
	// plus NOPREEMPT's `State =!= "Claimed"`.
	targetWhere := st.TargetWhere
	if st.NoPreempt {
		const free = `State =!= "Claimed"`
		if targetWhere == "" {
			targetWhere = free
		} else {
			targetWhere = "(" + targetWhere + ") && (" + free + ")"
		}
	}
	return e.c.MatchExplain(e.opCtx(), st.Table, selector, st.MatchResource, targetWhere)
}

// Admin runs an index/hot-set management action on a table, returning the
// server's message.
func (e *Executor) Admin(table, action string, args ...string) (string, error) {
	return e.c.AdminTable(e.opCtx(), table, action, args...)
}

// Tables lists the catalog's table names.
func (e *Executor) Tables() ([]string, error) {
	tables, err := e.c.Tables(e.opCtx())
	if err != nil {
		return nil, err
	}
	// Include append-only history tables so `.tables` and completion surface them. A
	// current daemon already lists them here; one from before it did not, and against
	// that one they are otherwise invisible. Union rather than concatenate, so the names
	// a current daemon already returned are not listed a second time.
	archives, aerr := e.c.ArchiveTables(e.opCtx())
	if aerr != nil {
		return tables, nil
	}
	return unionNames(tables, archives), nil
}

// unionNames appends the archive names the table listing did not already carry. Appending
// both lists unconditionally listed every archive twice once the daemon started returning
// them itself.
func unionNames(tables, archives []string) []string {
	seen := make(map[string]bool, len(tables))
	for _, n := range tables {
		seen[n] = true
	}
	for _, n := range archives {
		if !seen[n] {
			tables = append(tables, n)
		}
	}
	return tables
}

// tableExists reports whether name is a known table -- a mutable table or an append-only
// archive (history) table. Used to peel an optional leading table name off a maintenance
// meta-command (e.g. `.retrain history`).
func (e *Executor) tableExists(name string) bool {
	if e.isArchive(name) { // cached
		return true
	}
	names, err := e.c.Tables(e.opCtx())
	if err != nil {
		return false
	}
	for _, n := range names {
		if n == name {
			return true
		}
	}
	return false
}

// ListViews returns the materialized view names.
func (e *Executor) ListViews() ([]string, error) { return e.c.ListViews(e.opCtx()) }

// ViewRows returns the current rows of a materialized view (one ad per group). Views are
// read like tables, so this reuses the ordinary query path against the view's backing.
func (e *Executor) ViewRows(name string) ([]*classad.ClassAd, error) {
	return e.queryAds(name, "", 0)
}

// ListExporters returns the registered external-sink exporters (name + kind). This is safe
// for an unprivileged connection; the config (which may hold credentials) is not returned.
func (e *Executor) ListExporters() ([]dbrpc.ExporterInfo, error) {
	return e.c.ListExporters(e.opCtx())
}

// Exporter returns a single exporter's full definition (including its opaque config). The
// server gates this to DAEMON connections, so an unprivileged client gets an error.
func (e *Executor) Exporter(name string) (db.ExporterDef, bool, error) {
	return e.c.GetExporter(e.opCtx(), name)
}

// ExporterStateSize reports whether an exporter has checkpointed resume state and, if so,
// its size in bytes. The blob itself is opaque to the CLI (owned by the exporter process).
func (e *Executor) ExporterStateSize(name string) (int, bool, error) {
	blob, ok, err := e.c.GetExporterState(e.opCtx(), name)
	return len(blob), ok, err
}

// CreateTable creates a table (used by load auto-routing).
func (e *Executor) CreateTable(name string) error { return e.c.CreateTable(e.opCtx(), name) }

// CreateTableInMemory creates a RAM-only table (data not persisted across a server restart).
func (e *Executor) CreateTableInMemory(name string) error {
	return e.c.CreateTableInMemory(e.opCtx(), name)
}

// ConvertTableToMemory drops an existing table's on-disk backing (DAEMON-only), keeping its
// current contents in RAM only.
func (e *Executor) ConvertTableToMemory(name string) error {
	return e.c.ConvertTableToMemory(e.opCtx(), name)
}

// WatchStream opens a live change stream on a table from cursor (nil ⇒ replay the current
// contents first), returning the event channel and a stop function (which cancels the
// server-side watch; also called on connection close).
// Events arrive with their ad already decoded, over the wire-form feed where the server
// has it (see watchfeed).
func (e *Executor) WatchStream(table string, cursor []byte) (<-chan watchfeed.Event, func(), error) {
	ch, stop, _, err := watchfeed.Watch(e.opCtx(), e.c, table, cursor)
	return ch, stop, err
}

// WatchHead returns an opaque cursor at the table's current change-log head, so a watch
// from it streams only subsequent changes (SINCE NOW) with no replay of current contents.
func (e *Executor) WatchHead(table string) ([]byte, error) {
	return e.c.WatchHead(e.opCtx(), table)
}

// constraint returns the WHERE constraint, defaulting to match-all.
func constraint(where string) string {
	if strings.TrimSpace(where) == "" {
		return "true"
	}
	return where
}

// queryAds runs the WHERE query against table and parses each returned ad.
// limit > 0 pushes a row cap to the server so it stops the scan early (0 = all).
func (e *Executor) queryAds(table, where string, limit int) ([]*classad.ClassAd, error) {
	return e.queryAdsAsOf(table, where, limit, "")
}

// queryAdsAsOf is queryAds with an optional point-in-time instant (asOf). When asOf is
// empty it reads the current state; otherwise it parses asOf and issues a time-travel
// query. asOf accepts RFC3339, "2006-01-02 15:04:05", or a relative look-back ("-1h").
func (e *Executor) queryAdsAsOf(table, where string, limit int, asOf string) ([]*classad.ClassAd, error) {
	var texts []string
	var err error
	switch {
	case e.isArchive(table):
		// History (append-only) tables are not mutable tables; the regular query op cannot
		// resolve them. Route to the archive query path (newest-first, limit-capped), which is
		// how the archived job history becomes visible to SELECT at all.
		if asOf != "" {
			return nil, fmt.Errorf("AS OF is not supported on the append-only %q table", table)
		}
		texts, err = e.c.ArchiveQuery(e.opCtx(), table, constraint(where), limit)
	case asOf == "":
		// Inside a transaction, read through it so the statement sees the transaction's
		// own uncommitted writes -- the connection-level op reads the committed store and
		// would report an INSERT made moments earlier as missing.
		if e.txReads(table) {
			texts, err = e.tx.Query(e.opCtx(), constraint(where), limit)
			break
		}
		// Whole ads over the wire relay when the table can serve them: no projection, so
		// the row is self-contained by construction and the ref question does not arise.
		if e.wireEligible(table) {
			ads, werr := e.queryAdsWire(table, where, nil, limit)
			if werr == nil {
				return ads, nil
			}
			if !wireFallback(werr) {
				return nil, werr
			}
		}
		texts, err = e.c.QueryTable(e.opCtx(), table, constraint(where), limit)
	default:
		var at time.Time
		if at, err = parseAsOf(asOf); err != nil {
			return nil, err
		}
		texts, err = e.c.QueryAsOfTable(e.opCtx(), table, constraint(where), limit, at)
	}
	if err != nil {
		return nil, err
	}
	ads := make([]*classad.ClassAd, 0, len(texts))
	for _, t := range texts {
		// The server streams ads in the bracketed new-ClassAd format (ClassAd.String).
		ad, err := classad.Parse(t)
		if err != nil {
			return nil, fmt.Errorf("parsing a returned ad: %w", err)
		}
		ads = append(ads, ad)
	}
	return ads, nil
}

// projectionAttrs returns the attribute set to push to the server for a plain-column SELECT,
// or nil to fetch whole ads. Projecting sends (and decodes) only the needed attributes rather
// than every attribute of a wide job ad -- a large wire + CPU saving for narrow SELECTs.
//
// It applies only to the safe, common case: a current-time (non AS OF), non-DISTINCT,
// non-star SELECT of plain columns over a mutable table or a history archive (the server
// projection op serves both, an archive newest-first). The WHERE is evaluated server-side,
// so only the SELECT and ORDER BY columns are read client-side and need to cross the wire.
// SELECT *, expression columns, and time_bucket columns may reference arbitrary attributes
// (fetch the whole ad); AS OF has no projected query variant.
//
// Projected columns are evaluated against the projected attributes (HTCondor's projection
// semantics): an attribute whose stored value references a sibling that was not projected
// evaluates to undefined. In practice job/history display columns are literal-valued, so the
// result is identical to a whole-ad fetch.
func (e *Executor) projectionAttrs(st *Statement) []string {
	if st.AsOf != "" || st.Distinct {
		return nil
	}
	// Inside a transaction, no projection: the projected query op is connection-level and
	// reads the COMMITTED store, so a SELECT after an INSERT in the same transaction would
	// not see its own write -- and would report it as missing rather than fail. The
	// transactional read op has no projected variant, so the transaction gets whole ads.
	// The projection is an optimization; correctness comes first. (The streaming path and
	// the aggregate path already make this same call.)
	if e.txReads(st.Table) {
		return nil
	}
	if len(st.Items) == 0 || (len(st.Items) == 1 && st.Items[0].Star) {
		return nil
	}
	seen := map[string]bool{}
	var attrs []string
	add := func(name string) {
		if k := strings.ToLower(name); name != "" && !seen[k] {
			seen[k] = true
			attrs = append(attrs, name)
		}
	}
	plainCol := func(it SelectItem) bool {
		// A window column's Col is the call as written, not an attribute, and the window
		// itself reads whatever PARTITION BY / ORDER BY name -- so a windowed SELECT fetches
		// whole ads rather than a projection.
		return !it.Star && !it.IsAggregate() && !it.Bucket && it.Window == "" &&
			it.Expr == "" && it.Col != ""
	}
	for _, it := range st.Items {
		if !plainCol(it) {
			return nil // may reference arbitrary attributes: fetch the whole ad
		}
		add(it.Col)
	}
	for _, t := range st.OrderBy {
		if !plainCol(t.Item) {
			return nil // ordering by an expression/aggregate needs the whole ad
		}
		add(t.Item.Col)
	}
	return attrs
}

// scanAttrs returns the attributes a client-side scan actually reads from each fetched row --
// the group keys, the aggregate arguments and their filters, the window's partition/order
// terms -- or nil to fetch whole ads.
//
// The client-side paths (a computed GROUP BY key, a time_bucket fallback, a ranking window)
// cannot push their work to the server, so every matching row crosses the wire and is parsed
// here. On a wide job ad that parse IS the query: grouping 20k ads by a CASE expression spent
// 90% of its time in the ClassAd parser, ~50x the cost of the same grouping over a plain
// attribute (which the server does). Projecting to the few attributes actually read shrinks
// both the wire and the parse.
//
// Returning nil is always safe -- it is the old whole-ad fetch -- so anything not analyzable
// (SELECT *, AS OF, an expression this can't parse) falls back rather than guessing at an
// attribute set. Guessing short would not fail loudly; it would quietly group by undefined.
func (e *Executor) scanAttrs(st *Statement) []string {
	if st.AsOf != "" {
		return nil // the point-in-time query has no projected variant
	}
	seen := map[string]bool{}
	var attrs []string
	add := func(name string) {
		if k := strings.ToLower(name); name != "" && name != "*" && !seen[k] {
			seen[k] = true
			attrs = append(attrs, name)
		}
	}
	analyzable := true
	addExpr := func(src string) {
		q, err := vm.Parse(src)
		if err != nil {
			analyzable = false // let the whole-ad path parse it and report the error
			return
		}
		// RowReadAttrs, not ReadAttrs: MY.X reads the row's X, which must be fetched too.
		for _, a := range collections.RowReadAttrs(q) {
			add(a)
		}
	}
	addItem := func(it SelectItem) {
		switch {
		case it.Star:
			analyzable = false // every attribute
		case it.Expr != "":
			addExpr(it.Expr)
		case it.Bucket && it.BucketExpr:
			addExpr(it.Col) // a time_bucket over an expression reads what the expression reads
		default:
			add(it.Col)
		}
	}
	for _, it := range st.Items {
		if it.Window != "" {
			for _, p := range it.WinPartition {
				add(p)
			}
			for _, t := range it.WinOrder {
				addItem(t.Item)
			}
			continue
		}
		if it.IsAggregate() {
			continue // its argument and filter come from aggCallOrder below
		}
		addItem(it)
	}
	// Aggregates from the items AND from HAVING, in the one canonical order.
	for _, a := range aggCallOrder(st) {
		if a.ArgExpr {
			addExpr(a.Arg) // the attributes the argument expression reads, not its text
		} else {
			add(a.Arg)
		}
		if a.Filter != "" {
			addExpr(a.Filter)
		}
	}
	for _, t := range st.OrderBy {
		// A window column is ordered by its computed value; naming it here would only add an
		// attribute no ad has. QUALIFY is window columns only (validateQualify), likewise.
		if t.Item.Window == "" {
			addItem(t.Item)
		}
	}
	if !analyzable || len(attrs) == 0 {
		return nil
	}
	return attrs
}

// queryAdsForClientScan fetches the rows a client-side reduction will consume, projected to
// the attributes it reads when scanAttrs can determine them.
func (e *Executor) queryAdsForClientScan(st *Statement) ([]*classad.ClassAd, error) {
	if attrs := e.scanAttrs(st); attrs != nil {
		return e.queryAdsProjected(st.Table, st.Where, attrs, 0)
	}
	return e.queryAdsAsOf(st.Table, st.Where, 0, st.AsOf)
}

// queryAdsProjected fetches only the projection attributes of each matching row via the
// server-side projection op (QueryRawProject), which streams the old-ClassAd render of the
// projected subset. limit > 0 caps the scan server-side.
func (e *Executor) queryAdsProjected(table, where string, attrs []string, limit int) ([]*classad.ClassAd, error) {
	// EXPLAIN ANALYZE: take the stats-carrying projection stream so the report can show the
	// server-side scan breakdown. It also serves the rows, so a successful call returns
	// here; the wire and plain-text paths below are for the ordinary (non-explain) case and for a
	// server too old to carry the stats trailer.
	if e.explain != nil {
		if ads, ok, err := e.queryAdsProjectedStats(table, where, attrs, limit); err != nil {
			return nil, err
		} else if ok {
			return ads, nil
		}
		// fall through: the server lacks the stats op; serve the rows without a Phase-2 breakdown.
	}
	// Wire-form rows first: the row leaves storage as wire bytes and is rebuilt into an AST
	// here, so rendering it to old-ClassAd text in between costs a render plus a parse for
	// nothing. queryAdsWire hands back a fallback error -- an older server, a table that
	// cannot serve wire rows, or a projected row whose expressions need a sibling the
	// projection dropped -- and the text path below answers those.
	if e.wireEligible(table) {
		ads, werr := e.queryAdsWire(table, where, attrs, limit)
		if werr == nil {
			return ads, nil
		}
		if !wireFallback(werr) {
			return nil, werr
		}
	}
	// The refs-chasing projection, not the plain one: a projected attribute may hold an
	// expression over its siblings (Requirements, Rank, ...), and projecting to exactly
	// the named attributes drops those siblings, so the expression evaluates to undefined
	// here. Against a server without the opcode, fall back to the plain projection --
	// same results for literal attributes, the old undefined for expression ones.
	texts, err := e.c.QueryRawProjectRefs(e.opCtx(), table, constraint(where), attrs, limit)
	if errors.Is(err, dbrpc.ErrProjectRefsUnsupported) {
		texts, err = e.c.QueryRawProject(e.opCtx(), table, constraint(where), attrs, limit)
	}
	if err != nil {
		return nil, err
	}
	return parseProjectedAds(texts)
}

// queryAdsProjectedStats serves the projected rows via the stats-carrying refs projection stream
// and records the server-side scan breakdown into the active explain trace. ok=false with
// a nil error means the server does not implement the stats op, so the caller serves the rows by its
// ordinary path (without a breakdown). Only called when e.explain != nil.
func (e *Executor) queryAdsProjectedStats(table, where string, attrs []string, limit int) ([]*classad.ClassAd, bool, error) {
	var stats collections.ScanStats
	var texts []string
	err := e.c.QueryRawProjectRefsStreamStats(e.opCtx(), table, constraint(where), attrs, limit,
		func(row string) bool { texts = append(texts, row); return true }, &stats)
	if errors.Is(err, dbrpc.ErrProjectRefsUnsupported) {
		return nil, false, nil // server too old for the stats op: let the caller serve rows plainly
	}
	if err != nil {
		return nil, false, err
	}
	ads, perr := parseProjectedAds(texts)
	if perr != nil {
		return nil, false, perr
	}
	e.explain.scan, e.explain.scanOK = stats, true
	return ads, true, nil
}

// parseProjectedAds parses the old-ClassAd text rows a projection op streams (unlike QueryTable's
// bracketed new-ClassAd form) into ads.
func parseProjectedAds(texts []string) ([]*classad.ClassAd, error) {
	ads := make([]*classad.ClassAd, 0, len(texts))
	for _, t := range texts {
		ad, perr := classad.ParseOld(t)
		if perr != nil {
			return nil, fmt.Errorf("parsing a projected ad: %w", perr)
		}
		ads = append(ads, ad)
	}
	return ads, nil
}

// explainTrace collects EXPLAIN ANALYZE execution stats for a row-scan SELECT: how long the
// server fetch and the client-side sort took, and how many rows were fetched vs returned.
type explainTrace struct {
	// subqueryArm names which arm answered a subquery predicate -- the store's semi or anti
	// join, or the membership constraint -- and, when it was the membership arm, why the
	// store did not take it. An arm that was not taken for a reason reads exactly like an
	// arm that was never available, unless the reason is printed.
	subqueryArm  string
	fetchDur     time.Duration
	sortDur      time.Duration
	groupDur     time.Duration // client-side grouping and reduction of the fetched rows
	rowsFetched  int
	rowsReturned int
	// scan is the server-side scan breakdown for a projected row scan: how many
	// segments were pruned vs scanned, and how many records were answered from columns vs
	// reassembled. scanOK marks it as filled -- an older server without the stats op leaves it
	// clear, and the report says so.
	scan   collections.ScanStats
	scanOK bool
	// keyBatch is one sentence per join step saying whether that step narrowed the next
	// side's scan to the keys in hand, and on what numbers. Plain EXPLAIN can only state the
	// rule, because the key count is a fact about rows it has not read; ANALYZE has read
	// them, so it reports the decision itself.
	keyBatch []string
	// joinStats is the same kind of account for a join the STORE ran: which attribute each
	// step narrowed on, how many keys, and -- when a step did not narrow -- why not.
	// joinStatsAsked marks a store-side join that produced the rows, which is where the
	// scanOK precedent stops: whether anything came back is a separate question with three
	// answers, and the report carries them itself (see joinstats.go). Folding them into one
	// bool would print a store that never spoke as a join that narrowed on nothing.
	joinStats      dbrpc.JoinStatsReport
	joinStatsAsked bool
	// fallback says why a statement the plan sent to the server was answered here instead.
	fallback string
}

// execExplain implements EXPLAIN [ANALYZE] <SELECT>. Plain EXPLAIN reports the chosen plan; with
// ANALYZE it also runs the query and reports where the time and rows went: the client-visible plan
// (path, projection/limit push-down, ordering), the client phase timings, and -- for the ops that
// carry a stats trailer (projected row scans and top-K) -- the server-side scan breakdown (segments
// scanned/pruned, records decided from columns vs reassembled). The aggregate ops do not yet carry
// that trailer. A join the store ran carries one of its own, and reports which side's scan each of
// its steps narrowed, or why none did.
func (e *Executor) execExplain(st *Statement) (*Result, error) {
	inner := st.Inner
	if inner == nil {
		return nil, fmt.Errorf("EXPLAIN: nothing to explain")
	}
	if inner.Kind != StmtSelect {
		return nil, fmt.Errorf("EXPLAIN currently supports SELECT only")
	}
	lines := e.describePlan(inner)
	if st.Analyze {
		tr := &explainTrace{}
		e.explain = tr
		start := time.Now()
		_, rerr := e.Exec(inner)
		total := time.Since(start)
		e.explain = nil
		if rerr != nil {
			return nil, rerr
		}
		lines = append(lines, "", fmt.Sprintf("time: total=%s", roundDur(total)))
		if tr.fallback != "" {
			lines = append(lines, "  ran: "+tr.fallback)
		}
		if tr.rowsFetched > 0 || tr.fetchDur > 0 {
			phases := fmt.Sprintf("  fetch=%s  sort=%s", roundDur(tr.fetchDur), roundDur(tr.sortDur))
			if tr.groupDur > 0 {
				phases += fmt.Sprintf("  group=%s", roundDur(tr.groupDur))
			}
			lines = append(lines, phases,
				fmt.Sprintf("rows: fetched=%d  returned=%d", tr.rowsFetched, tr.rowsReturned))
			lines = append(lines, scanStatsLines(tr)...)
		} else if tr.scanOK {
			// A server-side aggregate: only the grouped result crossed the wire (no per-row fetch),
			// but the aggregate op carried its scan breakdown -- so show it. A large reassembled
			// count here is the signature of an aggregate over an attribute the columnar accelerator
			// does not cover (a MAX/MIN/etc. that fell to a per-record scan).
			lines = append(lines, "  (server-side aggregate: only the result crosses the wire)")
			lines = append(lines, aggregateTierLine(tr.scan))
			lines = append(lines, scanStatsLines(tr)...)
		} else {
			lines = append(lines, "  (server-side aggregate: only the result crosses the wire; no per-segment scan breakdown on this path)")
		}
		if len(tr.keyBatch) > 0 {
			lines = append(lines, "key batching:")
			for _, l := range tr.keyBatch {
				lines = append(lines, "  "+l)
			}
		}
		if tr.subqueryArm != "" {
			lines = append(lines, "subquery arm taken: "+tr.subqueryArm)
		}
		// The store-side counterpart of the key-batching block above: the same decision,
		// taken where no EXPLAIN here can watch it. The two never both appear, because a
		// join either ran in the store or ran through the pipeline.
		lines = append(lines, joinStatsLines(tr)...)
	}
	res := &Result{IsSelect: true, Columns: []string{"QUERY PLAN"}}
	for _, l := range lines {
		res.Rows = append(res.Rows, []string{l})
	}
	return res, nil
}

// aggregateTierLine names which server-side tier actually answered an aggregate. The plan line
// above names only the opcode the CLIENT chose, which is the same whichever tier runs, so without
// this two aggregates an order of magnitude apart in wall time print the same "columnar aggregate
// on the archive".
//
// The server reports the tier (ScanStats.Tier); it is not inferred. Inferring it was wrong in the
// direction that matters: only the fall-through scan fills the trailer, so every fast tier leaves
// it zero and was reported as one undifferentiated "index / columnar accelerator". That reads as
// good news, and it hid the case this was built to expose -- a constrained COUNT(*) answered from
// per-segment metadata, doing work proportional to the ARCHIVE while the scan it outranks does
// work proportional to the MATCHES. On a 933-segment history table a selective COUNT(*) took 118ms
// where the same count via a covered column took 11ms, and both printed the identical line.
//
// A server too old to report one leaves TierUnreported, where the old inference is still the best
// available and says only what an all-zero trailer licenses: no segment was opened. That is also
// what a constraint proven to match nothing produces.
func aggregateTierLine(s collections.ScanStats) string {
	switch s.Tier {
	case collections.TierMatchNone:
		return "  answered by: match-none (the constraint cannot match; no data read)"
	case collections.TierIndex:
		return "  answered by: index -- per-segment metadata (postings, stored counts, zone maps); " +
			"cost follows the number of SEGMENTS, not the number of matches"
	case collections.TierColumnar:
		return "  answered by: columnar accelerator (columns read, records not reassembled)"
	case collections.TierScan:
		return fmt.Sprintf("  answered by: record scan (%d record(s) read, %d reassembled) -- the accelerator "+
			"did not cover this aggregate", s.RecordsVisited, s.RecordsReassembled)
	case collections.TierVector:
		return fmt.Sprintf("  answered by: columnar accelerator, expressions vectorized (expression-blocks: "+
			"%d vectorized, %d record by record; %d exception record(s); %d record(s) in windows without columns; "+
			"%d record(s) examined, %d reassembled)",
			s.ExprBlocksVector, s.ExprBlocksRecord, s.ExprRecordExceptions, s.ExprRowRecords,
			s.RecordsVisited, s.RecordsReassembled)
	}
	// TierUnreported: a server that predates the tier field. Fall back to the inference.
	if s.SegmentsTotal == 0 && s.RecordsVisited == 0 {
		return "  answered by: index / columnar accelerator, unreported by this server " +
			"(no segment opened, no record read)"
	}
	return fmt.Sprintf("  answered by: record scan (%d record(s) read, %d reassembled) -- the accelerator "+
		"did not cover this aggregate", s.RecordsVisited, s.RecordsReassembled)
}

// scanStatsLines renders the server-side scan breakdown for an EXPLAIN ANALYZE of a
// projected row scan: how many segments were pruned by zone maps vs actually scanned, and how many
// records the columnar accelerator answered from columns alone vs had to reassemble from the wire
// record -- the difference between a fast projected read and the slow per-record LookupByName path.
// It also renders the top-K cutoff scan (the two-pass server-side TopK fills the same breakdown).
// It reports nothing when the run took a path that carries no scan stats (a server-side aggregate,
// a wire-form or whole-ad fetch, or a server too old for the stats op).
func scanStatsLines(tr *explainTrace) []string {
	if !tr.scanOK {
		return nil
	}
	s := tr.scan
	out := []string{
		segmentsLine(s),
		fmt.Sprintf("      records visited=%d  column-decided=%d  reassembled=%d  matched=%d",
			s.RecordsVisited, s.RecordsColumnDecided, s.RecordsReassembled, s.RowsMatched),
	}
	if s.RecordsReassembled > 0 && s.RecordsVisited > 0 {
		out = append(out, fmt.Sprintf("      note: %d record(s) reassembled from the wire form (per-record attribute lookup); "+
			"a value index or columnar coverage on the filtered/ordered attributes avoids it", s.RecordsReassembled))
	}
	return out
}

// segmentsLine is the first line of the scan breakdown. The total counts every segment in the
// snapshot, so the segments an ordered top-K walk never reached are named beside it; otherwise
// "scanned=1 pruned=0 of 77" leaves 76 unaccounted for.
func segmentsLine(s collections.ScanStats) string {
	if s.SegmentsOrderSkipped > 0 {
		return fmt.Sprintf("scan: segments scanned=%d pruned=%d skipped-by-order=%d of %d",
			s.SegmentsScanned, s.SegmentsPruned, s.SegmentsOrderSkipped, s.SegmentsTotal)
	}
	return fmt.Sprintf("scan: segments scanned=%d pruned=%d of %d", s.SegmentsScanned, s.SegmentsPruned, s.SegmentsTotal)
}

// roundDur formats a duration for the EXPLAIN report at a sensible precision.
func roundDur(d time.Duration) string {
	if d >= time.Millisecond {
		return d.Round(100 * time.Microsecond).String()
	}
	return d.Round(time.Microsecond).String()
}

// describePlan renders the client-visible execution plan for a SELECT: table kind, the chosen
// read path, whether the projection and LIMIT are pushed to the server, and whether ordering
// happens client-side. It mirrors execSelect's routing so the report matches what will run.
func (e *Executor) describePlan(st *Statement) []string {
	if st.IsSetOp() {
		return e.describeSetOpPlan(st)
	}
	if st.IsJoin() {
		return e.describeJoinPlan(st)
	}
	kind := "table"
	if e.isArchive(st.Table) {
		kind = "archive"
	}
	out := []string{fmt.Sprintf("SELECT on %s %q", kind, st.Table)}
	if st.Where != "" {
		out = append(out, "  filter: "+st.Where)
	}
	// A statement the store arm will take does not run the single-table read path at all,
	// so it is described as the join it becomes rather than as a scan with extra lines.
	if lines, whole := e.subqueryPlanLines(st); whole {
		return append(out, lines...)
	} else {
		out = append(out, lines...)
	}
	groupBy := effectiveGroupBy(st)
	aggregate := len(groupBy) > 0 || hasAggregate(st)
	// Server-side TopK: ORDER BY + LIMIT both push down (see topKPlan). Report it as its own plan
	// so the report matches what execSelect runs, and skip the client-side order/limit lines below.
	if !aggregate && !hasWindow(st) {
		if proj, orderCol, desc, ok := e.topKPlan(st); ok {
			dir := "ASC"
			if desc {
				dir = "DESC"
			}
			out = append(out,
				fmt.Sprintf("  path: server-side top-K (ORDER BY %s %s LIMIT %d pushed down); attrs=[%s]",
					orderCol, dir, st.Limit, strings.Join(proj, ", ")),
				fmt.Sprintf("  order+limit: server returns only the %d ordered rows (numeric-indexed key %q)", st.Limit, orderCol))
			if st.AsOf != "" {
				out = append(out, "  as-of: "+st.AsOf+" (point-in-time read; no projection/aggregate push-down)")
			}
			return out
		}
	}
	missingFeat, missing := e.missingExprFeature(st)
	switch {
	case aggregate && st.AsOf == "" && missing && e.isArchive(st.Table) && archiveRefusesFallback(st):
		out = append(out, fmt.Sprintf("  path: refused -- the server did not advertise %q, and evaluating "+
			"the expressions here would fetch every matching record of the archive", missingFeat))
	case aggregate && st.AsOf == "" && missing:
		if proj := e.scanAttrs(st); proj != nil {
			out = append(out, fmt.Sprintf("  path: client-side reduction (the server did not advertise %q; "+
				"projected row scan; every matching row is fetched); attrs=[%s]", missingFeat, strings.Join(proj, ", ")))
		} else {
			out = append(out, fmt.Sprintf("  path: client-side reduction (the server did not advertise %q; "+
				"whole ads fetched; every matching row crosses the wire)", missingFeat))
		}
	case aggregate && computedGroupKey(st) && st.AsOf == "":
		// The server evaluates the key (GroupCol.Expr); a server too old to falls back to the
		// client-side grouping below at run time.
		out = append(out, "  path: server-side grouping on a computed key (the server evaluates the "+
			"expression; only the grouped result crosses the wire)")
	case aggregate && computedGroupKey(st):
		// An AS OF read groups a computed key here, over fetched rows: the server aggregate has no
		// point-in-time variant, so every matching row crosses the wire.
		if proj := e.scanAttrs(st); proj != nil {
			transport := "old-ClassAd text projection"
			if e.wireEligible(st.Table) {
				transport = "wire-form rows"
			}
			out = append(out, fmt.Sprintf(
				"  path: client-side grouping on a computed key (projected row scan, %s; every matching row is fetched); attrs=[%s]",
				transport, strings.Join(proj, ", ")))
		} else {
			out = append(out, "  path: client-side grouping on a computed key (whole ads fetched; every matching row crosses the wire)")
		}
	case aggregate && e.isArchive(st.Table):
		out = append(out, "  path: columnar aggregate on the archive (only the grouped result crosses the wire)")
	case aggregate:
		out = append(out, "  path: server-side aggregate")
	case hasWindow(st):
		// The ranking is client-side, but the rows are still projected: queryAdsForClientScan
		// asks scanAttrs for exactly the attributes the items, the PARTITION BY and the
		// window's own ORDER BY name, so saying "whole ads" would overstate what crosses the
		// wire by however wide the ads are.
		if proj := e.scanAttrs(st); proj != nil {
			out = append(out, fmt.Sprintf(
				"  path: window function (projected row scan; ranking computed client-side); attrs=[%s]",
				strings.Join(proj, ", ")))
		} else {
			out = append(out, "  path: window function (whole ads fetched; ranking computed client-side)")
		}
	default:
		if proj := e.projectionAttrs(st); proj != nil {
			transport := "old-ClassAd text projection"
			if e.wireEligible(st.Table) {
				transport = "wire-form rows"
			}
			out = append(out, fmt.Sprintf("  path: projected row scan (%s); attrs=[%s]", transport, strings.Join(proj, ", ")))
		} else {
			out = append(out, "  path: whole-ad row fetch (no projection push-down)")
		}
	}
	if st.Limit > 0 {
		if len(st.OrderBy) == 0 && !st.Distinct && !aggregate && !hasWindow(st) {
			out = append(out, fmt.Sprintf("  limit: %d pushed to the server", st.Limit))
		} else {
			blocker := "ORDER BY"
			switch {
			case hasWindow(st):
				// Named first because it is the one case where pushing the limit would change
				// the ANSWER rather than only the amount fetched: a server-side cap truncates
				// before the ranking, so the rows returned would be a ranking of an arbitrary
				// prefix. execSelectWindow deliberately does not push it.
				blocker = "the window function"
			case st.Distinct:
				blocker = "DISTINCT"
			case aggregate:
				blocker = "aggregation"
			}
			out = append(out, fmt.Sprintf("  limit: %d applied client-side (after %s; not pushed down)", st.Limit, blocker))
		}
	}
	if len(st.OrderBy) > 0 {
		out = append(out, "  order: client-side sort of the fetched rows")
	}
	if st.AsOf != "" {
		out = append(out, "  as-of: "+st.AsOf+" (point-in-time read; no projection/aggregate push-down)")
	}
	return out
}

func (e *Executor) execSelect(st *Statement) (*Result, error) {
	// A join reads two tables and its rows are composite ads, so none of the single-table
	// pushdowns below apply to it; it plans and runs its own way (join.go).
	if st.IsJoin() {
		return e.execJoin(st)
	}

	// GROUP BY / aggregates -- and DISTINCT over explicit columns, which is just
	// GROUP BY those columns -- are computed server-side (hash-map aggregation):
	// only the grouped result crosses the wire, not every matched ad.
	groupBy := effectiveGroupBy(st)
	if len(groupBy) > 0 || hasAggregate(st) {
		// time_bucket grouping: push the bucketing to the server for a current-time
		// read (only the grouped rows cross the wire). Fall back to client-side
		// bucketing for an AS OF read (the server aggregate has no time-travel
		// variant) or against a server too old to implement the bucketed opcode.
		//
		// A COMPUTED key is grouped by the server evaluating it whichever way the statement
		// spells it: `SELECT Used * 2 AS d, COUNT(*) ... GROUP BY d` and `SELECT DISTINCT
		// Used * 2` both group rows by what the arithmetic evaluates to (GroupCol.Expr). The
		// two predicates are taken together once, because a routing decision made on one of
		// them and re-made on the other is how a DISTINCT over an expression came to be sent
		// off as a GROUP BY an attribute of that name.
		exprKey := computedGroupKey(st)
		// A server that said it cannot evaluate an expression this needs is not asked.
		if st.AsOf == "" && !e.txReads(st.Table) {
			if f, missing := e.missingExprFeature(st); missing {
				return e.exprFallback(st, groupBy, fmt.Sprintf("the server did not advertise %q", f))
			}
		}
		if hasBucket(st) || groupByHasBucket(st) || exprKey {
			// Both table kinds push the bucketing down; only an AS OF read has no server-side
			// aggregate variant and must bucket client-side. On an archive this is what makes
			// "jobs per group per day" answerable from the per-segment indexes instead of by
			// decompressing every record. A computed key goes the same way; a server that
			// cannot evaluate it refuses, and exprFallback decides what happens instead.
			if st.AsOf == "" {
				res, err := e.execAggregateBucketServer(st)
				if err == nil {
					return res, nil
				}
				if exprPushdownUnsupported(err) {
					return e.exprFallback(st, groupBy, err.Error())
				}
				if !bucketPushdownUnsupported(err) {
					return nil, err
				}
			}
			return e.execAggregateBucket(st)
		}
		// Archives use their own server-side aggregate op (with a client-side fallback for an
		// older server), so COUNT/GROUP BY over history streams only the grouped result instead
		// of every matching row to the client.
		if e.isArchive(st.Table) {
			return e.execArchiveAggregate(st, groupBy)
		}
		return e.execAggregate(st, groupBy)
	}

	if hasWindow(st) {
		return e.execSelectWindow(st)
	}

	// Server-side TopK: ORDER BY <numeric-indexed col> {ASC|DESC} LIMIT k with a plain-column
	// projection pushes BOTH the ordering and the limit to the server, so only k rows cross the
	// wire instead of the whole match set fetched and sorted here (the motivating case: "the newest
	// few of a million"). tryTopK returns ok=false for any query that does not qualify, which then
	// runs the normal fetch-and-sort path below.
	fetchStart := time.Now()
	if ads, ok, err := e.tryTopK(st); err != nil {
		return nil, err
	} else if ok {
		if e.explain != nil {
			e.explain.fetchDur = time.Since(fetchStart)
			e.explain.rowsFetched = len(ads)
			e.explain.rowsReturned = len(ads)
		}
		return e.renderSelectRows(st, ads)
	}

	// Push LIMIT to the server only when the final row set is a prefix of the scan
	// order -- i.e. no client-side reordering (ORDER BY) or row-reduction
	// (DISTINCT) happens after the fetch. Otherwise fetch all and cap last.
	pushLimit := 0
	if st.Limit > 0 && len(st.OrderBy) == 0 && !st.Distinct {
		pushLimit = st.Limit
	}
	// Push the column projection to the server for a plain-column SELECT so only the needed
	// attributes cross the wire (and are decoded), instead of every attribute of a wide job
	// ad. nil ⇒ fetch whole ads (SELECT *, expression columns, archives, AS OF -- see
	// projectionAttrs).
	var ads []*classad.ClassAd
	var err error
	fetchStart = time.Now()
	if proj := e.projectionAttrs(st); proj != nil {
		ads, err = e.queryAdsProjected(st.Table, st.Where, proj, pushLimit)
	} else {
		ads, err = e.queryAdsAsOf(st.Table, st.Where, pushLimit, st.AsOf)
	}
	if err != nil {
		return nil, err
	}
	if e.explain != nil {
		e.explain.fetchDur = time.Since(fetchStart)
		e.explain.rowsFetched = len(ads)
	}
	if st.Distinct { // DISTINCT * : de-duplicate whole ads
		ads = dedupeAds(ads)
	}
	sortStart := time.Now()
	if len(st.OrderBy) > 0 {
		if err := sortAds(ads, st.OrderBy); err != nil {
			return nil, err
		}
	}
	if e.explain != nil {
		e.explain.sortDur = time.Since(sortStart)
	}

	limited := applyLimit(ads, st.Limit)
	if e.explain != nil {
		e.explain.rowsReturned = len(limited)
	}
	return e.renderSelectRows(st, limited)
}

// renderSelectRows builds the tabular Result from the already-ordered, already-limited ads of a
// row-scan SELECT: SELECT * expands to every attribute, otherwise each selected item renders by
// name or by evaluating its expression. Shared by the normal fetch-and-sort path and the
// server-side TopK fast path, which both arrive here with the final ad set.
func (e *Executor) renderSelectRows(st *Statement, limited []*classad.ClassAd) (*Result, error) {
	res := &Result{IsSelect: true, Ads: limited}

	// SELECT * : every attribute, each rendered by name.
	if len(st.Items) == 1 && st.Items[0].Star {
		res.Columns = e.starColumns(limited)
		res.Star = true
		for _, ad := range limited {
			row := make([]string, len(res.Columns))
			for j, col := range res.Columns {
				row[j] = valueDisplay(ad.EvaluateAttr(col))
			}
			res.Rows = append(res.Rows, row)
		}
		return res, nil
	}

	// Explicit items. Precompile any expression columns once (e.g.
	// "CurrentTime - EnteredHistoryTime"); a plain column is rendered by attribute name.
	compiled := make([]*classad.Expr, len(st.Items))
	for j, it := range st.Items {
		res.Columns = append(res.Columns, it.Header())
		if it.Expr != "" {
			ex, perr := classad.ParseExpr(it.Expr)
			if perr != nil {
				return nil, fmt.Errorf("SELECT expression %q: %w", it.Expr, perr)
			}
			compiled[j] = ex
		}
	}
	// Each item is evaluated once and lands twice: as the table's display cell, and as a
	// typed attribute of this row's projected ad. Building the ad here, where the
	// classad.Value still exists, is what keeps a computed column a number in JSON instead
	// of the text the table shows; naming it from res.Columns is what keeps the two output
	// shapes carrying the same names.
	res.Projected = make([]*classad.ClassAd, 0, len(limited))
	for _, ad := range limited {
		row := make([]string, len(st.Items))
		proj := classad.New()
		for j, it := range st.Items {
			var v classad.Value
			if compiled[j] != nil {
				v = compiled[j].Eval(ad)
			} else {
				v = ad.EvaluateAttr(it.Col)
			}
			row[j] = valueDisplay(v)
			insertValue(proj, res.Columns[j], v)
		}
		res.Rows = append(res.Rows, row)
		res.Projected = append(res.Projected, proj)
	}
	return res, nil
}

// tryTopK routes a qualifying ORDER BY <col> {ASC|DESC} LIMIT k to the server-side TopK op and
// returns its k rows (already ordered and limited). ok=false means the query does not qualify --
// the caller runs the normal fetch-and-sort path. It qualifies when: there is a positive LIMIT and
// exactly one ORDER BY term on a plain column; the SELECT projects to a fixed plain-column set
// (projectionAttrs != nil, which already excludes SELECT *, expression columns, DISTINCT, AS OF,
// and in-transaction reads); and the order column is a value-indexed / zone-mapped attribute, hence
// numeric -- TopK orders numerically, so a string key would wrongly skip every row. An older server
// without the op reports ErrTopKUnsupported and we fall back.
func (e *Executor) tryTopK(st *Statement) ([]*classad.ClassAd, bool, error) {
	proj, orderCol, desc, ok := e.topKPlan(st)
	if !ok {
		return nil, false, nil
	}
	texts, err := e.topKRows(st.Table, constraint(st.Where), proj, orderCol, desc, st.Limit)
	if errors.Is(err, dbrpc.ErrTopKUnsupported) {
		return nil, false, nil // older server: fall back to fetch-and-sort
	}
	if err != nil {
		return nil, false, err
	}
	ads := make([]*classad.ClassAd, 0, len(texts))
	for _, t := range texts {
		ad, perr := classad.ParseOld(t)
		if perr != nil {
			return nil, false, fmt.Errorf("parsing a TopK row: %w", perr)
		}
		ads = append(ads, ad)
	}
	return ads, true, nil
}

// topKRows runs the server-side top-K and returns the k projected old-ClassAd rows. Outside EXPLAIN
// ANALYZE it uses the plain op. Under EXPLAIN ANALYZE it uses the stats-carrying op and records the
// cutoff-scan breakdown (segments, records column-decided vs reassembled) into the active explain
// trace so scanStatsLines can render it; against a server that has plain TopK but not the stats op
// it falls back to TopK for the rows without a breakdown, and ErrTopKUnsupported propagates up so the
// caller drops to the ordinary fetch-and-sort path.
func (e *Executor) topKRows(table, where string, proj []string, orderCol string, desc bool, k int) ([]string, error) {
	if e.explain != nil {
		var stats collections.ScanStats
		texts, err := e.c.TopKStats(e.opCtx(), table, where, proj, orderCol, desc, k, &stats)
		if err == nil {
			e.explain.scan, e.explain.scanOK = stats, true
			return texts, nil
		}
		if !errors.Is(err, dbrpc.ErrTopKUnsupported) {
			return nil, err
		}
		// Server too old for the stats op: still use plain TopK for the rows, without a breakdown.
	}
	return e.c.TopK(e.opCtx(), table, where, proj, orderCol, desc, k)
}

// topKPlan reports whether st can be served by the server-side TopK op, and if so the projection,
// order column, and direction to send. It is the single gate shared by tryTopK (which executes it)
// and describePlan (which reports it), so EXPLAIN never disagrees with what runs. See tryTopK for
// the qualifying conditions.
func (e *Executor) topKPlan(st *Statement) (proj []string, orderCol string, desc bool, ok bool) {
	if st.Limit <= 0 || len(st.OrderBy) != 1 {
		return nil, "", false, false
	}
	term := st.OrderBy[0]
	proj = e.projectionAttrs(st)
	if proj == nil || term.Item.Col == "" || term.Item.IsAggregate() {
		return nil, "", false, false
	}
	if !e.numericOrderCol(st.Table, term.Item.Col) {
		return nil, "", false, false
	}
	return proj, term.Item.Col, term.Desc, true
}

// numericOrderCol reports whether col is safe to use as a server-side TopK order key for table:
// a value-indexed or zone-mapped attribute, which the collection maintains as a numeric [min,max]
// structure. The per-table set is loaded once from the basic diagnostics (only ever reached for a
// query shape that could use TopK) and cached; a load error returns false without caching, so it
// retries. The basic report carries both lists. The full one also sizes every index and walks
// every segment's sidecar, which took 11-37 s on a cold archive before the query itself ran.
func (e *Executor) numericOrderCol(table, col string) bool {
	set, ok := e.numericOrderCols[table]
	if !ok {
		d, err := e.c.DiagnosticsBasicTable(e.opCtx(), table)
		if err != nil {
			return false // couldn't learn the schema: do not risk a wrong-typed order key
		}
		set = make(map[string]bool, len(d.ValueIndexes)+len(d.ZoneAttrs))
		for _, a := range d.ValueIndexes {
			set[strings.ToLower(a)] = true
		}
		for _, a := range d.ZoneAttrs {
			set[strings.ToLower(a)] = true
		}
		if e.numericOrderCols == nil {
			e.numericOrderCols = map[string]map[string]bool{}
		}
		e.numericOrderCols[table] = set
	}
	return set[strings.ToLower(col)]
}

// hasAggregate reports whether any selected item is computed per group -- a bare aggregate
// or an expression with aggregates lifted out of it -- so the statement takes an aggregate
// execution path rather than a row scan.
func hasAggregate(st *Statement) bool {
	// A HAVING makes the statement group-level even with no aggregate in the projection
	// and no GROUP BY: it filters the single implicit group (`SELECT 1 FROM t HAVING
	// COUNT(*) > 3`).
	if st.Having != "" {
		return true
	}
	for _, it := range st.Items {
		if it.GroupLevel() {
			return true
		}
	}
	return false
}

// effectiveGroupBy is st.GroupBy, or -- for a DISTINCT over explicit columns --
// the projected column names (DISTINCT a, b == GROUP BY a, b).
func effectiveGroupBy(st *Statement) []string {
	if len(st.GroupBy) > 0 {
		return st.GroupBy
	}
	if st.Distinct && !hasAggregate(st) && !(len(st.Items) == 1 && st.Items[0].Star) {
		cols := make([]string, 0, len(st.Items))
		for _, it := range st.Items {
			cols = append(cols, it.Col)
		}
		return cols
	}
	return nil
}

// execAggregate runs a GROUP BY / aggregate query on the server and assembles the
// tabular result in the SELECT's column order, then applies ORDER BY and LIMIT.
func (e *Executor) execAggregate(st *Statement, groupBy []string) (*Result, error) {
	// Point-in-time aggregates are computed client-side over the AS OF rows (the
	// server aggregate pushdown is current-time only). Fetch the historical rows and
	// group/reduce locally.
	// Likewise inside a transaction: the server aggregate reduces over the COMMITTED
	// store, so a COUNT(*) after an INSERT in the same transaction would not count it.
	// Fetch through the transaction and reduce locally instead -- the same fetch-and-
	// reduce path AS OF uses.
	if st.AsOf != "" || e.txReads(st.Table) {
		return e.execAggregateAsOf(st, groupBy)
	}
	aggs, groupIdx := aggSpecs(st, groupBy)
	rows, err := e.c.AggregateTable(e.opCtx(), st.Table, constraint(st.Where), groupBy, aggs)
	if exprPushdownUnsupported(err) {
		return e.exprFallback(st, groupBy, err.Error())
	}
	if err != nil {
		return nil, err
	}
	return formatAggResult(st, groupIdx, rows)
}

// execArchiveAggregate computes a GROUP BY / aggregate SELECT over an append-only history
// table using the server-side archive aggregate (only the grouped result crosses the wire,
// instead of every matched row). A server too old to know the op reports
// ErrArchiveAggregateUnsupported, so we fall back to client-side aggregation over the rows.
func (e *Executor) execArchiveAggregate(st *Statement, groupBy []string) (*Result, error) {
	aggs, groupIdx := aggSpecs(st, groupBy)
	rows, err := e.archiveAggregateRows(st.Table, constraint(st.Where), groupBy, aggs)
	if exprPushdownUnsupported(err) {
		return e.exprFallback(st, groupBy, err.Error()) // refused: see exprFallback
	}
	if errors.Is(err, dbrpc.ErrArchiveAggregateUnsupported) {
		return e.execAggregateAsOf(st, groupBy) // client-side fetch-and-reduce fallback
	}
	if err != nil {
		return nil, err
	}
	return formatAggResult(st, groupIdx, rows)
}

// archiveAggregateRows runs the server-side archive aggregate. Outside EXPLAIN ANALYZE it uses the
// plain op; under it, the stats-carrying op, recording the scan breakdown into the explain trace so
// scanStatsLines can render it -- a large RecordsReassembled marks an aggregate over an attribute
// the columnar accelerator does not cover (a MAX/MIN/etc. that fell to a per-record scan). Against a
// server that has the plain aggregate but not the stats op it falls back to the plain op (no
// breakdown); ErrArchiveAggregateUnsupported propagates so execArchiveAggregate drops to the
// client-side fetch-and-reduce path.
func (e *Executor) archiveAggregateRows(table, where string, groupBy []string, aggs []dbrpc.AggSpec) ([]dbrpc.AggRow, error) {
	groups := make([]dbrpc.GroupCol, len(groupBy))
	for i, g := range groupBy {
		groups[i] = dbrpc.GroupCol{Attr: g}
	}
	return e.archiveAggregateColRows(table, where, groups, aggs)
}

// archiveAggregateColRows is archiveAggregateRows over group columns that may carry a bucket
// width. Both the plain and the bucketed archive aggregate come through here so a time_bucket
// GROUP BY gets the same EXPLAIN ANALYZE breakdown as an unbucketed one: the stats op carries the
// wide frame (bucket widths and per-aggregate filters) already, so there is no shape it cannot
// serve, and routing the bucketed query around it was the reason the slow bucketed aggregate --
// the one that falls to a per-record scan and takes minutes -- reported no numbers at all while
// the fast one did.
func (e *Executor) archiveAggregateColRows(table, where string, groups []dbrpc.GroupCol, aggs []dbrpc.AggSpec) ([]dbrpc.AggRow, error) {
	if e.explain != nil {
		var stats collections.ScanStats
		rows, err := e.c.ArchiveAggregateStats(e.opCtx(), table, where, groups, aggs, &stats)
		if err == nil {
			e.explain.scan, e.explain.scanOK = stats, true
			return rows, nil
		}
		// Server too old for the stats op (bad opcode): use the plain op for the rows, no breakdown.
		if !errors.Is(err, dbrpc.ErrArchiveAggregateUnsupported) && !errors.Is(err, dbrpc.ErrExtendedAggregateUnsupported) {
			return nil, err
		}
	}
	return e.c.ArchiveAggregateBucketed(e.opCtx(), table, where, groups, aggs)
}

// cheapRowCount reports how many rows a table holds, but ONLY when the server can answer
// from its counters rather than by reading records: the count aggregate reaches an O(1)
// length for a mutable table and a zone-pruned count for an archive.
//
// ok=false means "not known cheaply", and the caller must treat it as no information rather
// than as zero. Unlike archiveRowCount this never falls back to counting rows here: it exists
// to inform a planning decision, and a decision that scans a whole history table to decide
// whether to scan a whole history table is worse than not deciding at all. Any error at all
// reports not-known, so an older server simply leaves the caller with its prior behavior.
func (e *Executor) cheapRowCount(table string) (int, bool) {
	if n, ok := e.rowCounts[table]; ok {
		return n, true
	}
	aggs := []dbrpc.AggSpec{{Func: dbrpc.AggCount, Arg: "*"}}
	var rows []dbrpc.AggRow
	var err error
	if e.isArchive(table) {
		rows, err = e.c.ArchiveAggregate(e.opCtx(), table, "true", nil, aggs)
	} else {
		rows, err = e.c.AggregateTable(e.opCtx(), table, "true", nil, aggs)
	}
	if err != nil || len(rows) == 0 || len(rows[0].Values) == 0 {
		return 0, false
	}
	n, cerr := strconv.Atoi(rows[0].Values[0])
	if cerr != nil || n < 0 {
		return 0, false
	}
	if e.rowCounts != nil {
		e.rowCounts[table] = n
	}
	return n, true
}

// archiveRowCount returns the number of rows in an append-only history table via the
// server-side count aggregate (falling back to a client-side count against an older server).
func (e *Executor) archiveRowCount(table string) (int, error) {
	rows, err := e.c.ArchiveAggregate(e.opCtx(), table, "true", nil,
		[]dbrpc.AggSpec{{Func: dbrpc.AggCount, Arg: "*"}})
	if errors.Is(err, dbrpc.ErrArchiveAggregateUnsupported) {
		ads, aerr := e.queryAds(table, "", 0) // client-side fallback (queryAds routes archives)
		if aerr != nil {
			return 0, aerr
		}
		return len(ads), nil
	}
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 || len(rows[0].Values) == 0 {
		return 0, nil
	}
	return strconv.Atoi(rows[0].Values[0])
}

// aggSpecs builds the aggregate specs (flattened in item order, so an expression over
// several aggregates contributes each of them) and the group-column index map for a
// GROUP BY / aggregate SELECT.
func aggSpecs(st *Statement, groupBy []string) ([]dbrpc.AggSpec, map[string]int) {
	groupIdx := map[string]int{}
	for i, g := range groupBy {
		groupIdx[strings.ToLower(g)] = i
	}
	return aggSpecsFor(st), groupIdx
}

// namedGroupProjector wires the SELECT items to a group tuple addressed BY NAME (the server
// aggregate returns the GROUP BY columns in their declared order).
func namedGroupProjector(st *Statement, groupBy []string, groupIdx map[string]int) (*aggProjector, error) {
	groupAt := make([]int, len(st.Items))
	for i, it := range st.Items {
		groupAt[i] = -1
		if !it.GroupLevel() {
			if idx, ok := groupIdx[strings.ToLower(it.Col)]; ok {
				groupAt[i] = idx
			}
		}
	}
	return newAggProjector(st, groupAt, groupBy)
}

// positionalGroupProjector wires the SELECT items to a group tuple addressed BY POSITION:
// the bucketed aggregate groups by the projected non-aggregate items in order, so the i'th
// such item is the i'th group column.
func positionalGroupProjector(st *Statement) (*aggProjector, error) {
	groupAt := make([]int, len(st.Items))
	var groupCol []string
	for i, it := range st.Items {
		groupAt[i] = -1
		if it.GroupLevel() {
			continue
		}
		groupAt[i] = len(groupCol)
		groupCol = append(groupCol, it.Col)
	}
	return newAggProjector(st, groupAt, groupCol)
}

// addAggRow appends one group's output row to res, and beside it the projected ad holding
// the same cells as values. groupVals is the group tuple as values (see aggProjector.project).
func addAggRow(res *Result, p *aggProjector, group []string, groupVals []classad.Value, values []string) {
	row, ad := p.project(group, groupVals, values)
	res.Rows = append(res.Rows, row)
	if ad != nil {
		res.Projected = append(res.Projected, ad)
	}
}

// finishAggRows applies the SELECT's ORDER BY and LIMIT to a reduced aggregate result and
// settles its projection.
//
// THE PROJECTION IS ALL OR NOTHING. A format that reads it reads it for every row, so a
// result whose rows were partly ads and partly display strings would serialize two shapes
// under one column set, and the rows that fell back would be the ones silently missing
// their columns. One row that could not be projected therefore drops the projection for the
// whole result, which leaves every row exactly as it was. The count is the test: project
// appends an ad per row or none at all, so a short slice is precisely the case.
//
// ORDER BY and LIMIT both reach the ads as well as the rows, since the two are parallel.
func finishAggRows(res *Result, st *Statement) (*Result, error) {
	if len(res.Projected) != len(res.Rows) {
		res.Projected = nil
	}
	if len(st.OrderBy) > 0 {
		if err := sortRows(res, st.OrderBy); err != nil {
			return nil, err
		}
	}
	if st.Limit > 0 && len(res.Rows) > st.Limit {
		res.Rows = res.Rows[:st.Limit]
		if len(res.Projected) > st.Limit {
			res.Projected = res.Projected[:st.Limit]
		}
	}
	return res, nil
}

// formatAggResult assembles server-side aggregate rows into the SELECT's column order, then
// applies ORDER BY and LIMIT.
func formatAggResult(st *Statement, groupIdx map[string]int, rows []dbrpc.AggRow) (*Result, error) {
	proj, err := namedGroupProjector(st, st.GroupBy, groupIdx)
	if err != nil {
		return nil, err
	}
	res := &Result{IsSelect: true, Columns: proj.columns()}
	for _, gr := range rows {
		if !proj.keep(gr.Group, gr.Values) {
			continue
		}
		addAggRow(res, proj, gr.Group, gr.GroupValues, gr.Values)
	}
	return finishAggRows(res, st)
}

// execAggregateAsOf computes a GROUP BY / aggregate SELECT over a point-in-time
// snapshot by fetching the AS OF rows and grouping/reducing them client-side (the
// server aggregate pushdown has no time-travel variant in v1).
func (e *Executor) execAggregateAsOf(st *Statement, groupBy []string) (*Result, error) {
	ads, err := e.queryAdsAsOf(st.Table, st.Where, 0, st.AsOf)
	if err != nil {
		return nil, err
	}
	return e.aggregateOverAds(st, groupBy, ads)
}

// exprFeatures lists the server features a grouped statement needs beyond the attribute
// aggregate: a computed group key or a time_bucket over an expression needs the server to
// evaluate group expressions, and an expression argument needs it to evaluate those.
func exprFeatures(st *Statement) []dbrpc.Feature {
	var fs []dbrpc.Feature
	if computedGroupKey(st) || hasBucketExpr(st) {
		fs = append(fs, dbrpc.FeatGroupExpr)
	}
	argExpr, quantile := false, false
	for _, a := range aggCallOrder(st) {
		argExpr = argExpr || a.ArgExpr
		quantile = quantile || isDistributionAgg(a.Func) && aggFunc(strings.ToUpper(a.Func)) != db.AggUser
	}
	// A distribution aggregate rides the expression frames too, so it needs both.
	if argExpr || quantile {
		fs = append(fs, dbrpc.FeatAggExpr)
	}
	if quantile {
		fs = append(fs, dbrpc.FeatQuantiles)
	}
	return fs
}

// hasBucketExpr reports whether any selected item is a time_bucket over an expression.
func hasBucketExpr(st *Statement) bool {
	for _, it := range st.Items {
		if it.Bucket && it.BucketExpr {
			return true
		}
	}
	return false
}

// missingExprFeature reports the first feature exprFeatures needs that the server advertised
// its features without. A server that advertised nothing is asked, and its refusal reaches
// exprFallback through exprPushdownUnsupported.
func (e *Executor) missingExprFeature(st *Statement) (dbrpc.Feature, bool) {
	for _, f := range exprFeatures(st) {
		if e.c.Supports(f) == dbrpc.SupportNo {
			return f, true
		}
	}
	return "", false
}

// archiveRefusesFallback reports whether a statement asks what no server before expression
// aggregates answered over an archive -- an expression argument, a time_bucket over an expression,
// or a built-in distribution aggregate -- so a client-side answer would be a new full fetch of the history rather than the
// projected grouping a computed key and a DISTINCT over one have always had.
func archiveRefusesFallback(st *Statement) bool {
	if hasBucketExpr(st) {
		return true
	}
	for _, a := range aggCallOrder(st) {
		if a.ArgExpr || aggFunc(strings.ToUpper(a.Func)) >= db.AggMedian && aggFunc(strings.ToUpper(a.Func)) <= db.AggStddev {
			return true
		}
	}
	return false
}

// exprFallback answers a grouped statement whose expressions the server cannot evaluate, why
// saying what it lacks.
//
// Over an ARCHIVE it refuses the shapes archiveRefusesFallback names: evaluating them here means
// fetching every matching record, which on a history table is the table, and nothing would say
// so; dbrpc refuses the same question rather than fall back for the same reason. A computed key
// or a DISTINCT over one is grouped here over projected rows, as before expression aggregates.
// Over a mutable table everything is reduced here over the projected rows.
func (e *Executor) exprFallback(st *Statement, groupBy []string, why string) (*Result, error) {
	if e.isArchive(st.Table) && archiveRefusesFallback(st) {
		return nil, fmt.Errorf("this query evaluates expressions the server cannot (%s); computing "+
			"them here would fetch every matching record of archive %q, so it is refused -- "+
			"upgrade the server", why, st.Table)
	}
	if e.explain != nil {
		e.explain.fallback = "client-side reduction: " + why
	}
	if hasBucket(st) || groupByHasBucket(st) || computedGroupKey(st) {
		return e.execAggregateBucket(st)
	}
	fetchStart := time.Now()
	ads, err := e.queryAdsForClientScan(st)
	if err != nil {
		return nil, err
	}
	if e.explain != nil {
		e.explain.fetchDur = time.Since(fetchStart)
		e.explain.rowsFetched = len(ads)
	}
	return e.aggregateOverAds(st, groupBy, ads)
}

// aggregateOverAds groups and reduces fetched ads client-side by the attribute columns groupBy.
func (e *Executor) aggregateOverAds(st *Statement, groupBy []string, ads []*classad.ClassAd) (*Result, error) {
	groupIdx := map[string]int{}
	for i, g := range groupBy {
		groupIdx[strings.ToLower(g)] = i
	}
	// Bucket ads by their group-column tuple, preserving first-seen order.
	// groupVals is the tuple the key was rendered FROM, kept beside it so the output row
	// can carry each group column as the value it is rather than as text that has to be
	// read back. It is the first member's: members of one group render alike but need not
	// be identical values, and the key itself does not distinguish them either, so the
	// label and the value name the same group however the group was formed.
	type bucket struct {
		group     []string
		groupVals []classad.Value
		ads       []*classad.ClassAd
	}
	var order []string
	buckets := map[string]*bucket{}
	for _, ad := range ads {
		g := make([]string, len(groupBy))
		gv := make([]classad.Value, len(groupBy))
		for i, col := range groupBy {
			gv[i] = ad.EvaluateAttr(col)
			g[i] = groupLabel(gv[i])
		}
		key := strings.Join(g, "\x00")
		b := buckets[key]
		if b == nil {
			b = &bucket{group: g, groupVals: gv}
			buckets[key] = b
			order = append(order, key)
		}
		b.ads = append(b.ads, ad)
	}
	// With no GROUP BY and no rows, aggregates over the empty set still yield one row
	// (e.g. COUNT(*) = 0).
	if len(groupBy) == 0 && len(order) == 0 {
		order = []string{""}
		buckets[""] = &bucket{}
	}

	proj, err := namedGroupProjector(st, groupBy, groupIdx)
	if err != nil {
		return nil, err
	}
	res := &Result{IsSelect: true, Columns: proj.columns()}
	for _, key := range order {
		b := buckets[key]
		vals, err := reduceAggs(st, b.ads)
		if err != nil {
			return nil, err
		}
		if !proj.keep(b.group, vals) {
			continue
		}
		addAggRow(res, proj, b.group, b.groupVals, vals)
	}
	return finishAggRows(res, st)
}

// hasBucket reports whether any selected item is a time_bucket grouping expression.
func hasBucket(st *Statement) bool {
	for _, it := range st.Items {
		if it.Bucket {
			return true
		}
	}
	return false
}

// execAggregateBucketServer runs a time_bucket GROUP BY on the server, pushing the
// bucketing down (only the grouped rows cross the wire) via the dbrpc bucketed
// aggregate. It returns an error wrapping dbrpc.ErrBucketedUnsupported when the
// server is too old, so the caller falls back to client-side bucketing. Grouping is
// driven by the projected non-aggregate items (as in execAggregateBucket), so the
// returned group tuple lines up positionally with the output columns.
// bucketPushdownUnsupported reports whether err means the server cannot do the bucketed
// aggregate itself -- an opcode it does not implement -- so the caller should reduce
// client-side instead of failing the query. Mutable tables and archives signal this with
// their own sentinels, and a filtered aggregate has a third: it must never be silently
// retried without its filters.
func bucketPushdownUnsupported(err error) bool {
	return errors.Is(err, dbrpc.ErrBucketedUnsupported) ||
		errors.Is(err, dbrpc.ErrArchiveAggregateUnsupported) ||
		errors.Is(err, dbrpc.ErrFilteredAggregateUnsupported)
}

// exprPushdownUnsupported reports whether err means the server cannot evaluate a group or
// argument expression itself, so the caller should reduce client-side over the rows instead.
func exprPushdownUnsupported(err error) bool {
	return errors.Is(err, dbrpc.ErrGroupExprUnsupported) || errors.Is(err, dbrpc.ErrAggExprUnsupported) ||
		errors.Is(err, dbrpc.ErrQuantileUnsupported)
}

func (e *Executor) execAggregateBucketServer(st *Statement) (*Result, error) {
	proj, err := positionalGroupProjector(st)
	if err != nil {
		return nil, err
	}
	var groups []dbrpc.GroupCol
	aggs := proj.specs()
	for _, it := range st.Items {
		if it.GroupLevel() {
			continue
		}
		// A plain group column has BucketWidth 0; a time_bucket item carries its width. A
		// computed key -- an expression, or a time_bucket over one -- is grouped by the server
		// evaluating it (dbrpc.GroupCol.Expr).
		g := dbrpc.GroupCol{Attr: it.Col, BucketWidth: it.BucketWidth}
		switch {
		case it.Expr != "":
			g.Expr = it.Expr
		case it.Bucket && it.BucketExpr:
			g.Expr = it.Col
		}
		groups = append(groups, g)
	}
	// Archives and mutable tables have separate aggregate opcodes; both carry group bucket
	// widths, so the only difference here is which one to call. The archive goes through
	// archiveAggregateColRows so that under EXPLAIN ANALYZE it asks for the scan breakdown --
	// without it a bucketed aggregate reported nothing, which read as "fast" for exactly the
	// query that falls to the per-record scan. The mutable table has no stats-carrying bucketed
	// opcode to ask for, so it still reports no breakdown.
	var rows []dbrpc.AggRow
	if e.isArchive(st.Table) {
		rows, err = e.archiveAggregateColRows(st.Table, constraint(st.Where), groups, aggs)
	} else {
		rows, err = e.c.AggregateBucketedTable(e.opCtx(), st.Table, constraint(st.Where), groups, aggs)
	}
	if err != nil {
		return nil, err
	}
	res := &Result{IsSelect: true, Columns: proj.columns()}
	for _, gr := range rows {
		if !proj.keep(gr.Group, gr.Values) {
			continue
		}
		addAggRow(res, proj, gr.Group, gr.GroupValues, gr.Values)
	}
	return finishAggRows(res, st)
}

// execAggregateBucket computes a grouping the server cannot do: one whose key is a
// time_bucket(...) floor, a computed GROUP BY term, or a DISTINCT over a computed column.
// It fetches the matching rows (honoring an AS OF instant) and groups/reduces them
// client-side -- the server aggregate can only group by raw attribute values, so none of
// those keys can be pushed down. Grouping is driven by the projected non-aggregate items
// (validateSelect ensures those are exactly the GROUP BY terms when bucketing, and a
// DISTINCT names no other terms at all), so the group tuple lines up with the output
// columns positionally.
func (e *Executor) execAggregateBucket(st *Statement) (*Result, error) {
	fetchStart := time.Now()
	ads, err := e.queryAdsForClientScan(st)
	if err != nil {
		return nil, err
	}
	groupStart := time.Now()
	if e.explain != nil {
		e.explain.fetchDur = groupStart.Sub(fetchStart)
		e.explain.rowsFetched = len(ads)
	}
	// Compile each computed group key ONCE. Parsing it per ad made a grouped CASE query
	// spend most of its time in the ClassAd parser -- 50x the cost of grouping by a plain
	// attribute over the same rows.
	groupExpr := make([]*classad.Expr, len(st.Items))
	for j, it := range st.Items {
		if it.GroupLevel() || it.Bucket || it.Expr == "" {
			continue
		}
		ex, perr := classad.ParseExpr(it.Expr)
		if perr != nil {
			return nil, fmt.Errorf("GROUP BY expression %q: %w", it.Col, perr)
		}
		groupExpr[j] = ex
	}
	// Each group key is kept twice: as the label that forms the group, and as the value it
	// was rendered from, so the output row can carry the column as the value it is. A
	// bucket's value is the floor itself, which is the number the series is indexed by.
	type group struct {
		vals      []string
		groupVals []classad.Value
		ads       []*classad.ClassAd
	}
	var order []string
	groups := map[string]*group{}
	for _, ad := range ads {
		vals := make([]string, 0, len(st.Items))
		gvals := make([]classad.Value, 0, len(st.Items))
		drop := false
		for j, it := range st.Items {
			if it.IsAggregate() {
				continue
			}
			if it.Bucket {
				var sec float64
				var ok bool
				if it.BucketExpr {
					sec, ok = bucketExprNumber(it.Col, ad)
				} else {
					sec, ok = ad.EvaluateAttrNumber(it.Col)
				}
				if !ok {
					drop = true // undefined bucket timestamp: row falls out of the series
					break
				}
				floor, sized := bucketFloorSec(sec, it.BucketWidth)
				if !sized {
					drop = true // no width: the row indexes no bucket
					break
				}
				vals = append(vals, strconv.FormatInt(floor, 10))
				gvals = append(gvals, classad.NewIntValue(floor))
				continue
			}
			var v classad.Value
			if groupExpr[j] != nil {
				v = groupExpr[j].Eval(ad)
			} else {
				v = ad.EvaluateAttr(it.Col)
			}
			vals = append(vals, groupLabel(v))
			gvals = append(gvals, v)
		}
		if drop {
			continue
		}
		key := strings.Join(vals, "\x00")
		g := groups[key]
		if g == nil {
			g = &group{vals: vals, groupVals: gvals}
			groups[key] = g
			order = append(order, key)
		}
		g.ads = append(g.ads, ad)
	}

	proj, err := positionalGroupProjector(st)
	if err != nil {
		return nil, err
	}
	res := &Result{IsSelect: true, Columns: proj.columns()}
	for _, key := range order {
		g := groups[key]
		vals, err := reduceAggs(st, g.ads)
		if err != nil {
			return nil, err
		}
		if !proj.keep(g.vals, vals) {
			continue
		}
		addAggRow(res, proj, g.vals, g.groupVals, vals)
	}
	if e.explain == nil {
		return finishAggRows(res, st)
	}
	e.explain.groupDur = time.Since(groupStart)
	sortStart := time.Now()
	res, err = finishAggRows(res, st)
	e.explain.sortDur = time.Since(sortStart)
	if res != nil {
		e.explain.rowsReturned = len(res.Rows)
	}
	return res, err
}

// bucketFloorSec floors unix-epoch seconds to a width-aligned bucket, aligned to the epoch
// so bucket boundaries are stable across queries. A non-positive width has no buckets at
// all and is reported as such rather than floored to anything, which keeps that row out of
// the series the way an unreadable timestamp does.
//
// It returns the NUMBER rather than its decimal text because the floor lands in two places
// at once -- the group's label, which is that text and is the same shape the frame layer
// reads as a time field, and the group's value, which is the integer the series is indexed
// by. Rendering it once and reading it back would make the second a guess at the first.
func bucketFloorSec(sec float64, width int64) (int64, bool) {
	if width <= 0 {
		return 0, false
	}
	return int64(math.Floor(sec/float64(width))) * width, true
}

// aggregateAds reduces one aggregate call over a group's ads (client-side, for AS OF and
// time_bucket). It takes the call rather than the SELECT item so a bare aggregate and one
// lifted out of an expression reduce through the same code.
// aggArgEval returns the accessor for an aggregate's argument. A bare attribute name is
// looked up directly; a qualified one -- `h.Cpus`, which only a join produces -- is a ClassAd
// select over the row's member ad, so it is compiled once and evaluated per row. An argument
// that does not compile reads as undefined, which the reducers already skip.
func aggArgEval(arg string) func(*classad.ClassAd) classad.Value {
	if isBareIdent(arg) {
		return func(ad *classad.ClassAd) classad.Value { return ad.EvaluateAttr(arg) }
	}
	ex, err := classad.ParseExpr(arg)
	if err != nil {
		return func(*classad.ClassAd) classad.Value { return classad.NewUndefinedValue() }
	}
	return func(ad *classad.ClassAd) classad.Value { return ex.Eval(ad) }
}

func aggregateAds(it AggCall, ads []*classad.ClassAd) (string, error) {
	// A conditional aggregate sees only its own rows. The client-side paths reduce over ads
	// rather than projected values, so the filter is applied here -- if it were skipped the
	// AS OF and time_bucket paths would quietly answer the unfiltered question.
	if it.Filter != "" {
		ads = filterAds(it.Filter, ads)
	}
	argOf := aggArgEval(it.Arg)
	// A registered aggregate is reduced by itself, as the server reduces it -- including one
	// registered under a distribution aggregate's name, which takes precedence over the built-in.
	if aggFunc(strings.ToUpper(it.Func)) == db.AggUser {
		return userAggText(it.Func, argOf, ads)
	}
	switch strings.ToUpper(it.Func) {
	case "COUNT":
		if it.Arg == "*" || it.Arg == "" {
			return strconv.Itoa(len(ads)), nil
		}
		n := 0
		for _, ad := range ads {
			if v := argOf(ad); !v.IsUndefined() && !v.IsError() {
				n++
			}
		}
		return strconv.Itoa(n), nil
	case aggCountDistinct:
		// Keyed on the rendered value, as the server's reducer and the group tuple both are,
		// so all three agree on what "the same value" is. Undefined is not a value.
		seen := map[string]struct{}{}
		for _, ad := range ads {
			if v := argOf(ad); !v.IsUndefined() && !v.IsError() {
				seen[valueDisplay(v)] = struct{}{}
			}
		}
		return strconv.Itoa(len(seen)), nil
	case "SUM", "AVG", "MIN", "MAX":
		var sum, min, max float64
		n := 0
		for _, ad := range ads {
			f, ok := numValue(argOf(ad))
			if !ok {
				continue
			}
			if n == 0 || f < min {
				min = f
			}
			if n == 0 || f > max {
				max = f
			}
			sum += f
			n++
		}
		if n == 0 {
			return "", nil // no numeric values
		}
		switch strings.ToUpper(it.Func) {
		case "SUM":
			return trimFloat(sum), nil
		case "AVG":
			return trimFloat(sum / float64(n)), nil
		case "MIN":
			return trimFloat(min), nil
		default:
			return trimFloat(max), nil
		}
	case "MEDIAN", "PERCENTILE", "APPROX_MEDIAN", "APPROX_PERCENTILE", "STDDEV":
		// Client-side, the exact answer stands in for the approximate one.
		var xs []classad.Value
		for _, ad := range ads {
			if v := argOf(ad); v.IsInteger() || v.IsReal() {
				xs = append(xs, v)
			}
		}
		return distributionText(strings.ToUpper(it.Func), it.Param, xs)
	}
	return "", nil
}

// userAggText reduces the registered aggregate name over ads client-side with the server's own
// engine, rendering as the server renders. "" when the reduction fails.
func userAggText(name string, argOf func(*classad.ClassAd) classad.Value, ads []*classad.ClassAd) (string, error) {
	spec := db.AggSpec{Func: db.AggUser, UserFunc: name, Arg: "x"}
	rows := func(yield func([]classad.Value) bool) {
		for _, ad := range ads {
			if !yield([]classad.Value{argOf(ad)}) {
				return
			}
		}
	}
	out, err := db.AggregateValues(rows, []string{"x"}, nil, []db.AggSpec{spec}, nil, []int{0}, nil)
	if err != nil {
		return "", fmt.Errorf("aggregate %s: %w", name, err)
	}
	return out[0].Values[0], nil
}

// isDistributionAgg reports whether fn is MEDIAN, PERCENTILE, their APPROX_ forms or STDDEV.
func isDistributionAgg(fn string) bool {
	switch strings.ToUpper(fn) {
	case "MEDIAN", "PERCENTILE", "APPROX_MEDIAN", "APPROX_PERCENTILE", "STDDEV":
		return true
	}
	return false
}

// distributionText is the client-side MEDIAN/PERCENTILE/STDDEV over xs (integers and reals),
// computed and rendered as the server computes and renders them: db.ReduceValues runs the server's
// own reduction over the values, so an integer stays an integer and a rank is the server's rank.
// "" for no number (STDDEV: fewer than two), as the other client-side reductions say "no value";
// a reduction that fails is an error, never an empty cell.
//
// The selector is the BUILT-IN's, never aggFunc's: fn reaches here only when no site aggregate of
// its name is registered, and the approximate forms are answered as the exact PERCENTILE, whose
// name a registered aggregate may hold.
func distributionText(fn string, p float64, xs []classad.Value) (string, error) {
	var f dbrpc.AggFunc
	switch fn {
	case "MEDIAN":
		f = dbrpc.AggMedian
	case "PERCENTILE":
		f = dbrpc.AggPercentile
	case "STDDEV":
		f = dbrpc.AggStddev
	case "APPROX_MEDIAN": // the exact answer stands in, at the rank the sketch answers
		f, p = dbrpc.AggPercentile, 0.5
	case "APPROX_PERCENTILE":
		f = dbrpc.AggPercentile
	default:
		return "", fmt.Errorf("%s is not a distribution aggregate", fn)
	}
	spec := dbrpc.AggSpec{Func: f, Arg: "x", Param: p}
	rows := func(yield func([]classad.Value) bool) {
		for _, x := range xs {
			if !yield([]classad.Value{x}) {
				return
			}
		}
	}
	out, err := db.AggregateValues(rows, []string{"x"}, nil, []db.AggSpec{spec}, nil, []int{0}, nil)
	if err != nil {
		return "", fmt.Errorf("%s: %w", fn, err)
	}
	if out[0].TypedValues[0].IsUndefined() {
		return "", nil
	}
	return out[0].Values[0], nil
}

// numValue extracts a float from an integer/real ClassAd value.
func numValue(v classad.Value) (float64, bool) {
	if v.IsInteger() {
		i, _ := v.IntValue()
		return float64(i), true
	}
	if v.IsReal() {
		r, _ := v.RealValue()
		return r, true
	}
	return 0, false
}

// parseAsOf parses a point-in-time instant for FOR SYSTEM_TIME AS OF: RFC3339, a
// "2006-01-02 15:04:05" datetime (interpreted in local time), a bare "2006-01-02"
// date, or a relative look-back like "-1h" / "-30m" (subtracted from now).
func parseAsOf(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, fmt.Errorf("empty AS OF timestamp")
	}
	if s[0] == '-' || s[0] == '+' {
		d, err := time.ParseDuration(s)
		if err != nil {
			return time.Time{}, fmt.Errorf("AS OF %q: bad relative duration: %w", s, err)
		}
		return time.Now().Add(d), nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"} {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("AS OF %q: not a recognized timestamp (use RFC3339, \"2006-01-02 15:04:05\", or a relative \"-1h\")", s)
}

// aggFunc maps a SQL aggregate name to the dbrpc function code.
func aggFunc(name string) dbrpc.AggFunc {
	// A site aggregate registered under a distribution aggregate's name keeps that name: it was
	// there before the built-in, and a query naming it means it (see db.RegisterAggregate).
	if isDistributionAgg(name) && isUserAggName(name) {
		return db.AggUser
	}
	switch name {
	case "SUM":
		return dbrpc.AggSum
	case "AVG":
		return dbrpc.AggAvg
	case "MIN":
		return dbrpc.AggMin
	case "MAX":
		return dbrpc.AggMax
	case aggCountDistinct:
		return dbrpc.AggCountDistinct
	case "COUNT":
		return dbrpc.AggCount
	case "MEDIAN":
		return dbrpc.AggMedian
	case "PERCENTILE":
		return dbrpc.AggPercentile
	case "APPROX_MEDIAN":
		return dbrpc.AggApproxMedian
	case "APPROX_PERCENTILE":
		return dbrpc.AggApproxPercentile
	case "STDDEV":
		return dbrpc.AggStddev
	}
	// A name the site installed. It has to be checked AFTER the built-ins, which may not be
	// shadowed, and before the fallback below -- an aggregate mapped to the wrong selector is
	// answered successfully and wrongly, which is the one outcome worth any amount of care.
	if isUserAggName(name) {
		return db.AggUser
	}
	// Nothing else reaches here: isAggName gates what the parser will accept as an aggregate
	// call, and every name it accepts is handled above.
	return dbrpc.AggCount
}

// applyLimit returns the first limit ads (0 = all).
func applyLimit(ads []*classad.ClassAd, limit int) []*classad.ClassAd {
	if limit > 0 && len(ads) > limit {
		return ads[:limit]
	}
	return ads
}

// dedupeAds returns ads with duplicate whole-ad values removed (SELECT DISTINCT *),
// preserving first-seen order.
func dedupeAds(ads []*classad.ClassAd) []*classad.ClassAd {
	seen := make(map[string]struct{}, len(ads))
	out := ads[:0:0]
	for _, ad := range ads {
		k := ad.StringWithPrivate()
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, ad)
	}
	return out
}

// sortAds sorts ads by the ORDER BY terms (which must be plain columns for a
// non-aggregate query). Undefined/error values sort after concrete values.
func sortAds(ads []*classad.ClassAd, terms []OrderTerm) error {
	for _, t := range terms {
		if t.Item.IsAggregate() {
			return fmt.Errorf("cannot ORDER BY the aggregate %s in a non-aggregate query", t.Item.Header())
		}
	}
	sort.SliceStable(ads, func(i, j int) bool {
		for _, t := range terms {
			c := compareValues(ads[i].EvaluateAttr(t.Item.Col), ads[j].EvaluateAttr(t.Item.Col))
			if c != 0 {
				if t.Desc {
					return c > 0
				}
				return c < 0
			}
		}
		return false
	})
	return nil
}

// sortRows sorts an aggregate result's rows by the ORDER BY terms, each of which
// must reference an output column (a group column or an aggregate).
func sortRows(res *Result, terms []OrderTerm) error {
	idxs := make([]int, len(terms))
	for k, t := range terms {
		idx := columnIndex(res.Columns, t.Item.Header())
		if idx < 0 {
			return fmt.Errorf("ORDER BY %s is not a selected column", t.Item.Header())
		}
		idxs[k] = idx
	}
	// Sorted as a permutation rather than in place, because the rows are not the only
	// thing in row order: a result that carries projected ads or matched ads carries one
	// PER ROW, and a sort that moved only the rows would hand the ad-shaped formats and
	// the cursor another row's values under this row's columns -- a wrong answer that no
	// column count or length check would catch.
	order := make([]int, len(res.Rows))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := res.Rows[order[i]], res.Rows[order[j]]
		for k, t := range terms {
			c := compareCells(a[idxs[k]], b[idxs[k]])
			if c != 0 {
				if t.Desc {
					return c > 0
				}
				return c < 0
			}
		}
		return false
	})
	rows := make([][]string, len(order))
	for i, from := range order {
		rows[i] = res.Rows[from]
	}
	res.Rows = rows
	res.Projected = permuteAds(res.Projected, order)
	res.Ads = permuteAds(res.Ads, order)
	return nil
}

// permuteAds reorders a per-row ad slice to match a sorted row order, leaving a slice that
// is not per-row -- a nil one, or one of another length -- alone.
func permuteAds(ads []*classad.ClassAd, order []int) []*classad.ClassAd {
	if len(ads) != len(order) {
		return ads
	}
	out := make([]*classad.ClassAd, len(order))
	for i, from := range order {
		out[i] = ads[from]
	}
	return out
}

func columnIndex(cols []string, name string) int {
	for i, c := range cols {
		if strings.EqualFold(c, name) {
			return i
		}
	}
	return -1
}

// compareValues orders two ClassAd values: numbers before strings before other
// (undefined/error/bool), then by natural order within a kind.
func compareValues(a, b classad.Value) int {
	ra, rb := valueRank(a), valueRank(b)
	if ra != rb {
		return sign(ra - rb)
	}
	switch ra {
	case rankNumber:
		// Two INTEGERS compare as integers. Past 2^53 an int64 has no exact float64, so
		// comparing the floats reports two different job ids equal -- the same rounding
		// compareCells had, at the other site that orders rows. Anything else compares as
		// floats, which is what a mixed int/real column means by order anyway.
		if ia, aok := intOf(a); aok {
			if ib, bok := intOf(b); bok {
				switch {
				case ia < ib:
					return -1
				case ia > ib:
					return 1
				default:
					return 0
				}
			}
		}
		fa, _ := numOf(a)
		fb, _ := numOf(b)
		switch {
		case fa < fb:
			return -1
		case fa > fb:
			return 1
		default:
			return 0
		}
	case rankString:
		sa, _ := a.StringValue()
		sb, _ := b.StringValue()
		return strings.Compare(sa, sb)
	default:
		return 0
	}
}

const (
	rankNumber = 0
	rankString = 1
	rankOther  = 2
)

func valueRank(v classad.Value) int {
	switch {
	case v.IsNumber():
		return rankNumber
	case v.IsString():
		return rankString
	default:
		return rankOther
	}
}

// intOf reports an INTEGER value exactly, for the comparisons where a float64 would lose
// digits. A real is not accepted even when integral: 2.0 and 2 are different ClassAd values
// and the float path already orders them together.
func intOf(v classad.Value) (int64, bool) {
	if !v.IsInteger() {
		return 0, false
	}
	i, err := v.IntValue()
	return i, err == nil
}

func numOf(v classad.Value) (float64, bool) {
	if v.IsInteger() {
		i, _ := v.IntValue()
		return float64(i), true
	}
	if v.IsReal() {
		r, _ := v.RealValue()
		return r, true
	}
	return 0, false
}

// isIntText reports whether s has the shape ParseInt accepts in base 10: an optional sign and
// then digits, nothing else.
//
// It exists to keep ParseInt off the strings that cannot be integers, because a FAILED ParseInt
// allocates -- a NumError and a copy of the string, two allocations it builds only to have the
// error thrown away. compareCells runs inside a sort, so on a column of owners that was two
// allocations per comparison and O(n log n) of them per ORDER BY.
//
// A value that passes this and still fails ParseInt -- an integer too large for int64 -- costs
// the allocation it always did and falls through to the float path, as before.
func isIntText(s string) bool {
	i := 0
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		i = 1
	}
	if i == len(s) {
		return false
	}
	for ; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// compareCells orders two rendered cells: numerically when both parse as numbers, else
// lexically.
//
// TWO INTEGERS COMPARE AS INTEGERS, and that is not a refinement. Past 2^53 an int64 has no
// exact float64, so comparing the floats reported two DIFFERENT job ids equal -- which this
// does not only order by: sameOrderKey asks it whether two rows tie, so RANK and DENSE_RANK
// handed distinct values the same rank. A wrong number, not a reordering of equals.
//
// It is the same rule db.topKWorse follows for the same reason, so a ranking computed here and
// one pushed to the server agree about which rows are tied.
func compareCells(a, b string) int {
	if isIntText(a) && isIntText(b) {
		if ia, ea := strconv.ParseInt(a, 10, 64); ea == nil {
			if ib, eb := strconv.ParseInt(b, 10, 64); eb == nil {
				switch {
				case ia < ib:
					return -1
				case ia > ib:
					return 1
				default:
					return 0
				}
			}
		}
	}
	fa, ea := strconv.ParseFloat(a, 64)
	fb, eb := strconv.ParseFloat(b, 64)
	if ea == nil && eb == nil {
		switch {
		case fa < fb:
			return -1
		case fa > fb:
			return 1
		default:
			return 0
		}
	}
	return strings.Compare(a, b)
}

func sign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	default:
		return 0
	}
}

// starColumns computes the column set for SELECT *: the key attribute first,
// then the sorted union of every other attribute across the result set.
func (e *Executor) starColumns(ads []*classad.ClassAd) []string {
	seen := map[string]bool{}
	var others []string
	for _, ad := range ads {
		for _, name := range ad.GetAttributes() {
			if strings.EqualFold(name, e.keyAttr) || seen[name] {
				continue
			}
			seen[name] = true
			others = append(others, name)
		}
	}
	sort.Strings(others)
	return append([]string{e.keyAttr}, others...)
}

func (e *Executor) execInsert(st *Statement) (*Result, error) {
	// INSERT ... SELECT is a different operation from INSERT ... VALUES and runs entirely
	// on the server; see repl/insertselect.go.
	if st.Source != nil {
		return e.execInsertSelect(st)
	}
	// Build the ad text and resolve the key.
	var sb strings.Builder
	key := ""
	haveKeyAttr := false
	for i, col := range st.Columns {
		val := st.Values[i]
		if strings.EqualFold(col, e.keyAttr) {
			key = keyFromLiteral(val)
			haveKeyAttr = true
		}
		fmt.Fprintf(&sb, "%s = %s\n", col, val)
	}
	if !haveKeyAttr {
		key = e.genKey()
		lit, ok := quoteClassAdOld(key)
		if !ok {
			return nil, fmt.Errorf("INSERT: generated key %q cannot be written in old-ClassAd format", key)
		}
		fmt.Fprintf(&sb, "%s = %s\n", e.keyAttr, lit)
	}
	if key == "" {
		return nil, fmt.Errorf("INSERT: empty primary key")
	}

	if err := e.commit(st.Table, []WriteOp{{Kind: WNewClassAd, Key: key, Value: sb.String()}}); err != nil {
		return nil, err
	}
	return &Result{Affected: 1, Note: "INSERT 1 (key " + key + ")"}, nil
}

func (e *Executor) execUpdate(st *Statement) (*Result, error) {
	for _, a := range st.Assignments {
		if strings.EqualFold(a.Col, e.keyAttr) {
			return nil, fmt.Errorf("cannot UPDATE the key attribute %q", e.keyAttr)
		}
	}
	keys, err := e.matchedKeys(st.Table, st.Where)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return &Result{Affected: 0, Note: "UPDATE 0"}, nil
	}

	var ops []WriteOp
	for _, key := range keys {
		for _, a := range st.Assignments {
			ops = append(ops, WriteOp{Kind: WSetAttribute, Key: key, Name: a.Col, Value: a.Expr})
		}
	}
	if err := e.commit(st.Table, ops); err != nil {
		return nil, fmt.Errorf("updating: %w", err)
	}
	return &Result{Affected: len(keys), Note: fmt.Sprintf("UPDATE %d", len(keys))}, nil
}

func (e *Executor) execDelete(st *Statement) (*Result, error) {
	// Prefer the server-side bulk delete: the store addresses each matching row by its real
	// storage key, so DELETE works regardless of whether the row carries a "Key" attribute.
	// The client-side path (matchedKeys) reads a "Key" attribute off each matched ad, which
	// rows written before key-stamping -- and Owner/User records -- do not have, so
	// `DELETE FROM jobs WHERE MyType =?= "Owner"` failed to address them. It also avoids
	// round-tripping every matched ad just to delete it.
	//
	// Not inside a transaction, though: the bulk op commits on its own (it carries no
	// transaction id), so taking it there would apply the delete immediately and let a
	// later ROLLBACK silently fail to undo it. Staging keys is slower but is the only
	// path the transaction can discard.
	if e.applyBatch == nil && !e.txActive {
		n, err := e.c.DeleteWhereTable(e.opCtx(), st.Table, constraint(st.Where))
		if err != nil {
			return nil, fmt.Errorf("deleting: %w", err)
		}
		return &Result{Affected: n, Note: fmt.Sprintf("DELETE %d", n)}, nil
	}
	// Batch/embedded mode, or an open transaction: resolve keys and stage a destroy per row.
	keys, err := e.matchedKeys(st.Table, st.Where)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return &Result{Affected: 0, Note: "DELETE 0"}, nil
	}
	ops := make([]WriteOp, 0, len(keys))
	for _, key := range keys {
		ops = append(ops, WriteOp{Kind: WDestroyClassAd, Key: key})
	}
	if err := e.commit(st.Table, ops); err != nil {
		return nil, fmt.Errorf("deleting: %w", err)
	}
	return &Result{Affected: len(keys), Note: fmt.Sprintf("DELETE %d", len(keys))}, nil
}

// matchedKeys returns the real storage keys of every row matching where, resolved server-side
// (dbrpc QueryKeys) rather than read from a self-reported key attribute on each ad. This is what
// lets UPDATE/DELETE address rows that carry no "Key" attribute -- crufty Owner/User records, or
// rows written before key-stamping -- which the old attribute-recovery path could not target. It
// also avoids fetching every matching ad just to read one attribute.
func (e *Executor) matchedKeys(table, where string) ([]string, error) {
	// Inside a transaction, match through it: an UPDATE or DELETE must be able to address
	// a row the same transaction created, which the committed-state op cannot see.
	if e.txReads(table) {
		return e.tx.KeysWhere(e.opCtx(), constraint(where))
	}
	return e.c.QueryKeysTable(e.opCtx(), table, constraint(where)) // UPDATE/DELETE act on every matching row
}

// --- value helpers ---

// valueDisplay renders a Value for tabular output.
func valueDisplay(v classad.Value) string {
	switch {
	case v.IsUndefined():
		return "undefined"
	case v.IsError():
		return "error"
	case v.IsBool():
		b, _ := v.BoolValue()
		return strconv.FormatBool(b)
	case v.IsString():
		s, _ := v.StringValue()
		return s
	case v.IsInteger():
		i, _ := v.IntValue()
		return strconv.FormatInt(i, 10)
	case v.IsReal():
		r, _ := v.RealValue()
		return trimFloat(r)
	default:
		return v.String()
	}
}

// CellValue reads a display cell back into the value behind it, for a cell whose typed
// value was not kept anywhere else. The order matches valueDisplay, so a round trip is
// exact for every kind except a string whose text spells a number or a bool -- those two
// are indistinguishable from the number and the bool once rendered, which is why every
// caller that can reach the evaluated value uses that instead and this is the last resort.
//
// It is one function rather than one per reader because the readers have to agree: the C
// API types a cell from this where no value survives, and the aggregate projection reads an
// aggregate's output cell with it, and a second copy of the rule would be a second answer
// to "is this a number" for the same text.
func CellValue(s string) classad.Value {
	switch s {
	case "undefined":
		return classad.NewUndefinedValue()
	case "error":
		return classad.NewErrorValue()
	case "true":
		return classad.NewBoolValue(true)
	case "false":
		return classad.NewBoolValue(false)
	}
	// Integers before reals: ParseFloat accepts "3" and would widen it to 3.0.
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return classad.NewIntValue(n)
	}
	// Reject the forms ParseFloat accepts but ClassAd never renders ("inf", "NaN",
	// "0x1p-2"), so a string spelled that way survives as a string.
	if isPlainNumber(s) {
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return classad.NewRealValue(f)
		}
	}
	return classad.NewStringValue(s)
}

// isPlainNumber reports whether s is decimal digits with at most one leading sign, one
// decimal point, and an optional decimal exponent.
func isPlainNumber(s string) bool {
	if s == "" {
		return false
	}
	body := strings.TrimPrefix(strings.TrimPrefix(s, "-"), "+")
	if body == "" {
		return false
	}
	mantissa, exponent, hasExp := body, "", false
	if i := strings.IndexAny(body, "eE"); i >= 0 {
		mantissa, exponent, hasExp = body[:i], body[i+1:], true
	}
	if !isDecimal(mantissa, true) {
		return false
	}
	if hasExp {
		exponent = strings.TrimPrefix(strings.TrimPrefix(exponent, "-"), "+")
		return isDecimal(exponent, false)
	}
	return true
}

// isDecimal reports whether s is digits, optionally with a single '.' when allowPoint.
func isDecimal(s string, allowPoint bool) bool {
	digits, points := 0, 0
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9':
			digits++
		case c == '.' && allowPoint:
			points++
			if points > 1 {
				return false
			}
		default:
			return false
		}
	}
	return digits > 0
}

// insertValue stores an evaluated value in a projected ad under name, keeping its type:
// an integer stays an integer, so JSON carries 6 rather than "6" and a loader on the far
// side needs no guess. It is the typed counterpart of valueDisplay and follows the same
// case order, so the two never disagree about which kind a value is.
//
// UNDEFINED and ERROR keep their attribute -- the query named that column, and dropping it
// would hand back a different column set than the one asked for -- holding the ClassAd
// keyword for each. In the ClassAd formats those read as `undefined` and `error`; in JSON
// as null and as the error expression.
func insertValue(ad *classad.ClassAd, name string, v classad.Value) {
	switch {
	case v.IsBool():
		b, _ := v.BoolValue()
		ad.InsertAttrBool(name, b)
	case v.IsString():
		s, _ := v.StringValue()
		ad.InsertAttrString(name, s)
	case v.IsInteger():
		i, _ := v.IntValue()
		ad.InsertAttr(name, i)
	case v.IsReal():
		r, _ := v.RealValue()
		ad.InsertAttrFloat(name, r)
	case v.IsClassAd():
		nested, err := v.ClassAdValue()
		if err != nil {
			insertLiteral(ad, name, "error")
			return
		}
		ad.InsertAttrClassAd(name, nested)
	default:
		// Lists, undefined and error. The reference unparser names all three, and one
		// parse of that text covers them without a case per shape; a value it cannot
		// name has no faithful ad form, so it reaches the reader as ERROR rather than
		// as text pretending to be a value.
		lit, ok := v.Unparse()
		if !ok {
			lit = "error"
		}
		insertLiteral(ad, name, lit)
	}
}

// insertLiteral inserts the attribute named by a ClassAd literal, falling back to ERROR for
// text that does not parse -- an unnameable value must not become a silent omission.
func insertLiteral(ad *classad.ClassAd, name, lit string) {
	ex, err := classad.ParseExpr(lit)
	if err != nil {
		if ex, err = classad.ParseExpr("error"); err != nil {
			return
		}
	}
	ad.InsertExpr(name, ex)
}

// keyString renders a key Value as the db key string.
func keyString(v classad.Value) string {
	if v.IsString() {
		s, _ := v.StringValue()
		return s
	}
	return valueDisplay(v)
}

// keyFromLiteral extracts the db key from a ClassAd literal value expression (as
// produced by the parser): a quoted string yields its content, anything else its
// literal text.
func keyFromLiteral(lit string) string {
	lit = strings.TrimSpace(lit)
	if len(lit) >= 2 && lit[0] == '"' && lit[len(lit)-1] == '"' {
		// INSERT values are quoted for old-ClassAd text (quoteClassAdOld), so the key is
		// recovered with the matching inverse -- unquoteClassAd would eat backslashes the
		// value legitimately contains.
		return unquoteClassAdOld(lit)
	}
	return lit
}

func unquoteClassAd(lit string) string {
	inner := lit[1 : len(lit)-1]
	var sb strings.Builder
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\\' && i+1 < len(inner) {
			i++
			switch inner[i] {
			case 'n':
				sb.WriteByte('\n')
			case 't':
				sb.WriteByte('\t')
			default:
				sb.WriteByte(inner[i])
			}
			continue
		}
		sb.WriteByte(inner[i])
	}
	return sb.String()
}

// trimFloat formats a float without a trailing ".0" for whole numbers.
func trimFloat(f float64) string {
	s := strconv.FormatFloat(f, 'g', -1, 64)
	return s
}

// bucketExprNumber evaluates a time_bucket expression over one ad, as a number.
func bucketExprNumber(src string, ad *classad.ClassAd) (float64, bool) {
	ex, err := classad.ParseExpr(src)
	if err != nil {
		return 0, false
	}
	f, err := ex.Eval(ad).NumberValue()
	return f, err == nil
}
