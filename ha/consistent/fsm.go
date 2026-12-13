package consistent

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/PelicanPlatform/classad/db"
	"github.com/hashicorp/raft"

	"github.com/htcondor/htcondordb/internal/markerfile"
)

// FSM is the raft finite state machine: it applies committed mutation batches to a local
// ClassAd catalog (every table), so all replicas converge on identical multi-table state.
// A batch may touch several tables; the FSM groups its ops by table and applies each
// table's ops in that table's own transaction (deterministically on every replica).
//
// Beside the catalog the FSM holds one record of its own: the cluster's table-ACL finalization
// (FinalRecord). No batch op can write it. Only applying a Finalize entry, or restoring an FSM
// snapshot that carries it, sets it; it travels in the snapshots this FSM produces, and is kept in
// a file of its own under the raft data directory so a restarted node has it before raft replays
// its log. At start-up the file is checked against the raft log (checkRecord).
type FSM struct {
	cat          *db.Catalog
	defaultTable string // table an op with an empty Table name targets
	acl          aclHooks
	log          *slog.Logger

	mu     sync.Mutex
	record *FinalRecord
	// recordFile keeps record; zero (no directory) keeps it in memory only.
	recordFile markerfile.File

	// applied is the highest log index whose command the FSM holds; caughtUp is set once it
	// reaches replayTo, the last command in the raft log at start-up, and onCaughtUp is called then.
	applied    atomic.Uint64
	replayTo   uint64
	caughtUp   atomic.Bool
	onCaughtUp func()
}

// FinalRecord is the cluster's table-ACL finalization, as the FSM applied it.
type FinalRecord struct {
	// Index is the raft log index of the Finalize entry; Nonce is the nonce it carried.
	Index uint64 `json:"index"`
	Nonce string `json:"nonce"`
}

// aclHooks tie the FSM to the daemon's table ACLs (CoordinatorConfig).
type aclHooks struct {
	// table is the table only Finalize entries and ACL batches (Batch.ACL) may change; key and
	// meta are the informational meta row a Finalize entry writes there.
	table, key string
	meta       func(nonce string) *classad.ClassAd
	// finalized is called after a Finalize entry applied; tableApplied after a batch changed a
	// table; beforeRestore and afterRestore around a snapshot restore.
	finalized     func(nonce string)
	tableApplied  func(table string)
	beforeRestore func()
	afterRestore  func()
}

// recordFileName is the FSM's finalization record under the raft data directory.
const recordFileName = "acl_finalized.json"

// NewFSM builds an FSM over cat. defaultTable is where table-unqualified ops apply
// (pre-multi-table log entries and single-table batches). The FSM is the catalog's sole
// writer in consistent mode.
func NewFSM(cat *db.Catalog, defaultTable string) *FSM {
	f := &FSM{cat: cat, defaultTable: defaultTable, log: slog.Default()}
	f.caughtUp.Store(true)
	return f
}

// newFSMFor builds the FSM a coordinator with cfg runs, loading its finalization record.
func newFSMFor(cfg CoordinatorConfig, log *slog.Logger) (*FSM, error) {
	f := NewFSM(cfg.Catalog, cfg.DefaultTable)
	f.log = log
	f.acl = aclHooks{table: cfg.FinalizeTable, key: cfg.FinalizeKey, meta: cfg.FinalizeMeta,
		finalized: cfg.OnFinalize, tableApplied: cfg.OnTableApplied,
		beforeRestore: cfg.BeforeRestore, afterRestore: cfg.AfterRestore}
	if cfg.DataDir != "" {
		f.recordFile = markerfile.File{Dir: cfg.DataDir, Name: recordFileName}
		b, problem := f.recordFile.Load()
		if problem != "" {
			return nil, fmt.Errorf("consistent: %s", problem)
		}
		if b != nil {
			var r FinalRecord
			if err := json.Unmarshal(b, &r); err != nil || r.Nonce == "" {
				return nil, fmt.Errorf("consistent: %s does not hold a finalization record", recordFileName)
			}
			f.record = &r
		}
	}
	return f, nil
}

// FinalRecord returns the cluster's table-ACL finalization as this FSM applied it.
func (f *FSM) FinalRecord() (FinalRecord, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.record == nil {
		return FinalRecord{}, false
	}
	return *f.record, true
}

// setRecord replaces the finalization record, in memory and in its file.
func (f *FSM) setRecord(r *FinalRecord) error {
	f.mu.Lock()
	f.record = r
	f.mu.Unlock()
	if f.recordFile.Dir == "" {
		return nil
	}
	if r == nil {
		return f.recordFile.Remove()
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return f.recordFile.Store(b)
}

// Apply applies one committed log entry. The returned value becomes the
// ApplyFuture.Response on the leader (an error on failure, nil on success).
func (f *FSM) Apply(l *raft.Log) interface{} {
	if l.Type != raft.LogCommand {
		return nil
	}
	defer f.noteApplied(l.Index)
	batch, err := DecodeBatch(l.Data)
	if err != nil {
		return err
	}
	return f.applyBatch(batch, l.Index)
}

// awaitReplay makes CaughtUp false until the FSM holds the command at index (none when 0), then
// calls onCaughtUp. It is set before raft starts.
func (f *FSM) awaitReplay(index uint64, onCaughtUp func()) {
	f.replayTo, f.onCaughtUp = index, onCaughtUp
	f.caughtUp.Store(false)
	f.noteApplied(0)
}

// noteApplied records that the FSM holds every command through index.
func (f *FSM) noteApplied(index uint64) {
	for {
		cur := f.applied.Load()
		if index <= cur || f.applied.CompareAndSwap(cur, index) {
			break
		}
	}
	if f.applied.Load() < f.replayTo || !f.caughtUp.CompareAndSwap(false, true) {
		return
	}
	if f.replayTo > 0 {
		f.log.Info("consistent: the raft log written before this start has been applied", "index", f.replayTo)
	}
	if f.onCaughtUp != nil {
		f.onCaughtUp()
	}
}

// CaughtUp reports whether the FSM holds every command the raft log held at start-up.
func (f *FSM) CaughtUp() bool { return f.caughtUp.Load() }

// lastCommandIndex is the index of the last command entry in logs; 0 when it holds none.
func lastCommandIndex(logs raft.LogStore) (uint64, error) {
	first, err := logs.FirstIndex()
	if err != nil {
		return 0, fmt.Errorf("consistent: reading the raft log: %w", err)
	}
	last, err := logs.LastIndex()
	if err != nil {
		return 0, fmt.Errorf("consistent: reading the raft log: %w", err)
	}
	for i := last; i >= first && i != 0; i-- {
		var l raft.Log
		if err := logs.GetLog(i, &l); err != nil {
			return 0, fmt.Errorf("consistent: reading raft log entry %d: %w", i, err)
		}
		if l.Type == raft.LogCommand {
			return i, nil
		}
	}
	return 0, nil
}

// applyBatch applies a batch, grouping ops by table (each table's ops in one transaction).
// Order within a table is preserved; a batch that touches only one table is one atomic
// transaction, as before.
//
// A Finalize entry finalizes table ACLs once: when the FSM already holds its record the entry
// changes nothing, so a second one -- proposed by a leader that had not yet applied the first --
// cannot empty the table again. An op on the ACL table from a batch that is not an ACL batch is
// skipped on every member that runs this code, and the batch's other ops apply.
func (f *FSM) applyBatch(b *Batch, index uint64) error {
	if b.Finalize != "" {
		return f.applyFinalize(b.Finalize, index)
	}
	byTable := map[string][]Op{}
	var order []string
	for _, op := range b.Ops {
		t := op.Table
		if t == "" {
			t = f.defaultTable
		}
		if f.acl.table != "" && strings.EqualFold(t, f.acl.table) && !b.ACL {
			f.log.Warn("consistent: skipping a write to the table-ACL table that did not come from an ACL statement",
				"table", t, "key", op.Key, "index", index)
			continue
		}
		if _, seen := byTable[t]; !seen {
			order = append(order, t)
		}
		byTable[t] = append(byTable[t], op)
	}
	for _, t := range order {
		d, err := f.cat.EnsureTable(t)
		if err != nil {
			return fmt.Errorf("consistent: ensuring table %q: %w", t, err)
		}
		if err := applyOps(d, byTable[t]); err != nil {
			return err
		}
		if f.acl.tableApplied != nil {
			f.acl.tableApplied(t)
		}
	}
	return nil
}

// applyFinalize applies a Finalize entry: empties the ACL table -- no row written before
// finalization is a rule -- writes its meta row, and records the finalization.
func (f *FSM) applyFinalize(nonce string, index uint64) error {
	if _, done := f.FinalRecord(); done {
		return nil
	}
	if f.acl.table == "" || f.acl.meta == nil {
		return fmt.Errorf("consistent: a finalize entry, and no table to finalize")
	}
	d, err := f.cat.EnsureTable(f.acl.table)
	if err != nil {
		return fmt.Errorf("consistent: ensuring table %q: %w", f.acl.table, err)
	}
	tx := d.Begin()
	for _, k := range d.Keys() {
		tx.DestroyClassAd(k)
	}
	tx.NewClassAd(f.acl.key, f.acl.meta(nonce))
	if err := tx.Commit(); err != nil {
		return err
	}
	if err := f.setRecord(&FinalRecord{Index: index, Nonce: nonce}); err != nil {
		return fmt.Errorf("consistent: recording the finalization: %w", err)
	}
	if f.acl.finalized != nil {
		f.acl.finalized(nonce)
	}
	return nil
}

// applyOps applies one table's ops in a single transaction.
func applyOps(d *db.DB, ops []Op) error {
	tx := d.Begin()
	for _, op := range ops {
		switch op.Kind {
		case OpNewClassAd:
			ad, err := op.ad()
			if err != nil {
				tx.Abort()
				return fmt.Errorf("consistent: apply NewClassAd %s: %w", op.Key, err)
			}
			tx.NewClassAd(op.Key, ad)
		case OpDestroyClassAd:
			tx.DestroyClassAd(op.Key)
		case OpSetAttribute:
			if err := tx.SetAttribute(op.Key, op.Name, op.Value); err != nil {
				tx.Abort()
				return fmt.Errorf("consistent: apply SetAttribute %s.%s: %w", op.Key, op.Name, err)
			}
		case OpDeleteAttribute:
			tx.DeleteAttribute(op.Key, op.Name)
		default:
			tx.Abort()
			return fmt.Errorf("consistent: unknown op kind %d", op.Kind)
		}
	}
	return tx.Commit()
}

// ad is an OpNewClassAd's ad: its wire record when it carries one, else its old-ClassAd text.
func (op Op) ad() (*classad.ClassAd, error) {
	if len(op.Wire) > 0 {
		a, err := wire.DecodeInline(op.Wire)
		if err != nil {
			return nil, fmt.Errorf("decoding wire record: %w", err)
		}
		return classad.FromAST(a), nil
	}
	return classad.ParseOld(op.Value)
}

// snapshotMagic opens an FSM snapshot that carries a FinalRecord, ahead of the catalog's own
// snapshot. A snapshot without it is the catalog's alone, as every build before finalization
// wrote and reads; one with it is written only after finalization, when every member reads it.
const snapshotMagic = "\x00HTCONDORDB-FSM\x01"

// Snapshot captures the whole catalog (every table) for log compaction / catch-up. raft
// calls this without a concurrent Apply, so the buffered capture is a consistent point in
// time; Persist (which may run concurrently with later Applies) just writes the buffer.
// The capture reuses the catalog's own multi-table, encryption-aware snapshot format --
// so an encrypted node's raft snapshots are encrypted at rest too (a peer restores it via
// the shared pool keys, exactly like a backup). After finalization it is preceded by the FSM's
// finalization record (snapshotMagic).
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	var buf bytes.Buffer
	if r, ok := f.FinalRecord(); ok {
		hdr, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		buf.WriteString(snapshotMagic)
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(hdr)))
		buf.Write(hdr)
	}
	if err := f.cat.Snapshot(&buf); err != nil {
		return nil, fmt.Errorf("consistent: capturing snapshot: %w", err)
	}
	return &fsmSnapshot{data: buf.Bytes()}, nil
}

// Restore replaces the whole catalog from a snapshot (each table truncated + reloaded), and the
// FSM's finalization record with the snapshot's (none, when it carries none). The daemon's
// table ACLs are told before and after, so nothing is read under a half-restored state.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	if f.acl.beforeRestore != nil {
		f.acl.beforeRestore()
	}
	if f.acl.afterRestore != nil {
		defer f.acl.afterRestore()
	}
	br := bufio.NewReader(rc)
	var record *FinalRecord
	if head, err := br.Peek(len(snapshotMagic)); err == nil && string(head) == snapshotMagic {
		_, _ = br.Discard(len(snapshotMagic))
		var n uint32
		if err := binary.Read(br, binary.BigEndian, &n); err != nil || n > 1<<16 {
			return fmt.Errorf("consistent: restoring snapshot: a bad finalization record")
		}
		hdr := make([]byte, n)
		if _, err := io.ReadFull(br, hdr); err != nil {
			return fmt.Errorf("consistent: restoring snapshot: %w", err)
		}
		var r FinalRecord
		if err := json.Unmarshal(hdr, &r); err != nil || r.Nonce == "" {
			return fmt.Errorf("consistent: restoring snapshot: a bad finalization record")
		}
		record = &r
	}
	if err := f.cat.Restore(br); err != nil {
		return fmt.Errorf("consistent: restoring snapshot: %w", err)
	}
	if err := f.setRecord(record); err != nil {
		return fmt.Errorf("consistent: restoring snapshot: %w", err)
	}
	return nil
}

// fsmSnapshot is a point-in-time capture (a serialized catalog snapshot) that raft
// persists asynchronously.
type fsmSnapshot struct {
	data []byte
}

// Persist writes the captured snapshot bytes to sink.
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.data); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

// Release is a no-op: the snapshot holds only an in-memory copy.
func (s *fsmSnapshot) Release() {}

// checkRecord drops a finalization record that the raft state does not hold: one past the end of
// the log and the snapshots -- a data directory whose raft state was reset or replaced -- or one
// whose index holds no Finalize entry with its nonce. A record whose entry was compacted into a
// snapshot stays: restoring that snapshot replaces it.
func (f *FSM) checkRecord(logs raft.LogStore, snaps raft.SnapshotStore) error {
	r, ok := f.FinalRecord()
	if !ok {
		return nil
	}
	first, err := logs.FirstIndex()
	if err != nil {
		return fmt.Errorf("consistent: reading the raft log: %w", err)
	}
	last, err := logs.LastIndex()
	if err != nil {
		return fmt.Errorf("consistent: reading the raft log: %w", err)
	}
	var snapIndex uint64
	if metas, err := snaps.List(); err == nil && len(metas) > 0 {
		snapIndex = metas[0].Index
	}
	why := ""
	switch {
	case first != 0 && r.Index >= first && r.Index <= last:
		var l raft.Log
		if err := logs.GetLog(r.Index, &l); err != nil {
			why = fmt.Sprintf("its raft log entry %d cannot be read: %v", r.Index, err)
		} else if b, derr := DecodeBatch(l.Data); l.Type != raft.LogCommand || derr != nil || b.Finalize != r.Nonce {
			why = fmt.Sprintf("raft log entry %d is not its Finalize entry", r.Index)
		}
	case r.Index > snapIndex:
		why = fmt.Sprintf("its index %d is in neither the raft log (%d-%d) nor a snapshot (through %d)", r.Index, first, last, snapIndex)
	}
	if why == "" {
		return nil
	}
	f.log.Warn("consistent: discarding a table-ACL finalization record the raft state does not hold; "+
		"this node takes the cluster's finalization from raft", "file", recordFileName, "reason", why)
	return f.setRecord(nil)
}
