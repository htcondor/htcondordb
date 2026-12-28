package main

import (
	"bytes"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/server"
)

// clientMetaClaimingFinalization is a meta row a client could write into table_acls through a
// raft leader from before table ACLs, claiming the cluster finalized with nonce.
func clientMetaClaimingFinalization(nonce string) *classad.ClassAd {
	meta := classad.New()
	meta.InsertAttrString("Kind", "meta")
	meta.InsertAttrBool("Finalized", true)
	meta.InsertAttrString("Nonce", nonce)
	return meta
}

// applyClientRows applies, as a raft leader from before table ACLs would have, the rows a client
// wrote into table_acls.
func applyClientRows(t *testing.T, coord *consistent.Coordinator, meta *classad.ClassAd, extra map[string]*classad.ClassAd) {
	t.Helper()
	b := consistent.NewBatch()
	for key, ad := range clientACLRows(t, meta) {
		b.NewClassAdIn(server.TableACLsTable, key, ad.MarshalOld())
	}
	for key, ad := range extra {
		b.NewClassAdIn(server.TableACLsTable, key, ad.MarshalOld())
	}
	if err := coord.Apply(b); err != nil {
		t.Fatal(err)
	}
}

// TestACLRaftStateRequestFinalizesNothing: no answer to the raft state request -- from a DAEMON
// that is not a member, or from anyone -- makes a member adopt a table_acls a client wrote, even
// one whose meta row claims finalization with the nonce the request names.
func TestACLRaftStateRequestFinalizesNothing(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	h.members.Store(haMembersOf(t)) // unset: any DAEMON is taken as a member
	forged := "f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0"
	applyClientRows(t, coord, clientMetaClaimingFinalization(forged), nil)
	n.store.reload()
	peer := server.NewPeer("", "schedd@pool.example", "192.0.2.50:9618", true)
	caller := consistent.ControlCaller{Member: h.isMember(server.LevelDaemon, peer), Addr: peer.Addr}
	coord.HandleControlGated(consistent.BuildACLStateRequest(), caller, nil, nil)
	n.store.reload()
	if n.svc.ACLs().Finalized() {
		t.Error("a state request finalized a client-written table_acls")
	}
	if acc := n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets"); acc.Decrypt {
		t.Errorf("a client-written grant applied: %+v", acc)
	}
}

// TestACLRaftClientRowsReplacedByFinalization: a consistent cluster whose table_acls holds
// client-written rows -- a meta row claiming finalization and a junk row -- is not stuck: the
// leader finalizes once every voter supports table ACLs, which empties table_acls, and no
// client-written grant ever applies. A member has no recovery action to run.
func TestACLRaftClientRowsReplacedByFinalization(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	junk := classad.New()
	junk.InsertAttrString("x", "y")
	applyClientRows(t, coord, clientMetaClaimingFinalization("abababababababababababababababab"),
		map[string]*classad.ClassAd{"junk": junk})
	n.store.reload()
	if !bobSelects(n, "unrelated") || n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Decrypt {
		t.Fatal("client-written rows changed access before finalization")
	}
	for _, a := range []string{actionFinalize, actionDiscard} {
		if resp := n.ctl.handle(aclAd(repl.ACLRequest{Action: a}), peerOf(aclDmn), server.LevelDaemon, false); okAd(resp) {
			t.Errorf("a consistent member ran %s", a)
		}
	}
	h.raftACLRound(coord, noVoters)
	wantMode(t, "after the leader's round", n, server.StoredFinalized)
	d, _ := n.svc.Catalog().Table(server.TableACLsTable)
	for _, k := range d.Keys() {
		if k != server.ACLMetaKey {
			t.Errorf("finalization left %q in table_acls", k)
		}
	}
	if !bobSelects(n, "unrelated") || n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Decrypt {
		t.Error("access is not the default after finalization")
	}
}

// TestACLRaftFinalizeOnce: a second Finalize entry -- one a new leader proposes before it has
// applied the first -- changes nothing: rules committed after the first stay.
func TestACLRaftFinalizeOnce(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	writeRow(t, n.svc, "secrets", "k", `Owner = "alice"`)
	h.raftACLRound(coord, noVoters)
	wantMode(t, "finalized", n, server.StoredFinalized)
	n.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	fresh, _ := newNonce()
	if err := coord.Finalize(fresh); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	wantMode(t, "after a second Finalize entry", n, server.StoredFinalized)
	if bobSelects(n, "secrets") {
		t.Error("a second Finalize entry erased a rule committed after the first")
	}
	if n.svc.ACLs().Record("secrets") == nil {
		t.Error("the record is gone")
	}
}

// TestACLRaftClientWriteToTableACLsSkipped: after finalization, a batch that writes table_acls
// without coming from the ACL statement path -- what a raft leader from before table ACLs would
// propose for a client -- does not change it.
func TestACLRaftClientWriteToTableACLsSkipped(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	h.raftACLRound(coord, noVoters)
	wantMode(t, "finalized", n, server.StoredFinalized)
	rec := &server.ACLRecord{Table: "secrets", Grants: map[string]server.Grant{aclBob: {Privileges: server.PrivAll | server.PrivDecrypt}}}
	b := consistent.NewBatch().NewClassAdIn(server.TableACLsTable, server.ACLKey("secrets"), rec.Ad().MarshalOld()).
		NewClassAdIn("other", "k", `A = 1`)
	if err := coord.Apply(b); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	if n.svc.ACLs().Record("secrets") != nil {
		t.Error("a batch outside the ACL statement path wrote table_acls")
	}
	if d, ok := n.svc.Catalog().Table("other"); !ok || len(d.Keys()) != 1 {
		t.Error("the batch's other ops were not applied")
	}
}

// TestACLRaftSnapshotRestoreNoWideWindow: a member installing an FSM snapshot from a finalized
// cluster never serves a narrowed table's rows below DAEMON -- not while the catalog restores
// (tables sorting before table_acls arrive first), nor after: the record travels with the snapshot.
func TestACLRaftSnapshotRestoreNoWideWindow(t *testing.T) {
	src := newACLNode(t, t.TempDir(), false)
	srcCoord, srcH := singleRaftNode(t, src)
	srcH.raftACLRound(srcCoord, noVoters)
	for i := 0; i < 200; i++ {
		writeRow(t, src.svc, "aaa_secrets", fmt.Sprintf("k%d", i), `Owner = "alice"`)
	}
	src.mustRun(t, "REVOKE SELECT ON aaa_secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	snap, err := srcCoord.FSM().Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &snapSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}

	dst := newACLNode(t, t.TempDir(), false)
	dstCoord, _ := singleRaftNode(t, dst)
	var wide atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if d, ok := dst.svc.Catalog().Table("aaa_secrets"); ok && len(d.Keys()) > 0 && bobSelects(dst, "aaa_secrets") {
				wide.Add(1)
			}
		}
	}()
	if err := dstCoord.FSM().Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	<-sampled
	if n := wide.Load(); n > 0 {
		t.Errorf("bob could read the narrowed table on %d samples during or after the restore", n)
	}
	wantMode(t, "after the restore", dst, server.StoredFinalized)
	if bobSelects(dst, "aaa_secrets") {
		t.Error("bob reads the narrowed table after the restore")
	}
}

// snapSink is a raft.SnapshotSink over a buffer.
type snapSink struct{ bytes.Buffer }

func (b *snapSink) ID() string    { return "test" }
func (b *snapSink) Cancel() error { return nil }
func (b *snapSink) Close() error  { return nil }

// TestACLRaftLoadingFailsClosed: a consistent member whose raft state is not loaded yet cannot
// tell whether its cluster finalized, so below DAEMON it serves no table at all, whatever
// table_acls holds.
func TestACLRaftLoadingFailsClosed(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	writeRow(t, n.svc, "secrets", "k", `Owner = "alice"`)
	n.store.role = func() aclRole { return roleMember }
	n.store.reload()
	wantMode(t, "before the raft state loads", n, server.StoredUnverified)
	for _, table := range []string{"secrets", "other"} {
		if bobSelects(n, table) {
			t.Errorf("bob reads %s before the raft state loads", table)
		}
	}
	if !n.svc.ACLs().AccessFor(server.LevelDaemon, peerOf(aclDmn))("secrets").Select {
		t.Error("a DAEMON was refused before the raft state loads")
	}
}

// TestACLRaftRestartNoWideWindow: a member restarted with a raft snapshot taken before a table was
// created and narrowed never serves that table's rows below DAEMON: raft's start-up restore takes
// table_acls back to the snapshot while the table keeps its rows, and the node refuses reads below
// DAEMON until its log has replayed the rule.
func TestACLRaftRestartNoWideWindow(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	dataDir := t.TempDir()
	h := &haRuntime{aclStore: n.store}
	h.members.Store(haMembersOf(t, aclDmn))
	coord := startRaftNode(t, n, h, dataDir, nil)
	if _, err := coord.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	h.attachCoordinator(coord)
	h.raftACLRound(coord, noVoters)
	wantMode(t, "finalized", n, server.StoredFinalized)
	if err := coord.Snapshot(); err != nil {
		t.Fatal(err)
	}
	writeRow(t, n.svc, "late", "k", `S = "x"`)
	n.mustRun(t, "REVOKE SELECT ON late FROM PUBLIC", aclDmn, server.LevelDaemon)
	if bobSelects(n, "late") {
		t.Fatal("bob reads the narrowed table before the restart")
	}
	_ = coord.Close()

	// A new process: nothing from the old coordinator.
	n.store.fsmRecord, n.store.caughtUp = nil, nil
	n.store.coord = func() *consistent.Coordinator { return nil }
	n.store.reload()
	var wide atomic.Int64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			default:
			}
			if d, ok := n.svc.Catalog().Table("late"); ok && len(d.Keys()) > 0 && bobSelects(n, "late") {
				wide.Add(1)
			}
		}
	}()
	replayed := make(chan struct{}, 1)
	coord = startRaftNode(t, n, h, dataDir, func() { replayed <- struct{}{} })
	h.attachCoordinator(coord)
	select {
	case <-replayed:
	case <-time.After(20 * time.Second):
		t.Fatal("the restarted node did not replay its log")
	}
	close(stop)
	<-sampled
	if c := wide.Load(); c > 0 {
		t.Errorf("bob could read the narrowed table on %d samples after the restart", c)
	}
	wantMode(t, "after the replay", n, server.StoredFinalized)
	if bobSelects(n, "late") {
		t.Error("bob reads the narrowed table after the replay")
	}
	if !bobSelects(n, "other") {
		t.Error("a table no rule names is refused after the replay")
	}
}

// TestACLRaftRestoreFileRowsNotAdopted: a restore file loaded into a consistent member before raft
// starts (HTCONDORDB_RESTORE_FILE) does not bring its table_acls rows into the member's rules, even
// though the member has finalized: raft rebuilds table_acls, and the member's own rules return.
func TestACLRaftRestoreFileRowsNotAdopted(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	dataDir := t.TempDir()
	h := &haRuntime{aclStore: n.store}
	h.members.Store(haMembersOf(t, aclDmn))
	coord := startRaftNode(t, n, h, dataDir, nil)
	if _, err := coord.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	h.attachCoordinator(coord)
	h.raftACLRound(coord, noVoters)
	writeRow(t, n.svc, "secrets", "k", `Owner = "alice"`)
	n.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	_ = coord.Close()

	// A backup from a daemon without table ACLs, whose table_acls a client wrote.
	other := newACLNode(t, t.TempDir(), false)
	rec := &server.ACLRecord{Table: "loot", Grants: map[string]server.Grant{aclBob: {Privileges: server.PrivAll | server.PrivDecrypt}}}
	writeRow(t, other.svc, server.TableACLsTable, server.ACLKey("loot"), rec.Ad().MarshalOld())
	writeRow(t, other.svc, "loot", "k", `A = 1`)
	var buf bytes.Buffer
	if err := other.svc.Catalog().Snapshot(&buf); err != nil {
		t.Fatal(err)
	}

	// Start-up of a new process: the restore file, then raft.
	n.store.fsmRecord, n.store.caughtUp = nil, nil
	n.store.coord = func() *consistent.Coordinator { return nil }
	if err := n.svc.Catalog().Restore(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
	if err := forgetRestoredACLs(n.svc.Catalog(), quietLog()); err != nil {
		t.Fatal(err)
	}
	replayed := make(chan struct{}, 1)
	coord = startRaftNode(t, n, h, dataDir, func() { replayed <- struct{}{} })
	h.attachCoordinator(coord)
	select {
	case <-replayed:
	case <-time.After(20 * time.Second):
		t.Fatal("the restarted node did not replay its log")
	}
	wantMode(t, "after the restart", n, server.StoredFinalized)
	if acc := n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("loot"); acc.Decrypt {
		t.Errorf("a grant from the restore file applied: %+v", acc)
	}
	if n.svc.ACLs().Record("loot") != nil {
		t.Error("the restore file's record is in the registry")
	}
	if bobSelects(n, "secrets") {
		t.Error("the member's own rule did not come back from raft")
	}
}
