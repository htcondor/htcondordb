package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/cedar/security"
	"github.com/htcondor/cedar/stream"
	"github.com/htcondor/golang-htcondor/audit"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/ha/leaderfollower"
	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/server"
)

// clientACLRows are rows a client could write into table_acls on a daemon that predates table
// ACLs: a meta row of its choosing, and a record giving bob every privilege and DECRYPT on
// "secrets".
func clientACLRows(t *testing.T, meta *classad.ClassAd) map[string]*classad.ClassAd {
	t.Helper()
	if meta == nil {
		meta = classad.New()
		meta.InsertAttrString("Kind", "meta")
		meta.InsertAttrString("Nonce", "0123456789abcdef0123456789abcdef")
	}
	rec := &server.ACLRecord{Table: "secrets", Grants: map[string]server.Grant{
		server.PrincipalPublic: {Privileges: server.PrivSelect},
		aclBob:                 {Privileges: server.PrivAll | server.PrivDecrypt},
	}, Revision: 1}
	return map[string]*classad.ClassAd{server.ACLMetaKey: meta, server.ACLKey("secrets"): rec.Ad()}
}

// clientWrittenACLs writes clientACLRows into cat.
func clientWrittenACLs(t *testing.T, cat *db.Catalog) {
	t.Helper()
	acl, err := cat.CreateTable(server.TableACLsTable)
	if err != nil {
		t.Fatal(err)
	}
	tx := acl.Begin()
	for key, ad := range clientACLRows(t, nil) {
		tx.NewClassAd(key, ad)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// wantMode checks n's finalization.
func wantMode(t *testing.T, what string, n *aclNode, want server.StoredMode) {
	t.Helper()
	if mode, problem := n.svc.ACLs().Finalization(); mode != want {
		t.Errorf("%s: table ACLs are %s (%s), want %s", what, mode, problem, want)
	}
}

// wantSecretsClosed checks that below DAEMON nobody reads "secrets" on n, and nobody decrypts it.
func wantSecretsClosed(t *testing.T, what string, n *aclNode) {
	t.Helper()
	acc := n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets")
	if acc.Select || acc.Decrypt {
		t.Errorf("%s: bob's access to secrets is %+v, want none", what, acc)
	}
	if _, err := n.client(t, server.LevelWrite, aclBob).QueryTable(context.Background(), "secrets", "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("%s: bob's query of secrets: err = %v, want not readable", what, err)
	}
	if !n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("other").Select {
		t.Errorf("%s: a table the rows do not name was refused", what)
	}
}

// TestACLFinalizedOnFirstStart: a daemon that creates table_acls itself finalizes it: statements
// run, and its records apply across a restart.
func TestACLFinalizedOnFirstStart(t *testing.T) {
	dir := t.TempDir()
	n := newACLNode(t, dir, true)
	wantMode(t, "first start", n, server.StoredFinalized)
	if nonce, _ := n.store.marker.load(); nonce == "" || nonce != metaNonce(n.store.contents().meta) {
		t.Fatalf("marker %q, meta %q", nonce, metaNonce(n.store.contents().meta))
	}
	n.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	_ = n.svc.Close()
	n2 := newACLNode(t, dir, true)
	wantMode(t, "restart", n2, server.StoredFinalized)
	if n2.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Select {
		t.Error("the stored record did not survive a restart")
	}
	ad := classad.New()
	aclAugment(n2.svc.ACLs(), nil)(ad)
	if v, _ := ad.EvaluateAttrString("ACLFinalization"); v != "finalized" {
		t.Errorf("ACLFinalization = %q", v)
	}
}

// TestACLClientWrittenBeforeUpgrade: a table_acls a client wrote before the daemon had table
// ACLs is not applied; the tables it names are refused below DAEMON until an administrator
// discards or finalizes it, and statements are refused meanwhile.
func TestACLClientWrittenBeforeUpgrade(t *testing.T) {
	dir := t.TempDir()
	pre, err := db.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	writeRowCat(t, pre, "secrets", "k", `Owner = "alice"`)
	clientWrittenACLs(t, pre)
	_ = pre.Close()
	n := newACLNode(t, dir, true)
	wantMode(t, "upgrade over a client-written table_acls", n, server.StoredUnverified)
	wantSecretsClosed(t, "upgrade over a client-written table_acls", n)
	if ok, code, _ := n.run(t, "GRANT SELECT ON other TO PUBLIC", aclDmn, server.LevelDaemon); ok || code != server.CodeNotFinalized {
		t.Errorf("statement while unverified: ok=%v code=%s", ok, code)
	}
	resp := n.ctl.handle(aclAd(repl.ACLRequest{Action: actionDiscard}), peerOf(aclBob), server.LevelAdministrator, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
		t.Fatal("ADMINISTRATOR discarded table_acls")
	}
	resp = n.ctl.handle(aclAd(repl.ACLRequest{Action: actionDiscard}), peerOf(aclDmn), server.LevelDaemon, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		t.Fatalf("discard: %s", resp)
	}
	wantMode(t, "after discard", n, server.StoredFinalized)
	if acc := n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets"); !acc.Select || acc.Decrypt {
		t.Errorf("after discard bob's access to secrets is %+v, want the default", acc)
	}
	if ev := n.rec.of(auditACLRecovery); len(ev) != 2 || ev[0].Outcome != audit.OutcomeDenied || ev[1].Outcome != audit.OutcomeSuccess {
		t.Errorf("the refused and the accepted discard were not both audited: %+v", ev)
	}
	n.mustRun(t, "GRANT SELECT ON other TO PUBLIC", aclDmn, server.LevelDaemon)
}

// TestACLLostMarkerFailsClosed: a daemon that lost its record of finalizing table_acls applies
// none of its rules and refuses, below DAEMON, the tables they name; finalizing after inspection
// brings the rules back.
func TestACLLostMarkerFailsClosed(t *testing.T) {
	dir := t.TempDir()
	n := newACLNode(t, dir, true)
	writeRow(t, n.svc, "secrets", "k", `Owner = "alice"`)
	n.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	_ = n.svc.Close()
	if err := os.Remove(filepath.Join(dir, aclMarkerFile)); err != nil {
		t.Fatal(err)
	}
	n2 := newACLNode(t, dir, true)
	wantMode(t, "marker lost", n2, server.StoredUnverified)
	wantSecretsClosed(t, "marker lost", n2)
	// Finalizing adopts what is there, so it needs the digest of the rows shown for inspection.
	list := n2.ctl.handle(aclAd(repl.ACLRequest{Action: actionUnverified}), peerOf(aclDmn), server.LevelDaemon, false)
	text, _ := list.EvaluateAttrString("Text")
	if !strings.Contains(text, server.ACLKey("secrets")) || !strings.Contains(text, "row(s), digest ") {
		t.Fatalf(".acl unverified shows %q", text)
	}
	digest := text[strings.LastIndex(text, "digest ")+len("digest "):]
	digest = strings.TrimSpace(digest)
	if resp := n2.ctl.handle(aclAd(repl.ACLRequest{Action: actionUnverified}), peerOf(aclBob), server.LevelAdministrator, false); okAd(resp) {
		t.Error("ADMINISTRATOR listed table_acls")
	}
	for _, d := range []string{"", "0000000000000000"} {
		resp := n2.ctl.handle(aclAd(repl.ACLRequest{Action: actionFinalize, Digest: d}), peerOf(aclDmn), server.LevelDaemon, false)
		if okAd(resp) {
			t.Fatalf("finalize with digest %q was accepted", d)
		}
	}
	if refused := n2.rec.of(auditACLRecovery); len(refused) != 2 || refused[0].Outcome != audit.OutcomeDenied {
		t.Errorf("refused recovery attempts were not audited: %+v", refused)
	}
	resp := n2.ctl.handle(aclAd(repl.ACLRequest{Action: actionFinalize, Digest: digest}), peerOf(aclDmn), server.LevelDaemon, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		t.Fatalf("finalize: %s", resp)
	}
	wantMode(t, "after finalize", n2, server.StoredFinalized)
	if n2.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Select {
		t.Error("the stored REVOKE did not apply after finalizing")
	}
}

// TestACLRestoreOfEarlierSnapshot: a snapshot taken before table ACLs, holding a table_acls a
// client wrote, restored on a finalized daemon, is not applied, and the tables it names are
// refused below DAEMON.
func TestACLRestoreOfEarlierSnapshot(t *testing.T) {
	src, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writeRowCat(t, src, "secrets", "k", `Owner = "alice"`)
	clientWrittenACLs(t, src)
	var snap bytes.Buffer
	if err := src.Snapshot(&snap); err != nil {
		t.Fatal(err)
	}
	_ = src.Close()
	file := filepath.Join(t.TempDir(), "snap")
	if err := os.WriteFile(file, snap.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	n := newACLNode(t, t.TempDir(), true)
	if restored, err := n.svc.RestoreOnStartup(file); err != nil || !restored {
		t.Fatalf("restore: %v %v", restored, err)
	}
	n.store.reload()
	wantMode(t, "restore of an earlier snapshot", n, server.StoredUnverified)
	wantSecretsClosed(t, "restore of an earlier snapshot", n)
}

// TestACLFollowerOfEarlierLeader: a follower whose leader answers no replication hello -- one that
// predates table ACLs, where a client wrote table_acls -- applies none of the replicated rules and
// refuses, below DAEMON, the tables they name. With no table_acls it behaves as before.
func TestACLFollowerOfEarlierLeader(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	writeRowCat(t, cat, "secrets", "k", `Owner = "alice"`)
	clientWrittenACLs(t, cat)
	old := dbrpc.NewServerCatalog(cat)
	defer old.Close()

	follower := newFollowerNode(t, t.TempDir())
	wantMode(t, "follower before replicating", follower, server.StoredUnfinalized)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go follower.store.run(ctx)
	h := &haRuntime{aclStore: follower.store}
	dial := func(context.Context) (*dbrpc.Client, error) {
		h.aclStore.setLeaderWord(helloFailed(errors.New("connection reset"))) // the hello was not answered
		cp, sp := net.Pipe()
		go func() {
			_ = old.ServeConnOpts(dbrpc.NewStreamConn(sp), dbrpc.ServeOptions{IncludePrivate: true, Privileged: true})
		}()
		return dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(dbrpc.ServerSessionAttrs())), nil
	}
	r, err := leaderfollower.NewReplicator(followerConfig(follower, h, dial))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	aclWaitUntil(t, 20*time.Second, "table_acls and secrets replicate", func() bool {
		d, ok := follower.svc.Catalog().Table(server.TableACLsTable)
		s, ok2 := follower.svc.Catalog().Table("secrets")
		return ok && ok2 && len(d.Keys()) == 2 && len(s.Keys()) == 1
	})
	follower.store.reload()
	wantMode(t, "follower of an earlier leader", follower, server.StoredUnverified)
	wantSecretsClosed(t, "follower of an earlier leader", follower)
}

// TestACLFollowerHelloRefusedAsUnknownCommand: a leader that does not know the replication hello
// predates table ACLs, so its follower ignores the rules replicated from it, as that leader does;
// a hello that fails otherwise leaves the follower refusing the tables they name.
func TestACLFollowerHelloRefusedAsUnknownCommand(t *testing.T) {
	f := newFollowerNode(t, t.TempDir())
	writeRow(t, f.svc, "secrets", "k", `Owner = "alice"`)
	for key, ad := range clientACLRows(t, nil) {
		writeRow(t, f.svc, server.TableACLsTable, key, ad.MarshalOld())
	}
	f.store.setLeaderWord(helloFailed(&security.AuthorizationError{ReturnCode: "CMD_NOT_FOUND"}))
	wantMode(t, "leader without DBReplicate", f, server.StoredUnfinalized)
	if acc := f.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets"); !acc.Select || acc.Decrypt {
		t.Errorf("rules from a leader without table ACLs applied: %+v", acc)
	}
	// An answer that predates table ACLs, against a table_acls that says it was finalized, is not
	// believed: the follower fails closed.
	nonce, _ := newNonce()
	writeRow(t, f.svc, server.TableACLsTable, server.ACLMetaKey, finalMetaAd(nonce, time.Time{}).MarshalOld())
	f.store.reload()
	wantMode(t, "leader without DBReplicate, table_acls finalized", f, server.StoredUnverified)
	wantSecretsClosed(t, "leader without DBReplicate, table_acls finalized", f)
	f.store.setLeaderWord(helloFailed(errors.New("i/o timeout")))
	wantMode(t, "hello failed", f, server.StoredUnverified)
	wantSecretsClosed(t, "hello failed", f)
}

// singleRaftNode makes n a one-node consistent cluster with the daemon's coordinator hooks, and
// returns it once it leads, with the runtime that drives its table-ACL round.
func singleRaftNode(t *testing.T, n *aclNode) (*consistent.Coordinator, *haRuntime) {
	t.Helper()
	n.store.role = func() aclRole { return roleMember }
	h := &haRuntime{aclStore: n.store, members: haMembersOf(t, aclDmn)}
	cc := consistent.CoordinatorConfig{NodeID: "n1", Advertise: "n1", Catalog: n.svc.Catalog(),
		Dial: func(context.Context, string, time.Duration) (*stream.Stream, error) {
			return nil, errors.New("one node")
		},
		DataDir: t.TempDir(), Bootstrap: true, Timeout: 10 * time.Second, Logger: quietLog()}
	h.coordinatorHooks(n.svc, &cc)
	c, err := consistent.NewCoordinator(cc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.WaitForLeader(10 * time.Second); err != nil {
		t.Fatal(err)
	}
	h.coord = c
	n.store.coord = func() *consistent.Coordinator { return c }
	n.store.writes = func() (bool, string) { return c.IsLeader(), "" }
	n.store.reload()
	return c, h
}

func noVoters(string, string) (consistent.VoterACL, error) {
	return consistent.VoterACL{}, errors.New("no voter")
}

// TestACLRaftBeforeFinalization: on a consistent member that has not finalized, rows a client
// wrote into table_acls through a leader from before table ACLs are ignored -- no rule can be
// legitimate yet, as that leader ignores them too. A row claiming finalization is not applied
// either: the tables it names are refused until the leader confirms. Finalizing empties
// table_acls.
func TestACLRaftBeforeFinalization(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord, h := singleRaftNode(t, n)
	b := consistent.NewBatch()
	for key, ad := range clientACLRows(t, nil) {
		b.NewClassAdIn(server.TableACLsTable, key, ad.MarshalOld())
	}
	if err := coord.Apply(b); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	wantMode(t, "client rows before finalization", n, server.StoredUnfinalized)
	if acc := n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets"); !acc.Select || acc.Decrypt {
		t.Errorf("client rows before finalization changed bob's access: %+v", acc)
	}
	if ok, code, _ := n.run(t, "REVOKE SELECT ON other FROM PUBLIC", aclDmn, server.LevelDaemon); ok || code != server.CodeNotFinalized {
		t.Errorf("a statement before finalization: ok=%v code=%s", ok, code)
	}

	claimed := finalMetaAd("0123456789abcdef0123456789abcdef", time.Time{})
	if err := coord.Apply(consistent.NewBatch().NewClassAdIn(server.TableACLsTable, server.ACLMetaKey, claimed.MarshalOld())); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	wantMode(t, "a client row claiming finalization", n, server.StoredUnverified)
	wantSecretsClosed(t, "a client row claiming finalization", n)

	// Discard it (a single-node cluster's leader may finalize only what it finalized).
	if err := coord.Apply(consistent.NewBatch().DestroyClassAdIn(server.TableACLsTable, server.ACLMetaKey)); err != nil {
		t.Fatal(err)
	}
	h.raftACLRound(coord, noVoters)
	wantMode(t, "after finalization", n, server.StoredFinalized)
	d, _ := n.svc.Catalog().Table(server.TableACLsTable)
	if keys := d.Keys(); len(keys) != 1 || keys[0] != server.ACLMetaKey {
		t.Errorf("finalization left %v in table_acls", keys)
	}
	n.mustRun(t, "REVOKE SELECT ON other FROM PUBLIC", aclDmn, server.LevelDaemon)
}

// TestACLRaftFinalization: the raft leader finalizes only once every voter, asked at its
// registered address, supports table ACLs; then it confirms the nonce to a voter that has no
// record of it. Without HTCONDORDB_HA_MEMBERS it does not finalize.
func TestACLRaftFinalization(t *testing.T) {
	nodes, reg := newRaftCluster(t, "n1", "n2")
	leader, voter := nodes[0], nodes[1]
	var asked []string
	support := 0
	ask := func(addr, confirm string) (consistent.VoterACL, error) {
		asked = append(asked, addr)
		v, err := consistent.ParseACLState(reg[addr].HandleControlGated(consistent.BuildACLStateRequest(confirm),
			consistent.ControlCaller{Member: true, Addr: addr}, nil, nil))
		if support == 0 {
			v.Version = 0 // a voter from before table ACLs
		}
		return v, err
	}
	leader.h.members = haMembersOf(t)
	leader.h.raftACLRound(leader.coord, ask)
	if len(asked) != 0 || leader.svc.ACLs().Finalized() {
		t.Fatal("finalized, or asked voters, without HTCONDORDB_HA_MEMBERS")
	}
	leader.h.members = haMembersOf(t, aclDmn)
	leader.h.raftACLRound(leader.coord, ask)
	if len(asked) == 0 || asked[0] != "n2" {
		t.Fatalf("asked %v, want the voter's registered address", asked)
	}
	wantMode(t, "a voter without support", leader.aclNode, server.StoredUnfinalized)
	support = 1
	leader.h.raftACLRound(leader.coord, ask)
	wantMode(t, "every voter supports table ACLs", leader.aclNode, server.StoredFinalized)
	aclWaitUntil(t, 20*time.Second, "the voter applies the finalization", func() bool { return voter.svc.ACLs().Finalized() })

	// A voter that lost its record takes it again from the leader's confirmation.
	nonce, _ := voter.store.marker.load()
	voter.store.marker = newFinalMarker("", aclMarkerFile)
	voter.store.reload()
	wantMode(t, "a voter that lost its record", voter.aclNode, server.StoredUnverified)
	leader.h.raftACLRound(leader.coord, ask)
	wantMode(t, "after the leader's confirmation", voter.aclNode, server.StoredFinalized)
	if got, _ := voter.store.marker.load(); got != nonce {
		t.Errorf("the voter recorded %q, want %q", got, nonce)
	}
}

// TestACLRaftConfirmRecordsFinalization: a member with no record of the cluster's finalization
// records it when the leader confirms the nonce its table_acls carries, and only that one.
func TestACLRaftConfirmRecordsFinalization(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	n.store.role = func() aclRole { return roleMember }
	nonce, _ := newNonce()
	writeRow(t, n.svc, server.TableACLsTable, server.ACLMetaKey, finalMetaAd(nonce, time.Time{}).MarshalOld())
	rec := &server.ACLRecord{Table: "secrets", Grants: map[string]server.Grant{}, Revision: 1}
	writeRow(t, n.svc, server.TableACLsTable, server.ACLKey("secrets"), rec.Ad().MarshalOld())
	n.store.reload()
	wantMode(t, "before confirmation", n, server.StoredUnverified)
	other, _ := newNonce()
	if err := n.store.confirm(other); err == nil {
		t.Error("a nonce the table does not carry was recorded")
	}
	if err := n.store.confirm(nonce); err != nil {
		t.Fatal(err)
	}
	wantMode(t, "after confirmation", n, server.StoredFinalized)
	if n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Select {
		t.Error("the replicated rule does not apply after confirmation")
	}
}

// TestACLRecoveryByRole: a follower runs neither recovery action; a consistent member does not
// discard, and finalizes only a table_acls the cluster finalized.
func TestACLRecoveryByRole(t *testing.T) {
	f := newFollowerNode(t, t.TempDir())
	for _, a := range []string{actionFinalize, actionDiscard} {
		resp := f.ctl.handle(aclAd(repl.ACLRequest{Action: a}), peerOf(aclDmn), server.LevelDaemon, false)
		if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
			t.Errorf("a follower ran %s", a)
		}
	}
	n := newACLNode(t, t.TempDir(), false)
	coord, _ := singleRaftNode(t, n)
	_ = coord
	resp := n.ctl.handle(aclAd(repl.ACLRequest{Action: actionDiscard}), peerOf(aclDmn), server.LevelDaemon, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
		t.Error("a consistent member discarded table_acls")
	}
	resp = n.ctl.handle(aclAd(repl.ACLRequest{Action: actionFinalize}), peerOf(aclDmn), server.LevelDaemon, false)
	if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
		t.Error("a consistent member finalized a table_acls the cluster never finalized")
	}
}

// TestACLReplicationHello: a leader answers a follower's hello with its finalization when the
// follower is a configured member that states table-ACL support, and refuses otherwise.
func TestACLReplicationHello(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	h := &haRuntime{aclStore: n.store, members: haMembersOf(t, aclDmn)}
	hello := classad.New()
	hello.InsertAttr(attrHelloVersion, server.ACLProtocolVersion)
	if _, ok := h.replicateHello(hello, server.LevelDaemon, server.NewPeer("", "startd@exec42.example", "203.0.113.50:40000", true)); ok {
		t.Error("a DAEMON that is not a configured member was answered")
	}
	if _, ok := h.replicateHello(hello, server.LevelWrite, peerOf(aclDmn)); ok {
		t.Error("a WRITE session was answered")
	}
	if _, ok := h.replicateHello(classad.New(), server.LevelDaemon, peerOf(aclDmn)); ok {
		t.Error("a hello stating no support was answered")
	}
	resp, ok := h.replicateHello(hello, server.LevelDaemon, peerOf(aclDmn))
	if !ok {
		t.Fatalf("a member's hello was refused: %s", resp)
	}
	if st, _ := resp.EvaluateAttrString(attrHelloState); st != "finalized" {
		t.Errorf("the reply says %q", st)
	}
	if nonce, _ := resp.EvaluateAttrString(attrHelloNonce); nonce != metaNonce(n.store.contents().meta) {
		t.Error("the reply does not carry the leader's nonce")
	}
}

// TestACLUnidentifiedCopyOfNarrowedTable: a DAEMON session that did not identify as a replica is
// refused a snapshot of a table whose reads are narrowed -- before it ever reads table_acls --
// while an identified replica gets it.
func TestACLUnidentifiedCopyOfNarrowedTable(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	n.svc.SetSessionHook(n.ctl.members.sessionHook)
	writeRow(t, n.svc, "secrets", "k", `Owner = "alice"`)
	n.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var buf bytes.Buffer
	c := n.sessionClient(t, server.LevelDaemon, server.NewPeer("", aclDmn, "192.0.2.200:4000", true))
	if err := c.SnapshotTable(ctx, "secrets", &buf); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("an unidentified snapshot of a narrowed table: err = %v, %d bytes", err, buf.Len())
	}
	if _, err := c.QueryTable(ctx, "secrets", "true", 0); err != nil {
		t.Errorf("a DAEMON query of a narrowed table: %v", err)
	}
	buf.Reset()
	replica := n.infoClient(t, server.SessionInfo{Peer: peerOf(aclDmn), Level: server.LevelDaemon, Replica: true})
	if err := replica.SnapshotTable(ctx, "secrets", &buf); err != nil || buf.Len() == 0 {
		t.Errorf("an identified replica's snapshot: %v, %d bytes", err, buf.Len())
	}
}

// TestACLJunkRowInFinalizedTable: a row of a finalized table_acls that is not a record of the
// table its key names is ignored, and every other rule still applies.
func TestACLJunkRowInFinalizedTable(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	n.mustRun(t, "REVOKE SELECT ON other FROM PUBLIC", aclDmn, server.LevelDaemon)
	writeRow(t, n.svc, server.TableACLsTable, "x", `Kind = "junk"`)
	rec := &server.ACLRecord{Table: "secrets", Grants: map[string]server.Grant{aclBob: {Privileges: server.PrivAll | server.PrivDecrypt}}}
	writeRow(t, n.svc, server.TableACLsTable, server.ACLKey("elsewhere"), rec.Ad().MarshalOld())
	n.store.reload()
	wantMode(t, "junk rows", n, server.StoredFinalized)
	if n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("other").Select {
		t.Error("a junk row lifted the other rules")
	}
	if n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Decrypt {
		t.Error("a record stored under another table's key was applied")
	}
}

// TestACLFollowerSkipsCatalogNames: a follower replicates no table under a catalog table's name,
// whatever its leader lists -- here a leader that lists one as an ordinary table.
func TestACLFollowerSkipsCatalogNames(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	writeRowCat(t, cat, server.CatalogACL, "k", "A = 1")
	writeRowCat(t, cat, "plain", "k", "A = 1")
	leader := dbrpc.NewServerCatalog(cat)
	defer leader.Close()
	follower := newFollowerNode(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := &haRuntime{aclStore: follower.store}
	r, err := leaderfollower.NewReplicator(followerConfig(follower, h, func(context.Context) (*dbrpc.Client, error) {
		cp, sp := net.Pipe()
		go func() {
			_ = leader.ServeConnOpts(dbrpc.NewStreamConn(sp), dbrpc.ServeOptions{IncludePrivate: true, Privileged: true})
		}()
		return dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(dbrpc.ServerSessionAttrs())), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	aclWaitUntil(t, 20*time.Second, "the ordinary table replicates", func() bool {
		_, ok := follower.svc.Catalog().Table("plain")
		return ok
	})
	if _, ok := follower.svc.Catalog().Table(server.CatalogACL); ok {
		t.Error("the follower replicated a table under a catalog table's name")
	}
}

func writeRowCat(t *testing.T, cat *db.Catalog, table, key, text string) {
	t.Helper()
	d, err := cat.CreateTable(table)
	if err != nil {
		t.Fatal(err)
	}
	ad, err := classad.ParseOld(text)
	if err != nil {
		t.Fatal(err)
	}
	tx := d.Begin()
	tx.NewClassAd(key, ad)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// client opens a dbrpc connection to n at level as user.
func (n *aclNode) client(t *testing.T, level server.Level, user string) *dbrpc.Client {
	t.Helper()
	cp, sp := net.Pipe()
	opts := n.svc.ServeOptionsFor(level, peerOf(user))
	go func() { _ = n.svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(dbrpc.ServerSessionAttrs()))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestACLCopyGateOnlyWhereOlderFollowersConnect: an in-process child (condor@parent) watching a
// table blocks nothing and is served narrowed tables; on a standalone daemon no DAEMON watcher
// is gated at all. Older followers can connect only to a leader-follower leader.
func TestACLCopyGateOnlyWhereOlderFollowersConnect(t *testing.T) {
	for _, tc := range []struct {
		name  string
		h     *haRuntime
		peer  server.Peer
		gated bool
	}{
		{"standalone, any DAEMON", &haRuntime{mode: modeStandalone}, server.NewPeer("", aclDmn, "192.0.2.60:4000", true), false},
		{"leader, exporter child", &haRuntime{mode: modeLeaderFollower, role: "leader"}, server.NewPeer("", "condor@parent", "127.0.0.1:9618", true), false},
		{"leader, family session", &haRuntime{mode: modeLeaderFollower, role: "leader"}, server.NewPeer("", "condor@family", "127.0.0.1:9618", true), false},
		{"leader, unidentified DAEMON", &haRuntime{mode: modeLeaderFollower, role: "leader"}, server.NewPeer("", aclDmn, "192.0.2.61:4000", true), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := newACLNode(t, t.TempDir(), true)
			tc.h.aclStore = n.store
			tc.h.installSessionHook(n.svc, n.ctl.members)
			n.ctl.narrowGate = tc.h.aclNarrowGate(n.ctl.members)
			writeRow(t, n.svc, "jobs", "k", `Owner = "alice"`)
			writeRow(t, n.svc, "secrets", "k", `Owner = "alice"`)
			c := n.infoClient(t, server.SessionInfo{Peer: tc.peer, Level: server.LevelDaemon})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ch, stop, err := c.WatchTable(ctx, "jobs", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer stop()
			writeRow(t, n.svc, "jobs", "k2", `Owner = "bob"`)
			for ev := range ch {
				if ev.Key == "k2" {
					break // the watch is open
				}
			}
			ok, code, _ := n.run(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
			if ok == tc.gated {
				t.Errorf("narrowing with this watcher connected: ok=%v code=%s, gated=%v", ok, code, tc.gated)
			}
			if !ok {
				stop()
				cancel()
				_ = c.Close()
				aclWaitUntil(t, 10*time.Second, "the copier is forgotten", func() bool { return n.ctl.members.narrowGate() == nil })
				n.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
				c = n.infoClient(t, server.SessionInfo{Peer: tc.peer, Level: server.LevelDaemon})
			}
			var buf bytes.Buffer
			sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer scancel()
			if err := c.SnapshotTable(sctx, "secrets", &buf); (err != nil) != tc.gated {
				t.Errorf("snapshot of the narrowed table: err = %v, gated=%v", err, tc.gated)
			}
		})
	}
}

func okAd(ad *classad.ClassAd) bool {
	ok, _ := ad.EvaluateAttrBool("Ok")
	return ok
}

// TestACLRecoveryEndsReplicaSessions: after .acl discard (or finalize) on a leader-follower leader,
// a follower's replication session -- whose hello carried the old finalization -- ends, so the
// follower reconnects and takes the new one.
func TestACLRecoveryEndsReplicaSessions(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	(&haRuntime{mode: modeLeaderFollower, role: "leader", aclStore: n.store}).installSessionHook(n.svc, n.ctl.members)
	writeRow(t, n.svc, "jobs", "k", `Owner = "alice"`)
	replica := n.infoClient(t, server.SessionInfo{Peer: peerOf(aclDmn), Level: server.LevelDaemon, Replica: true})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ch, stop, err := replica.WatchTable(ctx, "jobs", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	writeRow(t, n.svc, "jobs", "k1", `Owner = "bob"`)
	for ev := range ch {
		if ev.Key == "k1" {
			break
		}
	}
	before := metaNonce(n.store.contents().meta)
	if resp := n.ctl.handle(aclAd(repl.ACLRequest{Action: actionDiscard}), peerOf(aclDmn), server.LevelDaemon, false); !okAd(resp) {
		t.Fatalf("discard: %s", resp)
	}
	if metaNonce(n.store.contents().meta) == before {
		t.Fatal("discard kept the nonce")
	}
	writeRow(t, n.svc, "jobs", "k2", `Owner = "carol"`)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				goto ended
			}
			if ev.Key == "k2" {
				t.Fatal("the replica session went on under the old finalization")
			}
		case <-ctx.Done():
			t.Fatal("the replica session did not end")
		}
	}
ended:
	if _, err := replica.QueryTable(ctx, "jobs", "true", 0); err == nil {
		t.Error("the replica session still reads")
	}
	h := &haRuntime{aclStore: newFollowerNode(t, t.TempDir()).store}
	fresh := n.replicaClient(t, h)
	if _, err := fresh.QueryTable(ctx, "jobs", "true", 0); err != nil {
		t.Errorf("a new replica session: %v", err)
	}
	if w := h.aclStore.leader.Load(); w.nonce != metaNonce(n.store.contents().meta) {
		t.Error("the new hello does not carry the new finalization")
	}
}

// TestACLFollowerNoWideWindow: a new follower replicating a leader's narrowed table never serves
// its rows to a reader below DAEMON, not even between table_acls arriving and the data arriving.
func TestACLFollowerNoWideWindow(t *testing.T) {
	leader := newACLNode(t, t.TempDir(), true)
	for i := 0; i < 50; i++ {
		writeRow(t, leader.svc, "secrets", fmt.Sprintf("k%d", i), `Owner = "alice"`)
	}
	leader.mustRun(t, "REVOKE SELECT ON secrets FROM PUBLIC", aclDmn, server.LevelDaemon)
	follower := newFollowerNode(t, t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go follower.store.run(ctx)
	time.Sleep(100 * time.Millisecond) // the store follows a follower that has no table_acls yet

	var wide atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			if d, ok := follower.svc.Catalog().Table("secrets"); ok && len(d.Keys()) > 0 {
				if bobSelects(follower, "secrets") {
					wide.Add(1)
				}
				if len(d.Keys()) == 50 && follower.svc.ACLs().Finalized() {
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()
	h := &haRuntime{aclStore: follower.store}
	r, err := leaderfollower.NewReplicator(followerConfig(follower, h, func(context.Context) (*dbrpc.Client, error) {
		return leader.replicaClient(t, h), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	<-done
	if n := wide.Load(); n > 0 {
		t.Errorf("bob could read replicated rows of a narrowed table on %d samples", n)
	}
	if bobSelects(follower, "secrets") {
		t.Error("bob reads secrets on the follower")
	}
}

func bobSelects(n *aclNode, table string) bool {
	return n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))(table).Select
}
