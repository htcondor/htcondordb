package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/cedar/stream"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/ha/leaderfollower"
	"github.com/htcondor/htcondordb/schedule"
	"github.com/htcondor/htcondordb/server"
)

// clientWrittenACLs writes into cat the table_acls a client could write on a daemon that predates
// table ACLs: a meta row with a token of its choosing, and a record granting bob every privilege
// and DECRYPT on "secrets".
func clientWrittenACLs(t *testing.T, cat *db.Catalog) {
	t.Helper()
	acl, err := cat.CreateTable(server.TableACLsTable)
	if err != nil {
		t.Fatal(err)
	}
	tx := acl.Begin()
	for key, ad := range clientACLRows(t) {
		tx.NewClassAd(key, ad)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func clientACLRows(t *testing.T) map[string]*classad.ClassAd {
	t.Helper()
	tok, err := schedule.NewToken()
	if err != nil {
		t.Fatal(err)
	}
	meta := classad.New()
	meta.InsertAttrString("Kind", "meta")
	meta.InsertAttrString(schedule.AttrToken, tok)
	rec := &server.ACLRecord{Table: "secrets", Grants: map[string]server.Grant{
		server.PrincipalPublic: {Privileges: server.PrivSelect},
		aclBob:                 {Privileges: server.PrivAll | server.PrivDecrypt},
	}, Revision: 1}
	return map[string]*classad.ClassAd{server.ACLMetaKey: meta, server.ACLKey("secrets"): rec.Ad()}
}

// wantClientACLsIgnored checks that n applies none of clientACLRows: table_acls is not adopted,
// and bob has no DECRYPT on secrets.
func wantClientACLsIgnored(t *testing.T, what string, n *aclNode) {
	t.Helper()
	if n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Decrypt {
		t.Errorf("%s: a record a client wrote was applied (bob holds DECRYPT on secrets)", what)
	}
	if adopted, _ := n.svc.ACLs().Adoption(); adopted {
		t.Errorf("%s: table_acls written by a client was adopted", what)
	}
}

// TestACLFollowerIgnoresClientWrittenACLs: a follower of a leader that predates table ACLs, where a
// client wrote table_acls itself, replicates the table but does not adopt it.
func TestACLFollowerIgnoresClientWrittenACLs(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	writeRowCat(t, cat, "secrets", "k", "Owner = \"alice\"")
	clientWrittenACLs(t, cat)
	old := dbrpc.NewServerCatalog(cat)
	defer old.Close()

	follower := newACLNode(t, t.TempDir(), false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go follower.store.run(ctx)
	h := &haRuntime{aclStore: follower.store}
	dial := func(context.Context) (*dbrpc.Client, error) {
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
	wantClientACLsIgnored(t, "follower of a leader that predates table ACLs", follower)
	if _, problem := follower.svc.ACLs().Adoption(); !strings.Contains(problem, "holds no key") {
		t.Errorf("problem = %q, want it to say this daemon holds no key", problem)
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
	follower := newACLNode(t, t.TempDir(), false)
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

// TestACLRecordUnderAnotherKeyIgnored: a sealed record stored under a key other than its own
// table's is not applied to that table.
func TestACLRecordUnderAnotherKeyIgnored(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	rec := &server.ACLRecord{Table: "secrets", Grants: map[string]server.Grant{
		aclBob: {Privileges: server.PrivAll | server.PrivDecrypt}}, Revision: 1}
	ad := rec.Ad()
	if err := server.SealACLRow(n.store.key(), server.ACLKey("other"), ad); err != nil {
		t.Fatal(err)
	}
	d, _ := n.svc.Catalog().Table(server.TableACLsTable)
	tx := d.Begin()
	tx.NewClassAd(server.ACLKey("other"), ad)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	if n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Decrypt {
		t.Error("a record stored under another table's key was applied")
	}
}

// TestACLRaftIgnoresClientWrittenACLs: rows a raft leader that predates table ACLs accepted from a
// client into table_acls reach every member's store through the log; no member adopts them.
func TestACLRaftIgnoresClientWrittenACLs(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord := singleRaftNode(t, n)
	b := consistent.NewBatch()
	for key, ad := range clientACLRows(t) {
		b.NewClassAdIn(server.TableACLsTable, key, ad.MarshalOld())
	}
	// What a leader that predates table ACLs proposes for a client's batch.
	if err := coord.Apply(b); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	wantClientACLsIgnored(t, "raft member", n)
	// A leader with no key does not make one for rows it did not seal, so it hands none out.
	resp := classad.New()
	n.store.addKeyTo(resp)
	if k, _ := resp.EvaluateAttrString(attrACLKey); k != "" || n.store.key() != nil {
		t.Error("a key was made for a table_acls that already holds rows")
	}
}

// TestACLConsistentNarrowGateNeedsKey: a raft voter blocks read-narrowing statements until it has
// announced table-ACL support from its own host with the leader's key.
func TestACLConsistentNarrowGateNeedsKey(t *testing.T) {
	n := newACLNode(t, t.TempDir(), false)
	coord := singleRaftNode(t, n)
	h := &haRuntime{aclStore: n.store, coord: coord}
	gate := consistentNarrowGate(coord, h.aclKeyID)
	daemon := consistent.ControlCaller{Daemon: true, Addr: "192.0.2.6:4000"}
	if resp := coord.HandleControlGated(consistent.BuildRegisterRequest("n2", "192.0.2.6:9618"), daemon, nil, nil); !okAd(resp) {
		t.Fatalf("register: %s", resp)
	}
	if gate() == nil {
		t.Fatal("a voter that never announced does not block")
	}
	resp := coord.HandleControlGated(consistent.BuildAnnounceRequest("n2", consistent.TableACLVersion, ""), daemon, nil, nil)
	if !okAd(resp) {
		t.Fatalf("announce: %s", resp)
	}
	key, _ := resp.EvaluateAttrString(attrACLKey)
	if key == "" {
		t.Fatal("the leader handed out no key")
	}
	if err := gate(); err == nil {
		t.Error("a voter without the leader's key does not block")
	}
	coord.HandleControlGated(consistent.BuildAnnounceRequest("n2", consistent.TableACLVersion, "0000000000000000"), daemon, nil, nil)
	if err := gate(); err == nil {
		t.Error("a voter holding another key does not block")
	}
	coord.HandleControlGated(consistent.BuildAnnounceRequest("n2", consistent.TableACLVersion, h.aclKeyID()), daemon, nil, nil)
	if err := gate(); err != nil {
		t.Errorf("a voter holding the leader's key blocks: %v", err)
	}
}

func okAd(ad *classad.ClassAd) bool {
	ok, _ := ad.EvaluateAttrBool(consistent.AttrResult)
	return ok
}

// singleRaftNode makes n a one-node consistent cluster with the daemon's coordinator hooks, and
// returns it once it leads.
func singleRaftNode(t *testing.T, n *aclNode) *consistent.Coordinator {
	t.Helper()
	h := &haRuntime{aclStore: n.store}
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
	return c
}

// restoreACLStore does what start-up does with the ACL store after a restore.
func restoreACLStore(n *aclNode) {
	n.store.reload()
}

// TestACLRestoreOfClientWrittenACLs: a snapshot taken on a daemon that predates table ACLs, holding
// a table_acls a client wrote, is restored; the daemon does not adopt it.
func TestACLRestoreOfClientWrittenACLs(t *testing.T) {
	src, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	clientWrittenACLs(t, src)
	var snap bytes.Buffer
	if err := src.Snapshot(&snap); err != nil {
		t.Fatal(err)
	}
	_ = src.Close()
	dir := t.TempDir()
	file := filepath.Join(t.TempDir(), "snap")
	if err := os.WriteFile(file, snap.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	n := newACLNode(t, dir, true)
	restored, err := n.svc.RestoreOnStartup(file)
	if err != nil || !restored {
		t.Fatalf("restore: %v %v", restored, err)
	}
	restoreACLStore(n)
	wantClientACLsIgnored(t, "restore of a snapshot from before table ACLs", n)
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

// TestACLRaftIgnoresClientRecordInDaemonTable: a member that holds the daemon's own table_acls
// receives, through the log of a leader that predates table ACLs, one record a client wrote. The
// record is not applied.
func TestACLRaftIgnoresClientRecordInDaemonTable(t *testing.T) {
	n := newACLNode(t, t.TempDir(), true)
	n.mustRun(t, "REVOKE SELECT ON other FROM PUBLIC", aclDmn, server.LevelDaemon)
	coord := singleRaftNode(t, n)
	rec := clientACLRows(t)[server.ACLKey("secrets")]
	if err := coord.Apply(consistent.NewBatch().NewClassAdIn(server.TableACLsTable, server.ACLKey("secrets"), rec.MarshalOld())); err != nil {
		t.Fatal(err)
	}
	n.store.reload()
	if n.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))("secrets").Decrypt {
		t.Error("a record a client wrote was applied (bob holds DECRYPT on secrets)")
	}
}

// TestACLDropUnadoptedTable: a table_acls the daemon does not adopt can be dropped by a DAEMON
// session -- and only by one -- after which ACL statements work again on a table of the daemon's
// own.
func TestACLDropUnadoptedTable(t *testing.T) {
	dir := t.TempDir()
	pre, err := db.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	clientWrittenACLs(t, pre)
	_ = pre.Close()
	n := newACLNode(t, dir, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.store.run(ctx)
	if ok, code, _ := n.run(t, "REVOKE SELECT ON other FROM PUBLIC", aclDmn, server.LevelDaemon); ok || code != server.CodeNotAdopted {
		t.Fatalf("statement while not adopted: ok=%v code=%s", ok, code)
	}
	bctx := context.Background()
	for _, level := range []server.Level{server.LevelWrite, server.LevelAdministrator} {
		if err := n.client(t, level, aclAdmin).DropTable(bctx, server.TableACLsTable); err == nil {
			t.Fatalf("a %s session dropped table_acls", level)
		}
	}
	if err := n.client(t, server.LevelDaemon, aclDmn).DropTable(bctx, server.TableACLsTable); err != nil {
		t.Fatalf("DAEMON dropping a table_acls that is not adopted: %v", err)
	}
	aclWaitUntil(t, 20*time.Second, "the daemon follows the drop", func() bool {
		adopted, _ := n.svc.ACLs().Adoption()
		return adopted
	})
	n.mustRun(t, "REVOKE SELECT ON other FROM PUBLIC", aclDmn, server.LevelDaemon)
	if err := n.client(t, server.LevelDaemon, aclDmn).DropTable(bctx, server.TableACLsTable); err == nil {
		t.Fatal("DAEMON dropped the daemon's own table_acls")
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
