package main

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/server"
)

// TestIdentityOwnerTables: HTCONDORDB_TABLE_<NAME>_OWNER is read for every <NAME>, including
// one with underscores and one scoped to the subsystem; an empty value owns nothing.
func TestIdentityOwnerTables(t *testing.T) {
	cfg := mkSyncCfg(t, "HTCONDORDB_TABLE_AUDIT_OWNER = auditd@pool.example\n"+
		"htcondordb_table_audit_sources_owner = auditd@pool.example, backup@pool.example  ops@pool.example\n"+
		"HTCONDORDB.HTCONDORDB_TABLE_SCOPED_OWNER = scoped@pool.example\n"+
		"OTHER.HTCONDORDB_TABLE_ELSEWHERE_OWNER = x@pool.example\n"+
		"HTCONDORDB_TABLE_EMPTY_OWNER =\n"+
		"HTCONDORDB_TABLE_OWNER = nobody@pool.example\n")
	got := identityOwnerTables(cfg)
	want := map[string][]string{
		"audit":         {"auditd@pool.example"},
		"audit_sources": {"auditd@pool.example", "backup@pool.example", "ops@pool.example"},
		"scoped":        {"scoped@pool.example"},
	}
	if len(got) != len(want) {
		t.Errorf("tables = %v, want %v", got, want)
	}
	for table, entries := range want {
		if !slices.Equal(got[table], entries) {
			t.Errorf("%s: entries = %v, want %v", table, got[table], entries)
		}
	}
}

// dialPeerAt serves one in-memory connection as handleSession would for an authenticated user at level.
func dialPeerAt(t *testing.T, svc *server.Service, level server.Level, user string) *dbrpc.Client {
	t.Helper()
	cp, sp := net.Pipe()
	peer := server.Peer{User: user, Addr: "192.0.2.7:9618", Authenticated: true}
	go func() { _ = svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), svc.ServeOptionsFor(level, peer)) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func putRow(ctx context.Context, c *dbrpc.Client, table, key string) error {
	tx, err := c.BeginTable(ctx, table)
	if err != nil {
		return err
	}
	if err := tx.NewClassAd(ctx, key, `Source = "x"`); err != nil {
		_ = tx.Abort(ctx)
		return err
	}
	return tx.Commit(ctx)
}

// TestIdentityOwnerFollowsReconfig: a reconfigure that adds HTCONDORDB_TABLE_<NAME>_OWNER takes
// the table from every other client, and one that removes it gives it back.
func TestIdentityOwnerFollowsReconfig(t *testing.T) {
	svc := newOwnerTestService(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := svc.Catalog().CreateTable("audit_sources"); err != nil {
		t.Fatal(err)
	}
	other := dialPeerAt(t, svc, server.LevelWrite, "alice@pool.example")
	owner := dialPeerAt(t, svc, server.LevelWrite, "auditd@pool.example")

	if err := applyIdentityOwners(svc.Owners(), mkSyncCfg(t, "")); err != nil {
		t.Fatal(err)
	}
	if err := putRow(ctx, other, "audit_sources", "a"); err != nil {
		t.Fatalf("no owner configured: %v", err)
	}

	if err := applyIdentityOwners(svc.Owners(), mkSyncCfg(t, "HTCONDORDB_TABLE_AUDIT_SOURCES_OWNER = auditd@pool.example\n")); err != nil {
		t.Fatal(err)
	}
	if err := putRow(ctx, other, "audit_sources", "b"); !errors.Is(err, dbrpc.ErrTableReadOnly) {
		t.Errorf("after the owner is configured: err = %v, want ErrTableReadOnly", err)
	}
	if err := putRow(ctx, owner, "audit_sources", "c"); err != nil {
		t.Errorf("owner: %v", err)
	}
	if o := svc.Owners().Owners("audit_sources"); !slices.Equal(o, []string{ownerIdentity}) {
		t.Errorf("owners = %v", o)
	}

	if err := applyIdentityOwners(svc.Owners(), mkSyncCfg(t, "HTCONDORDB_TABLE_AUDIT_SOURCES_OWNER =\n")); err != nil {
		t.Fatal(err)
	}
	if err := putRow(ctx, other, "audit_sources", "d"); err != nil {
		t.Errorf("after the owner is removed: %v", err)
	}
}

// TestIdentityOwnerConflictsWithWriter: a table an in-process writer holds cannot also be given to
// identities, in either order, and the holder keeps it; a reconfigure that moves the table from
// one to the other works in one step.
func TestIdentityOwnerConflictsWithWriter(t *testing.T) {
	svc := newOwnerTestService(t)
	cm := &cedarSyncManager{parent: t.Context(), cat: svc.Catalog(), logger: discardLogger(), owners: svc.Owners()}
	defer cm.Stop()
	repl := mkSyncCfg(t, "HTCONDORDB_REPLICATE_SOURCES = r1\nHTCONDORDB_REPLICATE_R1_ADDRESS = <127.0.0.1:1>\nHTCONDORDB_REPLICATE_R1_TARGET = audit\n")
	ident := mkSyncCfg(t, "HTCONDORDB_TABLE_AUDIT_OWNER = auditd@pool.example\n")
	identities := func(c *config.Config) error { return applyIdentityOwners(svc.Owners(), c) }

	if err := cm.apply(repl); err != nil {
		t.Fatal(err)
	}
	if err := identities(ident); !errors.Is(err, server.ErrTableClaimed) {
		t.Fatalf("identities onto a replication target: err = %v, want ErrTableClaimed", err)
	}
	if o := svc.Owners().Owners("audit"); !slices.Equal(o, []string{ownerReplication}) {
		t.Errorf("owners(audit) = %v", o)
	}

	// One reconfigure, in main.go's order: replication gives the table up, the identities take it.
	var r reconfigRetry
	if err := r.run("cedar-sync", ident, cm.apply); err != nil {
		t.Fatal(err)
	}
	if err := r.run("table owners", ident, identities); err != nil {
		t.Fatal(err)
	}
	if failed := r.flush(ident); len(failed) != 0 {
		t.Fatalf("retry failed: %v", failed)
	}
	if o := svc.Owners().Owners("audit"); !slices.Equal(o, []string{ownerIdentity}) {
		t.Errorf("owners(audit) after the move = %v", o)
	}

	// Now replication is the one refused.
	if err := cm.apply(repl); !errors.Is(err, server.ErrTableClaimed) {
		t.Fatalf("replication onto an identity-owned table: err = %v, want ErrTableClaimed", err)
	}
	if o := svc.Owners().Owners("audit"); !slices.Equal(o, []string{ownerIdentity}) {
		t.Errorf("owners(audit) = %v", o)
	}
}

// TestSyncControlIdentityOwnedTable: the daemon's own path to the data-removing actions does not
// act for the owning identities; "owner" names them and the setting that releases the table.
func TestSyncControlIdentityOwnedTable(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	if _, err := cat.CreateArchiveTable("audit", db.ArchiveConfig{}); err != nil {
		t.Fatal(err)
	}
	owners := server.NewTableOwners()
	if err := owners.ClaimIdentities(ownerIdentity, map[string][]string{"audit": {"auditd@pool.example"}}); err != nil {
		t.Fatal(err)
	}
	sc := &syncController{owners: owners, cat: cat}
	for _, action := range []string{"truncate", "rotate", "retention.set"} {
		req := mkReq(action, "audit")
		if action == "retention.set" {
			req.InsertAttrString("Args", "1 1")
		}
		resp := sc.handle(context.Background(), req)
		if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
			t.Errorf("%s audit through DBSyncControl succeeded, want refused", action)
		}
		if e, _ := resp.EvaluateAttrString("Error"); !strings.Contains(e, "auditd@pool.example") || !strings.Contains(e, "HTCONDORDB_TABLE_AUDIT_OWNER") {
			t.Errorf("%s audit: error = %q", action, e)
		}
	}
	resp := sc.handle(context.Background(), mkReq("owner", "AUDIT"))
	if note, _ := resp.EvaluateAttrString("Note"); !strings.Contains(note, "auditd@pool.example") || !strings.Contains(note, "unset HTCONDORDB_TABLE_AUDIT_OWNER") {
		t.Errorf("owner AUDIT = %q", note)
	}
}
