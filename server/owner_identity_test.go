package server

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	cedarserver "github.com/htcondor/cedar/server"
)

const (
	auditOwner = "auditd@pool.example"
	otherUser  = "alice@pool.example"
)

// authed is a peer that authenticated as user.
func authed(user string) Peer {
	return Peer{User: user, Addr: "192.0.2.7:9618", Authenticated: true}
}

// dialPeer serves one in-memory connection with exactly the options handleSession builds for
// peer at level, and returns a client on it.
func dialPeer(t *testing.T, svc *Service, level Level, peer Peer) *dbrpc.Client {
	t.Helper()
	cp, sp := net.Pipe()
	go func() { _ = svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), svc.ServeOptionsFor(level, peer)) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// newIdentityService opens a service where entries own "audit" and "audit_sources", neither of
// which exists yet.
func newIdentityService(t *testing.T, entries ...string) *Service {
	t.Helper()
	svc, err := New(Config{Dir: t.TempDir(), Authorize: func(_, _, _ string) bool { return true }, DisableMaintenance: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	if err := svc.Owners().ClaimIdentities("identity", map[string][]string{"audit": entries, "audit_sources": entries}); err != nil {
		t.Fatal(err)
	}
	return svc
}

func wantReadOnly(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, dbrpc.ErrTableReadOnly) {
		t.Errorf("%s: err = %v, want ErrTableReadOnly", what, err)
	}
}

// TestIdentityOwnedTable: the owning identity creates, writes and truncates its tables; every
// other identity -- DAEMON included -- is refused each write path with ErrTableReadOnly, and can
// still read and watch them.
func TestIdentityOwnedTable(t *testing.T) {
	svc := newIdentityService(t, auditOwner)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Another identity cannot take the names first.
	for _, level := range []Level{LevelWrite, LevelDaemon} {
		o := dialPeer(t, svc, level, authed(otherUser))
		wantReadOnly(t, level.String()+" CREATE audit_sources", o.CreateTable(ctx, "audit_sources"))
		wantReadOnly(t, level.String()+" CREATE AUDIT_SOURCES", o.CreateTable(ctx, "AUDIT_SOURCES"))
		wantReadOnly(t, level.String()+" create archive audit", o.CreateArchiveTable(ctx, "audit", db.ArchiveConfig{}))
	}

	// The owner, at WRITE, creates both and writes them.
	owner := dialPeer(t, svc, LevelWrite, authed(auditOwner))
	if err := owner.CreateArchiveTable(ctx, "audit", db.ArchiveConfig{}); err != nil {
		t.Fatalf("owner creates archive audit: %v", err)
	}
	if err := owner.CreateTable(ctx, "audit_sources"); err != nil {
		t.Fatalf("owner creates audit_sources: %v", err)
	}
	if err := owner.ArchiveAppend(ctx, "audit", "Event = \"login\"\nSeq = 1"); err != nil {
		t.Errorf("owner appends to audit: %v", err)
	}
	if err := putAd(ctx, owner, "audit_sources", "src1"); err != nil {
		t.Errorf("owner writes audit_sources: %v", err)
	}
	if err := putAd(ctx, owner, "audit_sources", "src2"); err != nil {
		t.Errorf("owner writes audit_sources: %v", err)
	}
	if _, err := owner.DeleteWhereTable(ctx, "audit_sources", `Owner == "nobody"`); err != nil {
		t.Errorf("owner DELETE on audit_sources: %v", err)
	}

	// Every other identity is refused every write path.
	for _, level := range []Level{LevelWrite, LevelAdministrator, LevelDaemon} {
		t.Run(level.String(), func(t *testing.T) {
			o := dialPeer(t, svc, level, authed(otherUser))
			wantReadOnly(t, "ad write", putAd(ctx, o, "audit_sources", "x"))
			_, err := o.DeleteWhereTable(ctx, "audit_sources", "true")
			wantReadOnly(t, "DELETE", err)
			wantReadOnly(t, "archive append", o.ArchiveAppend(ctx, "audit", "Event = \"forged\""))
			wantReadOnly(t, "DROP audit_sources", o.DropTable(ctx, "audit_sources"))
			wantReadOnly(t, "DROP audit", o.DropTable(ctx, "audit"))
			if level == LevelWrite {
				return
			}
			wantReadOnly(t, "convert to memory", o.ConvertTableToMemory(ctx, "audit_sources"))
			for _, action := range []string{"truncate", "rotate"} {
				_, err := o.AdminTable(ctx, "audit", action)
				wantReadOnly(t, "admin "+action, err)
			}
			_, err = o.AdminTable(ctx, "audit", "retention.set", "1", "1")
			wantReadOnly(t, "admin retention.set", err)
			_, err = o.AdminTable(ctx, "audit_sources", "truncate")
			wantReadOnly(t, "admin truncate audit_sources", err)
			// Row-preserving maintenance keeps its usual rules.
			if _, err := o.AdminTable(ctx, "audit", "index.reindex"); err != nil {
				t.Errorf("admin index.reindex: %v", err)
			}
			if level != LevelDaemon {
				return // a snapshot of an unencrypted table needs DAEMON
			}
			var snap bytes.Buffer
			if err := o.SnapshotTable(ctx, "audit_sources", &snap); err != nil {
				t.Fatalf("snapshot audit_sources: %v", err)
			}
			wantReadOnly(t, "restore", o.RestoreTable(ctx, "audit_sources", &snap))
		})
	}

	// Reads are unchanged.
	reader := dialPeer(t, svc, LevelWrite, authed(otherUser))
	if rows, err := reader.QueryTable(ctx, "audit_sources", "true", 0); err != nil || len(rows) != 2 {
		t.Errorf("read audit_sources: %d rows, err %v; want 2", len(rows), err)
	}
	if rows, err := reader.ArchiveQuery(ctx, "audit", "true", 0); err != nil || len(rows) != 1 {
		t.Errorf("read audit: %d rows, err %v; want 1", len(rows), err)
	}
	events, stop, err := reader.WatchTable(ctx, "audit_sources", nil)
	if err != nil {
		t.Fatalf("watch audit_sources: %v", err)
	}
	defer stop()
	if err := putAd(ctx, owner, "audit_sources", "src3"); err != nil {
		t.Fatalf("owner write: %v", err)
	}
	for seen := false; !seen; {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatal("watch closed before the owner's write arrived")
			}
			seen = ev.Key == "src3"
		case <-ctx.Done():
			t.Fatal("owner's write never reached the watch")
		}
	}

	// The owner, at ADMINISTRATOR, removes data.
	admin := dialPeer(t, svc, LevelAdministrator, authed(auditOwner))
	if _, err := admin.AdminTable(ctx, "audit", "truncate"); err != nil {
		t.Errorf("owner truncates audit: %v", err)
	}
	if rows, err := admin.ArchiveQuery(ctx, "audit", "true", 0); err != nil || len(rows) != 0 {
		t.Errorf("after truncate: %d rows, err %v; want 0", len(rows), err)
	}
}

// TestIdentityOwnerUnauthenticated: a peer that did not authenticate never matches, even an entry
// of "*"; an authenticated one does.
func TestIdentityOwnerUnauthenticated(t *testing.T) {
	svc := newIdentityService(t, "*")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for name, peer := range map[string]Peer{
		"unmapped":           {User: cedarserver.UnauthenticatedFQU, Addr: "192.0.2.7:9618"},
		"unproven identity":  {User: auditOwner, Addr: "192.0.2.7:9618"},
		"no identity at all": {},
	} {
		c := dialPeer(t, svc, LevelDaemon, peer)
		wantReadOnly(t, name+" CREATE", c.CreateTable(ctx, "audit_sources"))
	}
	c := dialPeer(t, svc, LevelWrite, authed(otherUser))
	if err := c.CreateTable(ctx, "audit_sources"); err != nil {
		t.Errorf("authenticated peer under \"*\": %v", err)
	}
}

// TestIdentityOwnerMatching: entries match as ALLOW_WRITE user entries do -- globs, the domain
// case-insensitively, an optional host part.
func TestIdentityOwnerMatching(t *testing.T) {
	o := NewTableOwners()
	if err := o.ClaimIdentities("identity", map[string][]string{
		"audit": {"auditd@pool.example", "collector-*@site.example", "ops@pool.example/192.0.2.0/24"},
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		peer Peer
		want bool
	}{
		{authed("auditd@pool.example"), true},
		{authed("auditd@POOL.example"), true},
		{authed("collector-1@site.example"), true},
		{authed("collector-1@other.example"), false},
		{authed("ops@pool.example"), true},
		{Peer{User: "ops@pool.example", Addr: "198.51.100.1:9618", Authenticated: true}, false},
		{authed("mallory@pool.example"), false},
	} {
		if got := o.WriteGate(tc.peer)("AUDIT"); got != tc.want {
			t.Errorf("%+v: writable = %v, want %v", tc.peer, got, tc.want)
		}
	}
	if got := o.Identities("Audit"); len(got) != 3 {
		t.Errorf("Identities = %v", got)
	}
}

// TestIdentityOwnerFollowsRegistry: an open connection sees the owner added, then removed.
func TestIdentityOwnerFollowsRegistry(t *testing.T) {
	svc, err := New(Config{Dir: t.TempDir(), Authorize: func(_, _, _ string) bool { return true }, DisableMaintenance: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := svc.Catalog().CreateTable("audit_sources"); err != nil {
		t.Fatal(err)
	}
	other := dialPeer(t, svc, LevelWrite, authed(otherUser))
	owner := dialPeer(t, svc, LevelWrite, authed(auditOwner))
	if err := putAd(ctx, other, "audit_sources", "a"); err != nil {
		t.Fatalf("unowned: %v", err)
	}
	if err := svc.Owners().ClaimIdentities("identity", map[string][]string{"audit_sources": {auditOwner}}); err != nil {
		t.Fatal(err)
	}
	wantReadOnly(t, "after the owner is added", putAd(ctx, other, "audit_sources", "b"))
	if err := putAd(ctx, owner, "audit_sources", "c"); err != nil {
		t.Errorf("owner: %v", err)
	}
	if err := svc.Owners().ClaimIdentities("identity", nil); err != nil {
		t.Fatal(err)
	}
	if err := putAd(ctx, other, "audit_sources", "d"); err != nil {
		t.Errorf("after the owner is removed: %v", err)
	}
}

// TestIdentityOwnerConflicts: a table has one owner, whether an in-process writer or identities,
// and a refused claim changes nothing.
func TestIdentityOwnerConflicts(t *testing.T) {
	o := NewTableOwners()
	if err := o.Claim("schedd-sync", []string{"jobs"}); err != nil {
		t.Fatal(err)
	}
	err := o.ClaimIdentities("identity", map[string][]string{"JOBS": {auditOwner}, "audit": {auditOwner}})
	if !errors.Is(err, ErrTableClaimed) {
		t.Fatalf("identities claiming jobs: err = %v, want ErrTableClaimed", err)
	}
	if o.Owned("audit") || o.Identities("jobs") != nil {
		t.Error("a refused ClaimIdentities registered something")
	}
	if err := o.ClaimIdentities("identity", map[string][]string{"audit": {auditOwner}}); err != nil {
		t.Fatal(err)
	}
	if err := o.Claim("replication", []string{"Audit"}); !errors.Is(err, ErrTableClaimed) {
		t.Fatalf("replication claiming audit: err = %v, want ErrTableClaimed", err)
	}
	if !o.WriteGate(authed(auditOwner))("audit") {
		t.Error("a refused Claim took the table from its identities")
	}
}
