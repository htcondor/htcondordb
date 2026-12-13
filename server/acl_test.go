package server

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

const (
	ownerUser = "iri@ap.example"
	bobUser   = "bob@ap.example"
	adminUser = "admin@ap.example"
	daemonID  = "condor@ap.example"
)

// aclService opens a service with tables "unowned", "svc" (config-owned by ownerUser), "mirror"
// (owned by an in-process writer) and "claimed", with Authorize admitting every level.
func aclService(t *testing.T) *Service {
	t.Helper()
	svc, err := New(Config{Dir: t.TempDir(), Authorize: func(_, _, _ string) bool { return true }, DisableMaintenance: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	for _, name := range []string{"unowned", "svc", "mirror", "claimed"} {
		if _, err := svc.Catalog().CreateTable(name); err != nil {
			t.Fatal(err)
		}
	}
	svc.Owners().Set("schedd-sync", []string{"mirror"})
	if err := svc.Owners().ClaimIdentities("identity", map[string][]string{"svc": {ownerUser}}); err != nil {
		t.Fatal(err)
	}
	return svc
}

// apply decides st as caller and stores its records, as the DBTableACL controller does.
func apply(t *testing.T, a *TableACLs, st ACLStatement, caller ACLCaller) ([]ACLChange, error) {
	t.Helper()
	changes, err := a.Decide(st, caller, time.Unix(1_800_000_000, 0).UTC(), nil)
	if err != nil {
		return nil, err
	}
	recs := map[string]*ACLRecord{}
	for _, r := range a.Records() {
		recs[foldTable(r.Table)] = r
	}
	for _, c := range changes {
		if c.After != nil {
			recs[foldTable(c.Table)] = c.After
		}
	}
	all := make([]*ACLRecord, 0, len(recs))
	for _, r := range recs {
		all = append(all, r)
	}
	mode, problem := a.Finalization()
	if err := a.SetStored(StoredInput{Mode: mode, Problem: problem, Records: all, Impersonations: a.Impersonations()}); err != nil {
		t.Fatal(err)
	}
	return changes, nil
}

func mustApply(t *testing.T, a *TableACLs, st ACLStatement, caller ACLCaller) []ACLChange {
	t.Helper()
	c, err := apply(t, a, st, caller)
	if err != nil {
		t.Fatalf("%+v as %s: %v", st, caller.Peer.Acting.User, err)
	}
	return c
}

func as(level Level, user string) ACLCaller { return ACLCaller{Level: level, Peer: authed(user)} }

func grant(privs Privilege, table string, principals ...string) ACLStatement {
	return ACLStatement{Kind: ACLGrant, Tables: []string{table}, Privileges: privs, Principals: principals}
}

func revoke(privs Privilege, table string, principals ...string) ACLStatement {
	return ACLStatement{Kind: ACLRevoke, Tables: []string{table}, Privileges: privs, Principals: principals}
}

func wantCode(t *testing.T, what string, err error, code string) {
	t.Helper()
	var ae *ACLError
	if !errors.As(err, &ae) || ae.Code != code {
		t.Errorf("%s: err = %v, want code %s", what, err, code)
	}
}

// legacyOptions is what a connection got before table ACLs: the level's options and the owner
// gate for every write.
type accessRow struct {
	Level, Peer, Table                      string
	RO, Priv, Dmn, Admin, DDL               bool
	Select, Insert, Update, Delete, Decrypt bool
}

func (r accessRow) String() string {
	b := func(v bool) string {
		if v {
			return "1"
		}
		return "0"
	}
	return fmt.Sprintf("%-13s %-22s %-8s ro=%s priv=%s dmn=%s adm=%s ddl=%s sel=%s ins=%s upd=%s del=%s dec=%s",
		r.Level, r.Peer, r.Table, b(r.RO), b(r.Priv), b(r.Dmn), b(r.Admin), b(r.DDL),
		b(r.Select), b(r.Insert), b(r.Update), b(r.Delete), b(r.Decrypt))
}

var parityPeers = map[string]Peer{
	"owner":         authed(ownerUser),
	"other":         authed(bobUser),
	"unauth-owner":  NewPeer("", ownerUser, "192.0.2.7:9618", false),
	"granted-sess":  NewPeer("sid-1", "", "", false),
	"no-identity":   {},
	"owner-sess":    NewPeer("sid-1", ownerUser, "192.0.2.7:9618", true),
	"other-sess":    NewPeer("sid-2", bobUser, "192.0.2.7:9618", true),
	"case-variant":  authed("iri@AP.EXAMPLE"),
	"other-domain":  authed("iri@other.example"),
	"admin":         authed(adminUser),
	"unmapped-user": NewPeer("", "unauthenticated@unmapped", "192.0.2.7:9618", false),
}

var parityTables = []string{"unowned", "svc", "SVC", "mirror", "missing", "htcondordb_x_existing"}

// parityRows computes every connection's options over the matrix.
func parityRows(svc *Service) []accessRow {
	var rows []accessRow
	names := make([]string, 0, len(parityPeers))
	for n := range parityPeers {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, level := range []Level{LevelRead, LevelWrite, LevelAdministrator, LevelDaemon} {
		for _, pn := range names {
			opts := svc.ServeOptionsFor(level, parityPeers[pn])
			for _, tb := range parityTables {
				acc := opts.TableAccess(tb)
				rows = append(rows, accessRow{
					Level: level.String(), Peer: pn, Table: tb,
					RO: opts.ReadOnly, Priv: opts.IncludePrivate, Dmn: opts.Privileged, Admin: opts.Administrator,
					DDL: opts.TableWritable(tb), Select: acc.Select, Insert: acc.Insert, Update: acc.Update,
					Delete: acc.Delete, Decrypt: acc.Decrypt,
				})
			}
		}
	}
	return rows
}

func parityService(t *testing.T) *Service {
	svc := aclService(t)
	if _, err := svc.Catalog().CreateTable("htcondordb_x_existing"); err != nil {
		t.Fatal(err)
	}
	svc.Owners().GrantSession("sid-1", "schedd-sync")
	return svc
}

// TestACLParityGolden: with nothing configured, every level's options and every gate's answer equal
// what a connection got before table ACLs -- the level's options from serveOptionsFor and the owner
// gate (TableOwners.WriteGate) for every write, every table readable, nothing decrypted -- and the
// whole matrix matches testdata/acl_parity.golden. With enforcement off and stored records present,
// the answers are the same.
func TestACLParityGolden(t *testing.T) {
	svc := parityService(t)
	rows := parityRows(svc)

	// Against the pre-ACL computation, independently.
	checked := 0
	for _, r := range rows {
		var level Level
		switch r.Level {
		case "READ":
			level = LevelRead
		case "WRITE":
			level = LevelWrite
		case "ADMINISTRATOR":
			level = LevelAdministrator
		default:
			level = LevelDaemon
		}
		base := serveOptionsFor(level)
		old := svc.Owners().WriteGate(parityPeers[r.Peer])(r.Table)
		if strings.HasPrefix(r.Table, ReservedPrefix) {
			old = true // an existing table with the prefix keeps working
		}
		want := accessRow{Level: r.Level, Peer: r.Peer, Table: r.Table,
			RO: base.ReadOnly, Priv: base.IncludePrivate, Dmn: base.Privileged, Admin: base.Administrator,
			DDL: old, Select: true, Insert: old, Update: old, Delete: old}
		if r != want {
			t.Errorf("parity:\n got %s\nwant %s", r, want)
		}
		checked++
	}
	if want := 4 * len(parityPeers) * len(parityTables); checked != want {
		t.Fatalf("checked %d rows, want %d", checked, want)
	}

	var b strings.Builder
	for _, r := range rows {
		b.WriteString(r.String())
		b.WriteByte('\n')
	}
	golden := filepath.Join("testdata", "acl_parity.golden")
	if os.Getenv("UPDATE_GOLDEN") != "" {
		if err := os.WriteFile(golden, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatalf("reading %s (UPDATE_GOLDEN=1 writes it): %v", golden, err)
	}
	if b.String() != string(want) {
		t.Errorf("parity matrix differs from %s", golden)
	}

	// Safe mode with stored records present: the same answers.
	svc2 := parityService(t)
	a := svc2.ACLs()
	mustApply(t, a, revoke(PrivAll, "unowned", PrincipalPublic), as(LevelDaemon, daemonID))
	mustApply(t, a, grant(PrivAll|PrivDecrypt, "svc", bobUser), as(LevelDaemon, daemonID))
	mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals,
		Principals: []string{bobUser}}, as(LevelAdministrator, adminUser))
	cfg := a.Config()
	cfg.Enforce = false
	if err := a.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	var b2 strings.Builder
	for _, r := range parityRows(svc2) {
		b2.WriteString(r.String())
		b2.WriteByte('\n')
	}
	if b2.String() != string(want) {
		t.Errorf("safe mode with stored records: matrix differs from %s", golden)
	}
	// And with enforcement back on, the records apply (the matrix changes).
	cfg.Enforce = true
	_ = a.SetConfig(cfg)
	var b3 strings.Builder
	for _, r := range parityRows(svc2) {
		b3.WriteString(r.String())
		b3.WriteByte('\n')
	}
	if b3.String() == string(want) {
		t.Error("enforcement on with stored records: matrix unchanged; the records are not applied")
	}
}

// TestACLPrivilegeEnforcement exercises each privilege per level and operation through a real
// dbrpc connection.
func TestACLPrivilegeEnforcement(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	dmn := as(LevelDaemon, daemonID)

	owner := dialPeer(t, svc, LevelWrite, authed(ownerUser))
	if err := putAd(ctx, owner, "svc", "k1"); err != nil {
		t.Fatalf("owner writes its table: %v", err)
	}

	// Default: bob reads svc, cannot write it.
	bob := dialPeer(t, svc, LevelWrite, authed(bobUser))
	if _, err := bob.QueryTable(ctx, "svc", "true", 0); err != nil {
		t.Fatalf("bob reads svc by default: %v", err)
	}
	wantReadOnly(t, "bob inserts svc by default", putAd(ctx, bob, "svc", "k2"))

	// GRANT INSERT to bob: a new key, yes; replacing k1 (UPDATE), no; DELETE, no; DROP, no.
	mustApply(t, a, grant(PrivInsert, "svc", bobUser), as(LevelWrite, ownerUser))
	if err := putAd(ctx, bob, "svc", "k2"); err != nil {
		t.Errorf("bob inserts a new key with INSERT: %v", err)
	}
	wantReadOnly(t, "bob replaces k1 without UPDATE", putAd(ctx, bob, "svc", "k1"))
	if _, err := bob.DeleteWhereTable(ctx, "svc", "true"); !errors.Is(err, dbrpc.ErrTableReadOnly) {
		t.Errorf("bob DeleteWhere without DELETE: %v", err)
	}
	wantReadOnly(t, "bob drops svc", bob.DropTable(ctx, "svc"))

	// UPDATE then lets the replace through; DELETE the delete.
	mustApply(t, a, grant(PrivUpdate|PrivDelete, "svc", bobUser), as(LevelWrite, ownerUser))
	if err := putAd(ctx, bob, "svc", "k1"); err != nil {
		t.Errorf("bob replaces with UPDATE: %v", err)
	}
	tx, err := bob.BeginTable(ctx, "svc")
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.DestroyClassAd(ctx, "k2"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Errorf("bob deletes with DELETE: %v", err)
	}

	// A READ connection is still read-only whatever it is granted.
	bobRead := dialPeer(t, svc, LevelRead, authed(bobUser))
	if err := putAd(ctx, bobRead, "svc", "k9"); err == nil {
		t.Error("a READ connection wrote with a grant: a privilege raised its level")
	}

	// REVOKE SELECT FROM PUBLIC: bob is refused reads with ErrTableNotReadable; the owner reads.
	mustApply(t, a, revoke(PrivSelect, "svc", PrincipalPublic), as(LevelWrite, ownerUser))
	if _, err := bob.QueryTable(ctx, "svc", "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("bob reads svc after REVOKE SELECT FROM PUBLIC: %v, want ErrTableNotReadable", err)
	}
	if _, err := owner.QueryTable(ctx, "svc", "true", 0); err != nil {
		t.Errorf("owner reads its table: %v", err)
	}
	// DAEMON reads every table.
	if _, err := dialPeer(t, svc, LevelDaemon, authed(daemonID)).QueryTable(ctx, "svc", "true", 0); err != nil {
		t.Errorf("DAEMON reads svc: %v", err)
	}
	// ADMINISTRATOR is not a superuser.
	if _, err := dialPeer(t, svc, LevelAdministrator, authed(adminUser)).QueryTable(ctx, "svc", "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("ADMINISTRATOR reads svc without SELECT: %v", err)
	}
	// The listing hides it from bob.
	tables, err := bob.Tables(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(tables, "svc") || !slices.Contains(tables, "unowned") {
		t.Errorf("bob's listing = %v: want unowned and not svc", tables)
	}
	// An unowned table made private by an administrator.
	mustApply(t, a, revoke(PrivAll, "unowned", PrincipalPublic), as(LevelAdministrator, adminUser))
	wantReadOnly(t, "bob inserts unowned after REVOKE ALL", putAd(ctx, bob, "unowned", "x"))
	_ = dmn
}

// TestACLDecrypt: DECRYPT shows private attributes on that table only, and only DAEMON grants it.
func TestACLDecrypt(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	d := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	for _, tb := range []string{"unowned", "claimed"} {
		tx, err := d.BeginTable(ctx, tb)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.NewClassAd(ctx, "k", `Owner = "alice"; ClaimId = "secret-claim"`); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	sees := func(c *dbrpc.Client, tb string) bool {
		t.Helper()
		ads, err := c.QueryTable(ctx, tb, "true", 0)
		if err != nil {
			t.Fatalf("query %s: %v", tb, err)
		}
		return len(ads) == 1 && strings.Contains(ads[0], "secret-claim")
	}
	bob := dialPeer(t, svc, LevelWrite, authed(bobUser))
	if sees(bob, "unowned") {
		t.Fatal("bob sees a private attribute with no DECRYPT")
	}
	_, err := apply(t, a, grant(PrivDecrypt, "unowned", bobUser), as(LevelAdministrator, adminUser))
	wantCode(t, "ADMINISTRATOR grants DECRYPT", err, CodeNotOwner)
	_, err = apply(t, a, grant(PrivDecrypt, "unowned", bobUser), as(LevelWrite, bobUser))
	wantCode(t, "WRITE grants DECRYPT", err, CodeNotOwner)
	mustApply(t, a, grant(PrivDecrypt, "unowned", bobUser), as(LevelDaemon, daemonID))
	if !sees(bob, "unowned") {
		t.Error("bob does not see the private attribute with DECRYPT")
	}
	if sees(bob, "claimed") {
		t.Error("DECRYPT on unowned shows private attributes on another table")
	}
	if !sees(d, "claimed") {
		t.Error("DAEMON does not see private attributes")
	}
	// ALL does not include DECRYPT.
	mustApply(t, a, grant(PrivAll, "claimed", bobUser), as(LevelAdministrator, adminUser))
	if sees(bob, "claimed") {
		t.Error("GRANT ALL gave DECRYPT")
	}
	// Local root may grant it too.
	mustApply(t, a, grant(PrivDecrypt, "claimed", bobUser), ACLCaller{Level: LevelRead, Peer: authed("root@ap.example"), LocalRoot: true})
	if !sees(bob, "claimed") {
		t.Error("local root's DECRYPT grant not applied")
	}
}

// TestACLDecide covers who may run each statement.
func TestACLDecide(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()

	type tc struct {
		name   string
		st     ACLStatement
		caller ACLCaller
		code   string // "" = allowed
	}
	cases := []tc{
		{"owner grants on its table", grant(PrivSelect, "svc", bobUser), as(LevelWrite, ownerUser), ""},
		{"owner at READ may not", grant(PrivSelect, "svc", bobUser), as(LevelRead, ownerUser), CodeNotOwner},
		{"other may not grant", grant(PrivSelect, "svc", bobUser), as(LevelWrite, bobUser), CodeNotOwner},
		{"admin grants anywhere", grant(PrivSelect, "unowned", bobUser), as(LevelAdministrator, adminUser), ""},
		{"nobody grants INSERT on a daemon-owned table", grant(PrivInsert, "mirror", bobUser), as(LevelDaemon, daemonID), CodeDaemonOwned},
		{"SELECT on a daemon-owned table is grantable", revoke(PrivSelect, "mirror", PrincipalPublic), as(LevelAdministrator, adminUser), ""},
		{"owner to principals needs admin", ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals, Principals: []string{bobUser}}, as(LevelWrite, bobUser), CodeNotOwner},
		{"config owner is not changed by SQL", ACLStatement{Kind: ACLOwner, Tables: []string{"svc"}, OwnerTo: OwnerToPrincipals, Principals: []string{bobUser}}, as(LevelDaemon, daemonID), CodeConfigControlled},
		{"daemon-owned owner is not changed", ACLStatement{Kind: ACLOwner, Tables: []string{"mirror"}, OwnerTo: OwnerToNone}, as(LevelDaemon, daemonID), CodeDaemonOwned},
		{"PUBLIC cannot own", ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals, Principals: []string{"PUBLIC"}}, as(LevelDaemon, daemonID), CodeBadRequest},
		{"table_acls is the daemon's", grant(PrivSelect, TableACLsTable, bobUser), as(LevelDaemon, daemonID), CodeDaemonOwned},
		{"catalog table is the daemon's", grant(PrivSelect, CatalogACL, bobUser), as(LevelDaemon, daemonID), CodeDaemonOwned},
		{"no privilege", ACLStatement{Kind: ACLGrant, Tables: []string{"unowned"}, Principals: []string{bobUser}}, as(LevelDaemon, daemonID), CodeBadRequest},
		{"empty principal", grant(PrivSelect, "unowned", " "), as(LevelDaemon, daemonID), CodeBadRequest},
		{"CURRENT_USER unauthenticated", grant(PrivSelect, "unowned", PrincipalCurrentUser), ACLCaller{Level: LevelDaemon, Peer: NewPeer("", "x@y", "", false)}, CodeBadRequest},
	}
	for _, c := range cases {
		_, err := a.Decide(c.st, c.caller, time.Now(), nil)
		if c.code == "" {
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
			}
			continue
		}
		wantCode(t, c.name, err, c.code)
	}

	// Locked: the owner may no longer change it; ADMINISTRATOR, DAEMON and local root may.
	cfg := a.Config()
	cfg.Locked = []string{"svc"}
	if err := a.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	_, err := a.Decide(grant(PrivSelect, "svc", bobUser), as(LevelWrite, ownerUser), time.Now(), nil)
	wantCode(t, "owner on a locked table", err, CodeLocked)
	for _, c := range []ACLCaller{as(LevelAdministrator, adminUser), as(LevelDaemon, daemonID),
		{Level: LevelRead, Peer: authed("root@ap.example"), LocalRoot: true}} {
		if _, err := a.Decide(grant(PrivSelect, "svc", bobUser), c, time.Now(), nil); err != nil {
			t.Errorf("%s on a locked table: %v", c.Level, err)
		}
	}

	// Revision mismatch.
	mustApply(t, a, grant(PrivSelect, "unowned", bobUser), as(LevelDaemon, daemonID))
	st := grant(PrivInsert, "unowned", bobUser)
	st.ExpectRevision = 7
	_, err = a.Decide(st, as(LevelDaemon, daemonID), time.Now(), nil)
	wantCode(t, "stale revision", err, CodeRevisionMismatch)
	st.ExpectRevision = 1
	if _, err := a.Decide(st, as(LevelDaemon, daemonID), time.Now(), nil); err != nil {
		t.Errorf("current revision: %v", err)
	}

	// The narrow gate is asked only for statements that narrow reads.
	gateErr := &ACLError{Code: CodeMemberNotReady, Msg: "member x"}
	asked := 0
	gate := func() error { asked++; return gateErr }
	if _, err := a.Decide(revoke(PrivSelect, "unowned", PrincipalPublic), as(LevelDaemon, daemonID), time.Now(), gate); !errors.Is(err, gateErr) {
		t.Errorf("REVOKE SELECT with the gate closed: %v", err)
	}
	if _, err := a.Decide(grant(PrivDecrypt, "unowned", bobUser), as(LevelDaemon, daemonID), time.Now(), gate); !errors.Is(err, gateErr) {
		t.Errorf("GRANT DECRYPT with the gate closed: %v", err)
	}
	if _, err := a.Decide(grant(PrivInsert, "unowned", bobUser), as(LevelDaemon, daemonID), time.Now(), gate); err != nil {
		t.Errorf("GRANT INSERT with the gate closed: %v", err)
	}
	if asked != 2 {
		t.Errorf("gate asked %d times, want 2", asked)
	}
}

// TestACLFirstGrantCopiesDefault: the first GRANT/REVOKE stores the default and applies to it.
func TestACLFirstGrantCopiesDefault(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	ch := mustApply(t, a, grant(PrivSelect, "svc", bobUser), as(LevelWrite, ownerUser))
	if len(ch) != 1 || ch[0].Before != nil {
		t.Fatalf("changes = %+v", ch)
	}
	got := map[string]Privilege{}
	for p, g := range ch[0].After.Grants {
		got[p] = g.Privileges
	}
	// svc's owner comes from the config, so its rights are not stored; it keeps them.
	want := map[string]Privilege{PrincipalPublic: PrivSelect, bobUser: PrivSelect}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("stored grants = %v, want %v", got, want)
	}
	if acc := a.AccessFor(LevelWrite, authed(ownerUser))("svc"); !acc.Insert || !acc.Delete {
		t.Errorf("the config owner lost its rights: %+v", acc)
	}
	if ch[0].After.Revision != 1 || ch[0].After.ChangedBy != ownerUser {
		t.Errorf("revision %d by %q", ch[0].After.Revision, ch[0].After.ChangedBy)
	}
	// A no-op grant changes nothing.
	ch = mustApply(t, a, grant(PrivSelect, "svc", bobUser), as(LevelWrite, ownerUser))
	if ch[0].After != nil {
		t.Errorf("repeating a grant changed the record: %+v", ch[0].After)
	}
	// REVOKE ALL FROM PUBLIC on an unowned table makes it private.
	ch = mustApply(t, a, revoke(PrivAll, "unowned", PrincipalPublic), as(LevelAdministrator, adminUser))
	if len(ch[0].After.Grants) != 0 {
		t.Errorf("grants after REVOKE ALL FROM PUBLIC = %v", ch[0].After.Grants)
	}
}

// TestACLClaims: first claim wins; a repeat is a no-op; the knobs and the lock decide who may claim.
func TestACLClaims(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	claim := func(table string) ACLStatement {
		return ACLStatement{Kind: ACLOwner, Tables: []string{table}, OwnerTo: OwnerToSessionUser}
	}
	ch := mustApply(t, a, claim("iri_new"), as(LevelWrite, ownerUser))
	if ch[0].After == nil || !slices.Equal(ch[0].After.Owner, []string{ownerUser}) {
		t.Fatalf("claim: %+v", ch[0].After)
	}
	ch = mustApply(t, a, claim("iri_new"), as(LevelWrite, ownerUser))
	if ch[0].After != nil {
		t.Error("a repeated claim wrote a record")
	}
	_, err := apply(t, a, claim("iri_new"), as(LevelWrite, bobUser))
	wantCode(t, "second claimer", err, CodeNotOwner)
	if err != nil && strings.Contains(err.Error(), ownerUser) {
		t.Error("the refusal names the owner's identity to a non-admin")
	}
	_, err = apply(t, a, claim("mirror"), as(LevelWrite, bobUser))
	wantCode(t, "claim a daemon-owned table", err, CodeDaemonOwned)
	_, err = apply(t, a, claim("unowned"), as(LevelRead, bobUser))
	wantCode(t, "claim at READ", err, CodeClaimNotAllowed)
	_, err = apply(t, a, claim("unowned"), ACLCaller{Level: LevelWrite, Peer: NewPeer("", bobUser, "", false)})
	wantCode(t, "unauthenticated claim", err, CodeClaimNotAllowed)
	// A config owner claiming its own table is a no-op success; anyone else is ConfigControlled.
	if ch := mustApply(t, a, claim("svc"), as(LevelWrite, ownerUser)); ch[0].After != nil {
		t.Error("config owner's claim wrote a record")
	}
	_, err = apply(t, a, claim("svc"), as(LevelWrite, bobUser))
	wantCode(t, "claim a config-owned table", err, CodeConfigControlled)

	cfg := a.Config()
	cfg.ClaimTables = []string{"iri_*"}
	cfg.Claim = []string{"*@ap.example"}
	cfg.Locked = []string{"iri_locked"}
	if err := a.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	_, err = apply(t, a, claim("other_table"), as(LevelWrite, bobUser))
	wantCode(t, "claim outside CLAIM_TABLES", err, CodeClaimNotAllowed)
	_, err = apply(t, a, claim("iri_x"), as(LevelWrite, "eve@elsewhere.example"))
	wantCode(t, "claim by an identity outside CLAIM", err, CodeClaimNotAllowed)
	_, err = apply(t, a, claim("iri_locked"), as(LevelWrite, bobUser))
	wantCode(t, "claim a locked table", err, CodeLocked)
	cfg.Claim = nil
	_ = a.SetConfig(cfg)
	_, err = apply(t, a, claim("iri_y"), as(LevelWrite, bobUser))
	wantCode(t, "claims disabled", err, CodeClaimNotAllowed)

	// The claimer owns the table: DDL and the default grants follow.
	acc := a.AccessFor(LevelWrite, authed(ownerUser))("iri_new")
	if !acc.Insert || !acc.Update || !acc.Delete || !acc.Select {
		t.Errorf("claimer's access = %+v", acc)
	}
	if !a.DDLGateFor(LevelWrite, authed(ownerUser))("iri_new") || a.DDLGateFor(LevelWrite, authed(bobUser))("iri_new") {
		t.Error("DDL gate does not follow the stored owner")
	}
	acc = a.AccessFor(LevelWrite, authed(bobUser))("iri_new")
	if acc.Insert || !acc.Select {
		t.Errorf("non-owner's access to a claimed table = %+v", acc)
	}
	// The owner releases it.
	ch = mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"iri_new"}, OwnerTo: OwnerToNone}, as(LevelWrite, ownerUser))
	if ch[0].After == nil || len(ch[0].After.Owner) != 0 {
		t.Errorf("release: %+v", ch[0].After)
	}
}

// TestACLSafeMode: HTCONDORDB_ACL_ENFORCE=false ignores stored records, refuses ACL statements to
// all but DAEMON and local root, and keeps the records for when it is turned back on.
func TestACLSafeMode(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	mustApply(t, a, revoke(PrivSelect, "unowned", PrincipalPublic), as(LevelAdministrator, adminUser))
	if a.AccessFor(LevelWrite, authed(bobUser))("unowned").Select {
		t.Fatal("revoke not applied")
	}
	cfg := a.Config()
	cfg.Enforce = false
	_ = a.SetConfig(cfg)
	if !a.AccessFor(LevelWrite, authed(bobUser))("unowned").Select {
		t.Error("safe mode applies a stored record")
	}
	if a.ReadNarrowed() {
		t.Error("safe mode reports read-narrowing rules")
	}
	_, err := apply(t, a, grant(PrivSelect, "unowned", PrincipalPublic), as(LevelAdministrator, adminUser))
	wantCode(t, "ADMINISTRATOR in safe mode", err, CodeEnforcementOff)
	mustApply(t, a, grant(PrivSelect, "unowned", bobUser), as(LevelDaemon, daemonID))
	mustApply(t, a, grant(PrivInsert, "unowned", bobUser), ACLCaller{Level: LevelRead, Peer: authed("root@ap.example"), LocalRoot: true})
	if r := a.Record("unowned"); r == nil || r.Revision != 3 {
		t.Errorf("record kept and edited in safe mode: %+v", r)
	}
	cfg.Enforce = true
	_ = a.SetConfig(cfg)
	if !a.AccessFor(LevelWrite, authed(bobUser))("unowned").Select || a.AccessFor(LevelWrite, authed("carol@ap.example"))("unowned").Select {
		t.Error("records not restored when enforcement is turned back on")
	}
	if !a.ReadNarrowed() {
		t.Error("ReadNarrowed false with PUBLIC lacking SELECT")
	}
}

// TestACLStoredModes: an unfinalized table_acls is ignored, as a daemon without table ACLs ignores
// it; an unverified one applies nothing and refuses, below DAEMON, every table its rows name (all
// tables when a row names none). Statements are refused in both.
func TestACLStoredModes(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	rec := &ACLRecord{Table: "unowned", Grants: map[string]Grant{}}
	if err := a.SetStored(StoredInput{Mode: StoredUnfinalized, Problem: "not finalized", Records: []*ACLRecord{rec}}); err != nil {
		t.Fatal(err)
	}
	if !a.AccessFor(LevelWrite, authed(bobUser))("unowned").Select {
		t.Error("a record of an unfinalized table_acls applied")
	}
	_, err := a.Decide(grant(PrivSelect, "unowned", bobUser), as(LevelDaemon, daemonID), time.Now(), nil)
	wantCode(t, "statement before finalization", err, CodeNotFinalized)

	if err := a.SetStored(StoredInput{Mode: StoredUnverified, Problem: "marker missing", Named: []string{"Unowned"}}); err != nil {
		t.Fatal(err)
	}
	for _, level := range []Level{LevelRead, LevelWrite, LevelAdministrator} {
		if acc := a.AccessFor(level, authed(bobUser))("unowned"); acc.Select || acc.Insert || acc.Update || acc.Delete || acc.Decrypt {
			t.Errorf("%s on a table an unverified table_acls names: %+v", level, acc)
		}
		if a.DDLGateFor(level, authed(adminUser))("unowned") {
			t.Errorf("%s may reshape a table an unverified table_acls names", level)
		}
	}
	if acc := a.AccessFor(LevelDaemon, authed(daemonID))("unowned"); !acc.Select {
		t.Error("DAEMON lost a table an unverified table_acls names")
	}
	if !a.AccessFor(LevelRead, authed(bobUser))("claimed").Select {
		t.Error("a table the rows do not name was refused")
	}
	if !a.TableNarrowed("unowned") || a.TableNarrowed("claimed") {
		t.Error("TableNarrowed does not follow the unverified rows")
	}
	_, err = a.Decide(grant(PrivSelect, "unowned", bobUser), as(LevelDaemon, daemonID), time.Now(), nil)
	wantCode(t, "statement while unverified", err, CodeNotFinalized)
	found := false
	for _, f := range a.Lint() {
		found = found || f.Check == "not-finalized"
	}
	if !found {
		t.Error("lint does not report table ACLs not finalized")
	}
	if err := a.SetStored(StoredInput{Mode: StoredUnverified, Problem: "unreadable row", All: true}); err != nil {
		t.Fatal(err)
	}
	if a.AccessFor(LevelRead, authed(bobUser))("claimed").Select {
		t.Error("a row naming no table did not refuse every table")
	}
	// Safe mode ignores stored state altogether.
	cfg := a.Config()
	cfg.Enforce = false
	if err := a.SetConfig(cfg); err != nil {
		t.Fatal(err)
	}
	if !a.AccessFor(LevelRead, authed(bobUser))("claimed").Select {
		t.Error("safe mode still refuses tables an unverified table_acls names")
	}
}

// TestACLRecordRoundTrip: a record survives its row encoding.
func TestACLRecordRoundTrip(t *testing.T) {
	at := time.Unix(1_800_000_000, 0).UTC()
	r := &ACLRecord{Table: "Iri_Jobs", Owner: []string{"iri@ap.example", "ops@*"}, OwnerBy: "x", OwnerAt: at,
		Grants: map[string]Grant{PrincipalPublic: {Privileges: PrivSelect, By: "a", At: at},
			"bob@ap.example": {Privileges: PrivAll | PrivDecrypt, By: "b", At: at}},
		Revision: 4, ChangedBy: "s", ChangedByActing: "s", ChangedAt: at}
	got, err := ParseACLRecord(r.Ad())
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", r) {
		t.Errorf("round trip:\n got %+v\nwant %+v", got, r)
	}
	empty := &ACLRecord{Table: "t", Grants: map[string]Grant{}}
	got, err = ParseACLRecord(empty.Ad())
	if err != nil || got.Grants == nil || len(got.Grants) != 0 {
		t.Errorf("empty grants round trip: %+v %v", got, err)
	}
	nog := &ACLRecord{Table: "t"}
	if got, _ = ParseACLRecord(nog.Ad()); got.Grants != nil {
		t.Error("no stored grants decoded as stored")
	}
}

// TestACLCatalogTables: the catalog tables are readable through a connection, lint only at
// ADMINISTRATOR and DAEMON, and none of them takes a write.
func TestACLCatalogTables(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustApply(t, a, grant(PrivSelect, "unowned", bobUser), as(LevelAdministrator, adminUser))
	bob := dialPeer(t, svc, LevelRead, authed(bobUser))
	ads, err := bob.QueryTable(ctx, CatalogACL, `Table == "unowned" && Principal == "bob@ap.example"`, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ads) != 1 || !strings.Contains(ads[0], `"stored"`) {
		t.Errorf("htcondordb_acl rows for bob = %v", ads)
	}
	ads, err = bob.QueryTable(ctx, CatalogACL, `Table == "mirror" && Privilege == "OWNER"`, 0)
	if err != nil || len(ads) != 1 || !strings.Contains(ads[0], "schedd-sync") {
		t.Errorf("mirror's daemon owner row = %v, %v", ads, err)
	}
	ads, err = bob.QueryTable(ctx, CatalogACL, `Table == "svc" && Privilege == "OWNER"`, 0)
	if err != nil || len(ads) != 1 || !strings.Contains(ads[0], `"config"`) {
		t.Errorf("svc's config owner row = %v, %v", ads, err)
	}
	for _, tb := range []string{CatalogPolicies, CatalogRLS, CatalogImpersonation} {
		if ads, err := bob.QueryTable(ctx, tb, "true", 0); err != nil || len(ads) != 0 {
			t.Errorf("%s = %v, %v", tb, ads, err)
		}
	}
	if _, err := bob.QueryTable(ctx, CatalogACLLint, "true", 0); err == nil {
		t.Error("a READ session reads htcondordb_acl_lint")
	}
	// Catalog tables are read by name and never listed: a listing is what a follower copies.
	if listed, err := bob.Tables(ctx); err != nil || slices.ContainsFunc(listed, IsCatalogTable) || !slices.Contains(listed, "unowned") {
		t.Errorf("READ listing = %v, %v: want the catalog's tables and no catalog table", listed, err)
	}
	if _, ok := a.CatalogFor(LevelWrite).Rows(CatalogACLLint); ok {
		t.Error("the catalog serves lint rows below ADMINISTRATOR")
	}
	if acc := a.AccessFor(LevelDaemon, authed(daemonID))("htcondordb_new"); acc.Insert || acc.Update || acc.Delete {
		t.Errorf("row writes to a reserved new name: %+v", acc)
	}
	admin := dialPeer(t, svc, LevelAdministrator, authed(adminUser))
	if _, err := admin.QueryTable(ctx, CatalogACLLint, "true", 0); err != nil {
		t.Errorf("ADMINISTRATOR reads htcondordb_acl_lint: %v", err)
	}
	dmn := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	wantReadOnly(t, "DAEMON writes htcondordb_acl", putAd(ctx, dmn, CatalogACL, "x"))
	wantReadOnly(t, "DAEMON creates htcondordb_new", dmn.CreateTable(ctx, "htcondordb_new"))
	wantReadOnly(t, "DAEMON creates table_acls", dmn.CreateTable(ctx, TableACLsTable))
}

// TestACLShowRecreates: `.acl` prints the stored part as statements that recreate it; applying
// them to a fresh registry gives the same owner and privileges. (The statements are parsed by the
// REPL in cmd/htcondordb's round-trip test; here they are checked by shape.)
func TestACLShowRecreates(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals,
		Principals: []string{ownerUser}}, as(LevelAdministrator, adminUser))
	mustApply(t, a, revoke(PrivSelect, "claimed", PrincipalPublic), as(LevelAdministrator, adminUser))
	mustApply(t, a, grant(PrivSelect|PrivInsert, "claimed", bobUser), as(LevelAdministrator, adminUser))
	got := a.Show("claimed")
	for _, want := range []string{
		"ALTER TABLE claimed OWNER TO 'iri@ap.example';",
		"REVOKE ALL ON claimed FROM PUBLIC, 'iri@ap.example';",
		"GRANT ALL ON claimed TO 'iri@ap.example';",
		"GRANT SELECT, INSERT ON claimed TO 'bob@ap.example';",
		"HTCONDORDB_TABLE_CLAIMED_OWNER = iri@ap.example",
	} {
		if !strings.Contains(got, want) {
			t.Errorf(".acl output lacks %q:\n%s", want, got)
		}
	}
	if s := a.Show("mirror"); !strings.Contains(s, "-- owner: maintained by this daemon (schedd-sync)") {
		t.Errorf(".acl mirror:\n%s", s)
	}
	if s := a.Show("svc"); !strings.Contains(s, "HTCONDORDB_TABLE_SVC_OWNER = iri@ap.example") {
		t.Errorf(".acl svc:\n%s", s)
	}
}

// TestACLExplain answers per operation with the rule that decides it.
func TestACLExplain(t *testing.T) {
	svc, err := New(Config{Authorize: func(perm, _, user string) bool {
		return user == ownerUser && (perm == "WRITE" || perm == "READ")
	}, DisableMaintenance: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	if err := svc.Owners().ClaimIdentities("identity", map[string][]string{"svc": {ownerUser}}); err != nil {
		t.Fatal(err)
	}
	out, err := svc.ExplainAccess(AccessQuestion{User: ownerUser, Table: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"level (ALLOW_*): WRITE", "owner: iri@ap.example (config", "select    YES", "decrypt   NO", "insert    YES", "ddl       YES", "acl       YES"} {
		if !strings.Contains(out, want) {
			t.Errorf("explain lacks %q:\n%s", want, out)
		}
	}
	out, _ = svc.ExplainAccess(AccessQuestion{User: bobUser, Table: "svc", Op: "insert"})
	if !strings.Contains(out, "insert    NO") || strings.Contains(out, "select") {
		t.Errorf("explain bob insert:\n%s", out)
	}
	if _, err := svc.ExplainAccess(AccessQuestion{User: bobUser, Table: "svc", Op: "frobnicate"}); err == nil {
		t.Error("an unknown operation was explained")
	}
}

// TestACLWatchEndsOnChange: a watch open on a table ends when the table's ACL changes.
func TestACLWatchEndsOnChange(t *testing.T) {
	svc := aclService(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	bob := dialPeer(t, svc, LevelWrite, authed(bobUser))
	ch, stop, err := bob.WatchTable(ctx, "unowned", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	d := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	if err := putAd(ctx, d, "unowned", "a"); err != nil {
		t.Fatal(err)
	}
	got := 0
	for got == 0 {
		select {
		case _, ok := <-ch:
			if !ok {
				t.Fatal("watch ended before any change")
			}
			got++
		case <-ctx.Done():
			t.Fatal("no event before the change")
		}
	}
	mustApply(t, svc.ACLs(), grant(PrivDecrypt, "unowned", bobUser), as(LevelDaemon, daemonID))
	if err := putAd(ctx, d, "unowned", "b"); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return // ended, as it should
			}
		case <-ctx.Done():
			t.Fatal("the watch did not end after the table's ACL changed")
		}
	}
}

// TestACLDaemonWatchSurvivesChange: what DAEMON reads does not depend on the ACL, so its watch --
// a follower's replication -- keeps streaming through every kind of ACL statement on the table.
func TestACLDaemonWatchSurvivesChange(t *testing.T) {
	svc := aclService(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	d := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	ch, stop, err := d.WatchTable(ctx, "unowned", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	writer := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	statements := []ACLStatement{
		grant(PrivDecrypt, "unowned", bobUser),
		revoke(PrivSelect, "unowned", PrincipalPublic),
		{Kind: ACLOwner, Tables: []string{"unowned"}, OwnerTo: OwnerToPrincipals, Principals: []string{ownerUser}},
	}
	for i, st := range append([]ACLStatement{{}}, statements...) {
		if i > 0 {
			mustApply(t, svc.ACLs(), st, as(LevelDaemon, daemonID))
		}
		key := fmt.Sprintf("k%d", i)
		if err := putAd(ctx, writer, "unowned", key); err != nil {
			t.Fatal(err)
		}
		for seen := false; !seen; {
			select {
			case ev, ok := <-ch:
				if !ok {
					t.Fatalf("the DAEMON watch ended after statement %d (%+v)", i, st)
				}
				seen = ev.Key == key
			case <-ctx.Done():
				t.Fatalf("no event for %s", key)
			}
		}
	}
}

// TestACLOwnerTransferKeepsDecryptWithDaemon: ALTER TABLE ... OWNER TO moves the old owner's
// privileges to the new owner, except DECRYPT, which only DAEMON grants: it moves only when DAEMON
// or local root makes the transfer.
func TestACLOwnerTransferKeepsDecryptWithDaemon(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToSessionUser}, as(LevelWrite, bobUser))
	mustApply(t, a, grant(PrivDecrypt, "claimed", bobUser), as(LevelDaemon, daemonID))
	mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToSessionUser}, as(LevelAdministrator, adminUser))
	if acc := a.AccessFor(LevelAdministrator, authed(adminUser))("claimed"); acc.Decrypt || !acc.Insert {
		t.Errorf("ADMINISTRATOR took the table: %+v, want its privileges without DECRYPT", acc)
	}
	if a.AccessFor(LevelWrite, authed(bobUser))("claimed").Decrypt {
		t.Error("the old owner kept DECRYPT")
	}
	mustApply(t, a, grant(PrivDecrypt, "claimed", adminUser), as(LevelDaemon, daemonID))
	mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals,
		Principals: []string{"carol@ap.example"}}, as(LevelDaemon, daemonID))
	if !a.AccessFor(LevelWrite, authed("carol@ap.example"))("claimed").Decrypt {
		t.Error("a transfer by DAEMON did not move DECRYPT")
	}
	local := ACLCaller{Level: LevelAdministrator, Peer: authed(adminUser), LocalRoot: true}
	mustApply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals,
		Principals: []string{"dave@ap.example"}}, local)
	if !a.AccessFor(LevelWrite, authed("dave@ap.example"))("claimed").Decrypt {
		t.Error("a transfer by local root did not move DECRYPT")
	}
}

// TestACLOwnerIsNeverAGlob: an owner is an identity, so OWNER TO an entry with a wildcard is
// refused at every level.
func TestACLOwnerIsNeverAGlob(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	for _, p := range []string{"*", "*@ap.example", "bob@*", "bob@ap.example/*.example"} {
		for _, caller := range []ACLCaller{as(LevelAdministrator, adminUser), as(LevelDaemon, daemonID)} {
			_, err := apply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals,
				Principals: []string{p}}, caller)
			wantCode(t, "OWNER TO '"+p+"' as "+caller.Level.String(), err, CodeBadRequest)
		}
	}
	if r := a.Record("claimed"); r != nil && len(r.Owner) > 0 {
		t.Errorf("owner stored: %v", r.Owner)
	}
}

// TestACLRevokeMatchesCaseAsGrants: identity entries match case-insensitively, so a REVOKE (and a
// repeated GRANT) finds a grant whatever case it was written in.
func TestACLRevokeMatchesCaseAsGrants(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	mustApply(t, a, revoke(PrivAll, "unowned", PrincipalPublic), as(LevelDaemon, daemonID))
	mustApply(t, a, grant(PrivSelect, "unowned", "Bob@AP.example"), as(LevelDaemon, daemonID))
	if !a.AccessFor(LevelRead, authed(bobUser))("unowned").Select {
		t.Fatal("a grant to Bob@AP.example does not admit bob@ap.example")
	}
	mustApply(t, a, grant(PrivInsert, "unowned", "BOB@ap.EXAMPLE"), as(LevelDaemon, daemonID))
	if n := len(a.Record("unowned").Grants); n != 1 {
		t.Errorf("a grant in another case added a principal: %v", a.Record("unowned").Grants)
	}
	mustApply(t, a, revoke(PrivAll, "unowned", bobUser), as(LevelDaemon, daemonID))
	if acc := a.AccessFor(LevelWrite, authed(bobUser))("unowned"); acc.Select || acc.Insert {
		t.Errorf("after REVOKE FROM bob@ap.example: %+v; grants %v", acc, a.Record("unowned").Grants)
	}
}

// TestACLClaimByWildcardIdentityRefused: a claim records the claimer's exact identity as the owner;
// an identity holding a wildcard would be stored as a pattern matching others, so it is refused.
func TestACLClaimByWildcardIdentityRefused(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	_, err := apply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToSessionUser},
		as(LevelWrite, "*@ap.example"))
	wantCode(t, "claim by *@ap.example", err, CodeClaimNotAllowed)
	if a.AccessFor(LevelWrite, authed(bobUser))("claimed").Insert != true {
		t.Error("the table stopped being unowned")
	}
	if r := a.Record("claimed"); r != nil && len(r.Owner) > 0 {
		t.Errorf("owner stored: %v", r.Owner)
	}
}

// TestACLDDLOnUnownedTableWithStoredRules: an unowned table with no stored ACL may be reshaped by
// any WRITE session, as before ACLs; once privileges are stored for it, reshaping it -- which
// would drop or re-create the table its rules protect -- needs ADMINISTRATOR.
func TestACLDDLOnUnownedTableWithStoredRules(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	if !a.DDLGateFor(LevelWrite, authed(bobUser))("unowned") {
		t.Fatal("WRITE may not reshape an unowned table with no stored ACL")
	}
	mustApply(t, a, revoke(PrivSelect, "unowned", PrincipalPublic), as(LevelDaemon, daemonID))
	if a.DDLGateFor(LevelWrite, authed(bobUser))("unowned") {
		t.Error("WRITE may reshape an unowned table whose privileges are stored")
	}
	for _, level := range []Level{LevelAdministrator, LevelDaemon} {
		if !a.DDLGateFor(level, authed(adminUser))("unowned") {
			t.Errorf("%s may not reshape an unowned table whose privileges are stored", level)
		}
	}
	ctx := context.Background()
	bob := dialPeer(t, svc, LevelWrite, authed(bobUser))
	wantReadOnly(t, "WRITE drops a table with stored privileges", bob.DropTable(ctx, "unowned"))
	if !a.DDLGateFor(LevelWrite, authed(bobUser))("claimed") {
		t.Error("another unowned table stopped being reshapable")
	}
}

// TestACLTableACLsReadByDaemonOnly: table_acls is read directly only at DAEMON; every other
// session reads the catalog tables, and does not see table_acls listed.
func TestACLTableACLsReadByDaemonOnly(t *testing.T) {
	svc := aclService(t)
	if _, err := svc.Catalog().CreateTable(TableACLsTable); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, level := range []Level{LevelRead, LevelWrite, LevelAdministrator} {
		c := dialPeer(t, svc, level, authed(adminUser))
		if _, err := c.QueryTable(ctx, TableACLsTable, "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
			t.Errorf("%s reads table_acls: err = %v", level, err)
		}
		if listed, _ := c.Tables(ctx); slices.Contains(listed, TableACLsTable) {
			t.Errorf("%s lists table_acls", level)
		}
	}
	d := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	if _, err := d.QueryTable(ctx, TableACLsTable, "true", 0); err != nil {
		t.Errorf("DAEMON reads table_acls: %v", err)
	}
	if listed, _ := d.Tables(ctx); !slices.Contains(listed, TableACLsTable) {
		t.Error("DAEMON does not list table_acls; a follower would not replicate it")
	}
}

// TestACLViewReadsFollowBase: a view starts with PUBLIC SELECT and nothing more; creating one
// needs SELECT on its base; and reads through a view are decided against its base as well, so
// revoking SELECT on the base closes the view too.
func TestACLViewReadsFollowBase(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	ctx := context.Background()
	d := dialPeer(t, svc, LevelDaemon, authed(daemonID))
	if err := putAd(ctx, d, "unowned", "k1"); err != nil {
		t.Fatal(err)
	}
	spec := db.ViewSpec{BaseTable: "unowned", Groups: []db.ViewGroupCol{{Attr: "Owner"}},
		Metrics: []db.ViewMetric{{Func: db.ViewCount, Arg: "*", Alias: "n"}}, Cardinality: 100}
	bob := dialPeer(t, svc, LevelWrite, authed(bobUser))
	if err := bob.CreateView(ctx, "bobview", spec); err != nil {
		t.Fatalf("CreateView over a readable base: %v", err)
	}
	if g := a.Effective("bobview").Grants; len(g) != 1 || g[PrincipalPublic].Privileges != PrivSelect {
		t.Errorf("a new view's ACL = %v, want PUBLIC SELECT only", g)
	}
	if acc := a.AccessFor(LevelWrite, authed(bobUser))("bobview"); !acc.Select || acc.Insert || acc.Update || acc.Delete {
		t.Errorf("a new view's access for a WRITE session = %+v, want SELECT only", acc)
	}
	if _, err := bob.QueryTable(ctx, "bobview", "true", 0); err != nil {
		t.Fatalf("reading the view: %v", err)
	}
	mustApply(t, a, revoke(PrivSelect, "unowned", PrincipalPublic), as(LevelDaemon, daemonID))
	if _, err := bob.QueryTable(ctx, "bobview", "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("reading a view whose base bob may no longer read: err = %v", err)
	}
	spec.Groups = []db.ViewGroupCol{{Attr: "Other"}}
	if err := bob.CreateView(ctx, "bobview2", spec); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("CreateView over a base bob may not read: err = %v", err)
	}
}

// TestACLPrincipalIsOneIdentity: an owner, a claimer and a grantee are each one user@domain
// identity. An entry list, a host, a network, a bare name or a pattern is refused.
func TestACLPrincipalIsOneIdentity(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	bad := []string{"192.0.2.0/24", "192.0.2.9", "ap.example", "bob@ap.example, mallory@evil.example",
		"*/192.0.2.9", "bob@ap.example/192.0.2.0/24", "bob@ap.example/host", "b*@ap.example", "bob@", "@ap.example",
		"bob@ap@example", "bob @ap.example", "bob@ap.example?"}
	for _, p := range bad {
		_, err := apply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToPrincipals,
			Principals: []string{p}}, as(LevelAdministrator, adminUser))
		wantCode(t, "OWNER TO '"+p+"'", err, CodeBadRequest)
		_, err = apply(t, a, grant(PrivSelect, "claimed", p), as(LevelDaemon, daemonID))
		wantCode(t, "GRANT TO '"+p+"'", err, CodeBadRequest)
	}
	for _, u := range []string{"evil, 192.0.2.0/24", "evil@x, mallory@evil.example", "nodomain"} {
		_, err := apply(t, a, ACLStatement{Kind: ACLOwner, Tables: []string{"claimed"}, OwnerTo: OwnerToSessionUser},
			as(LevelWrite, u))
		wantCode(t, "claim by "+u, err, CodeClaimNotAllowed)
	}
	if r := a.Record("claimed"); r != nil {
		t.Errorf("a record was stored: %+v", r)
	}
	mustApply(t, a, grant(PrivSelect, "claimed", "carol@ap.example", PrincipalPublic), as(LevelDaemon, daemonID))
	mustApply(t, a, revoke(PrivSelect, "claimed", "b*@ap.example"), as(LevelDaemon, daemonID)) // REVOKE cleans up anything
}

// TestACLConfigOwnerStaysConfig: a config owner -- an entry list, possibly a pattern -- applies as
// config only. The first GRANT or REVOKE stores no principal from it, the owner keeps its
// privileges while the config names it, and loses them when the config changes.
func TestACLConfigOwnerStaysConfig(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	if err := svc.Owners().ClaimIdentities("config", map[string][]string{"t": {"*@ap.example"}}); err != nil {
		t.Fatal(err)
	}
	mustApply(t, a, revoke(PrivSelect, "t", PrincipalPublic), as(LevelDaemon, daemonID))
	for p := range a.Record("t").Grants {
		if p != PrincipalPublic && !singleIdentity(p) {
			t.Errorf("stored principal %q came from the config owner", p)
		}
	}
	if acc := a.AccessFor(LevelWrite, authed("mallory@ap.example"))("t"); !acc.Select || !acc.Insert {
		t.Errorf("a config owner lost its privileges once grants were stored: %+v", acc)
	}
	if err := svc.Owners().ClaimIdentities("config", map[string][]string{"t": {"alice@ap.example"}}); err != nil {
		t.Fatal(err)
	}
	if a.AccessFor(LevelRead, authed("mallory@ap.example"))("t").Select {
		t.Error("an identity the config no longer names still reads t")
	}
	if !a.AccessFor(LevelRead, authed("alice@ap.example"))("t").Select {
		t.Error("the new config owner cannot read t")
	}
}

// TestACLStoredEntriesAreIdentities: a stored record's owner and principals are single identities;
// any other entry in a loaded record is dropped, with an error, and the rest applies.
func TestACLStoredEntriesAreIdentities(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	rec := &ACLRecord{Table: "unowned", Owner: []string{"*@ap.example"}, Grants: map[string]Grant{
		"*@ap.example": {Privileges: PrivAll | PrivDecrypt},
		bobUser:        {Privileges: PrivSelect},
	}}
	err := a.SetStored(StoredInput{Mode: StoredFinalized, Records: []*ACLRecord{rec}})
	if err == nil {
		t.Error("loading a record with pattern entries reported nothing")
	}
	if acc := a.AccessFor(LevelWrite, authed("mallory@ap.example"))("unowned"); acc.Select || acc.Insert || acc.Decrypt {
		t.Errorf("a stored pattern entry applied: %+v", acc)
	}
	if !a.AccessFor(LevelRead, authed(bobUser))("unowned").Select {
		t.Error("the record's valid grant did not apply")
	}
}
