package server

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/golang-htcondor/authz"
)

// --- expressions ---

func TestPolicyExprRules(t *testing.T) {
	for _, ok := range []string{
		`Owner == "alice"`, `same_user(User, current_user())`, `Kind != "userhour"`, `MY.X > 1`,
		`regexp("^a", Owner) && size(Groups) > 0`, `member(current_user_name(), Members)`,
		`ifThenElse(isUndefined(X), false, X > 2)`, `session_user() == "svc@x"`, `strcat(current_user_domain(), "") == "x"`,
		`L[0] == {1, 2.0}[1] && Rec.a == 1`, `(A ?: 3) > -1.5`,
	} {
		canon, err := CheckPolicyExpr(ok)
		if err != nil {
			t.Errorf("%q refused: %v", ok, err)
			continue
		}
		again, err := CheckPolicyExpr(canon)
		if err != nil || again != canon {
			t.Errorf("%q: canonical form %q is not a fixed point (%q, %v)", ok, canon, again, err)
		}
	}
	for expr, why := range map[string]string{
		`time() > 0`:             "clock",
		`formatTime() == "x"`:    "clock",
		`random() < 0.5`:         "deterministic",
		`eval("X") == 1`:         "evaluates",
		`unparse(X) == "1"`:      "expression",
		`myfunc(X)`:              "user function",
		`TARGET.Owner == "a"`:    "outside the row",
		`PARENT.Owner == "a"`:    "outside the row",
		`in_group("ops")`:        "reserved",
		`current_user(1)`:        "no arguments",
		`same_user(A)`:           "two arguments",
		`countMatches(X, Y) > 0`: "scope",
		strings.Repeat("A || ", MaxPolicyExprLen/4) + "A": "bytes",
		"":    "empty",
		"(((": "parse",
	} {
		if _, err := CheckPolicyExpr(expr); err == nil || !strings.Contains(err.Error(), why) {
			t.Errorf("%.40q: err = %v, want one saying %q", expr, err, why)
		}
	}
	deep := strings.Repeat("(", wire.MaxDepth+5) + "A" + strings.Repeat(")", wire.MaxDepth+5)
	deepUnary := strings.Repeat("!", wire.MaxDepth+5) + "A"
	for _, d := range []string{deep, deepUnary} {
		if _, err := CheckPolicyExpr(d); err == nil {
			t.Errorf("an expression %d deep was accepted", strings.Count(d, "(")+strings.Count(d, "!"))
		}
	}
}

func evalBool(t *testing.T, expr string, ad *classad.ClassAd) bool {
	t.Helper()
	e, err := classad.ParseExpr(expr)
	if err != nil {
		t.Fatalf("bound %q does not parse: %v", expr, err)
	}
	v := e.Eval(ad)
	b, err := v.BoolValue()
	return v.IsBool() && err == nil && b
}

// TestSameUserBinding: the bound same_user() is authz.SameUser, and false unless both sides are
// strings of the form user@domain -- for a literal side and for two attributes.
func TestSameUserBinding(t *testing.T) {
	values := []any{"alice@Example.org", "Alice@example.org", "alice@example.ORG", "alice@other.org", "alice",
		"@example.org", "alice@", "alicex@example.org", "ali@example.org", 7, true, nil, "alice@example.org@x"}
	ad := func(v any) *classad.ClassAd {
		a := classad.New()
		if v != nil {
			_ = a.Set("User", v)
		}
		_ = a.Set("Other", "alice@example.org")
		return a
	}
	me := BindIdentity{Acting: Identity{User: "alice@example.org", Authenticated: true}}
	lit, err := BindPolicyExpr(mustCanon(t, `same_user(User, current_user())`), me)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := BindPolicyExpr(mustCanon(t, `same_user(User, Other)`), me)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(lit, `User == "alice@example.org"`) {
		t.Errorf("the literal form keeps no equality for the planner: %s", lit)
	}
	for _, v := range values {
		s, isStr := v.(string)
		_, okForm := userForm(s)
		want := isStr && okForm && authz.SameUser(s, "alice@example.org")
		if got := evalBool(t, lit, ad(v)); got != want {
			t.Errorf("same_user(%v, current_user()) = %v, want %v (bound %s)", v, got, want, lit)
		}
		if got := evalBool(t, pair, ad(v)); got != want {
			t.Errorf("same_user(%v, Other) = %v, want %v (bound %s)", v, got, want, pair)
		}
	}
	// An unauthenticated session's current_user() is undefined: same_user admits nothing.
	anon, _ := BindPolicyExpr(mustCanon(t, `same_user(User, current_user())`), BindIdentity{})
	if evalBool(t, anon, ad("alice@example.org")) {
		t.Errorf("an unauthenticated session matched: %s", anon)
	}
}

func mustCanon(t *testing.T, s string) string {
	t.Helper()
	c, err := CheckPolicyExpr(s)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestIdentityFunctions(t *testing.T) {
	id := BindIdentity{Acting: Identity{User: "alice@example.org/host", Authenticated: true},
		Session: Identity{User: "portal@example.org", Authenticated: true}}
	for expr, want := range map[string]string{
		`current_user()`:        `"alice@example.org"`,
		`session_user()`:        `"portal@example.org"`,
		`current_user_name()`:   `"alice"`,
		`current_user_domain()`: `"example.org"`,
	} {
		got, err := BindPolicyExpr(mustCanon(t, expr), id)
		if err != nil || got != want {
			t.Errorf("%s binds to %s (%v), want %s", expr, got, err, want)
		}
	}
	// For a session with no proven identity a policy reading one admits nothing.
	got, _ := BindPolicyExpr(mustCanon(t, `current_user()`), BindIdentity{Acting: Identity{User: "unauthenticated@unmapped"}})
	if got != "false" {
		t.Errorf("unauthenticated current_user() binds to %s, want false", got)
	}
}

// --- statements ---

func rlsStmt(kind, table string, mod func(*ACLStatement)) ACLStatement {
	st := ACLStatement{Kind: kind, Tables: []string{table}}
	if mod != nil {
		mod(&st)
	}
	return st
}

func policyStmt(kind, table, name, cmd, using, check string, roles ...string) ACLStatement {
	return rlsStmt(kind, table, func(st *ACLStatement) {
		st.PolicyName = name
		st.Principals = roles
		st.Policy = &PolicySpec{Command: cmd, Using: using, WithCheck: check, HasRoles: len(roles) > 0,
			HasUsing: using != "", HasCheck: check != ""}
	})
}

func TestRLSStatements(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	owner := as(LevelWrite, ownerUser)
	enable := rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSEnable })

	_, err := apply(t, a, enable, as(LevelWrite, bobUser))
	wantCode(t, "bob enables RLS on svc", err, CodeNotOwner)
	mustApply(t, a, enable, owner)
	if r := a.Record("svc"); r == nil || !r.RLSEnabled || r.RLSBy != ownerUser {
		t.Fatalf("record after ENABLE: %+v", r)
	}
	if c := mustApply(t, a, enable, owner); c[0].After != nil {
		t.Error("enabling twice changed the record")
	}
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "own", "SELECT", `same_user(User, current_user())`, ""), owner)
	_, err = apply(t, a, policyStmt(ACLCreatePolicy, "svc", "own", "SELECT", `true`, ""), owner)
	wantCode(t, "a duplicate policy name", err, CodeBadRequest)
	_, err = apply(t, a, policyStmt(ACLCreatePolicy, "svc", "clock", "SELECT", `time() > 0`, ""), owner)
	wantCode(t, "a policy reading the clock", err, CodeBadPolicy)
	_, err = apply(t, a, policyStmt(ACLCreatePolicy, "svc", "sel", "SELECT", `true`, `true`), owner)
	wantCode(t, "FOR SELECT WITH CHECK", err, CodeBadPolicy)
	_, err = apply(t, a, policyStmt(ACLCreatePolicy, "svc", "ins", "INSERT", `true`, ""), owner)
	wantCode(t, "FOR INSERT USING", err, CodeBadPolicy)
	_, err = apply(t, a, policyStmt(ACLCreatePolicy, "svc", "bad name", "ALL", `true`, ""), owner)
	wantCode(t, "a policy name with a space", err, CodeBadRequest)
	_, err = apply(t, a, policyStmt(ACLCreatePolicy, "svc", "glob", "ALL", `true`, "", "*@ap.example"), owner)
	wantCode(t, "a policy TO a glob", err, CodeBadRequest)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "ins", "INSERT", "", `same_user(User, current_user())`), owner)

	// ALTER POLICY replaces only the parts it names, in one step.
	alter := policyStmt(ACLAlterPolicy, "svc", "own", "", `Owner == "x"`, "")
	alter.Policy.Command = ""
	mustApply(t, a, alter, owner)
	r := a.Record("svc")
	if len(r.Policies) != 2 || r.Policies[0].Using != `(Owner == "x")` || r.Policies[0].Command != PolicySelect {
		t.Fatalf("after ALTER POLICY: %+v", r.Policies)
	}
	mustApply(t, a, rlsStmt(ACLDropPolicy, "svc", func(st *ACLStatement) { st.PolicyName = "ins" }), owner)
	_, err = apply(t, a, rlsStmt(ACLDropPolicy, "svc", func(st *ACLStatement) { st.PolicyName = "ins" }), owner)
	wantCode(t, "dropping a missing policy", err, CodeBadRequest)

	// Policies on a table an in-process writer owns: operators only.
	_, err = apply(t, a, rlsStmt(ACLRLS, "mirror", func(st *ACLStatement) { st.RLS = RLSEnable }), as(LevelWrite, bobUser))
	wantCode(t, "bob enables RLS on mirror", err, CodeNotOwner)
	mustApply(t, a, rlsStmt(ACLRLS, "mirror", func(st *ACLStatement) { st.RLS = RLSEnable }), as(LevelAdministrator, adminUser))

	// The record round-trips through its row, and `.acl` prints statements for it.
	got, err := ParseACLRecord(a.Record("svc").Ad())
	if err != nil || !rlsEqual(got, a.Record("svc")) {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	show := a.Show("svc")
	for _, want := range []string{"CREATE POLICY own ON svc AS PERMISSIVE FOR SELECT TO PUBLIC USING ((Owner == \"x\"))",
		"ALTER TABLE svc ENABLE ROW LEVEL SECURITY;"} {
		if !strings.Contains(show, want) {
			t.Errorf(".acl svc lacks %q:\n%s", want, show)
		}
	}

	// A statement narrowing reads goes through the gate.
	gated := errors.New("a member has not announced")
	_, err = a.Decide(rlsStmt(ACLRLS, "unowned", func(st *ACLStatement) { st.RLS = RLSEnable }), as(LevelAdministrator, adminUser),
		time.Now(), func() error { return &ACLError{Code: CodeMemberNotReady, Msg: gated.Error()} })
	wantCode(t, "ENABLE with a member not ready", err, CodeMemberNotReady)

	// Refused before finalization.
	if ierr := a.SetStored(StoredInput{Mode: StoredUnfinalized, Problem: "test"}); ierr != nil {
		t.Fatal(ierr)
	}
	_, err = a.Decide(enable, owner, time.Now(), nil)
	wantCode(t, "RLS before finalization", err, CodeNotFinalized)
	_, err = a.DecideImpersonation(ACLStatement{Kind: ACLGrantImpersonate, Users: []string{"*@x"}, Principals: []string{"svc@x"}},
		as(LevelDaemon, daemonID), time.Now())
	wantCode(t, "IMPERSONATE before finalization", err, CodeNotFinalized)
}

// --- who is subject, end to end through dbrpc ---

// rlsRows writes rows for users alice, bob and the owner into table, through a DAEMON session.
func seedUsers(t *testing.T, svc *Service, table string) {
	t.Helper()
	d, ok := svc.Catalog().Table(table)
	if !ok {
		t.Fatalf("no table %s", table)
	}
	tx := d.Begin()
	for i, u := range []string{"alice@ap.example", "Alice@ap.example", bobUser, ownerUser, "bob@AP.EXAMPLE", "carol@ap.example"} {
		ad, err := classad.ParseOld(fmt.Sprintf("User = %q\nN = %d\nHidden = %v\nClaimId = \"secret\"", u, i, i == 5))
		if err != nil {
			t.Fatal(err)
		}
		tx.NewClassAd(fmt.Sprintf("r%d", i), ad)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func readUsers(t *testing.T, c *dbrpc.Client, table string) []string {
	t.Helper()
	rows, err := c.QueryTable(context.Background(), table, "true", 0)
	if err != nil {
		t.Fatalf("query %s: %v", table, err)
	}
	var out []string
	for _, r := range rows {
		ad, err := classad.Parse(r)
		if err != nil {
			ad, err = classad.ParseOld(r)
		}
		if err != nil {
			t.Fatal(err)
		}
		u, _ := ad.EvaluateAttrString("User")
		out = append(out, u)
	}
	sort.Strings(out)
	return out
}

func TestRLSSubjects(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	seedUsers(t, svc, "svc")
	owner := as(LevelWrite, ownerUser)
	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSEnable }), owner)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "own", "ALL", `same_user(User, current_user())`, ""), owner)
	mustApply(t, a, rlsStmt(ACLCreatePolicy, "svc", func(st *ACLStatement) {
		st.PolicyName = "nohidden"
		st.Policy = &PolicySpec{Kind: PolicyRestrictive, Command: PolicySelect, Using: `Hidden =!= true`, HasUsing: true}
	}), owner)

	check := func(what string, c *dbrpc.Client, want ...string) {
		t.Helper()
		sort.Strings(want)
		if got := readUsers(t, c, "svc"); !slices.Equal(got, want) {
			t.Errorf("%s reads %v, want %v", what, got, want)
		}
	}
	all := []string{"alice@ap.example", "Alice@ap.example", bobUser, ownerUser, "bob@AP.EXAMPLE", "carol@ap.example"}
	check("bob (WRITE)", dialPeer(t, svc, LevelWrite, authed(bobUser)), bobUser, "bob@AP.EXAMPLE")
	check("alice (READ): user part exact", dialPeer(t, svc, LevelRead, authed("alice@ap.example")), "alice@ap.example")
	check("an administrator is subject", dialPeer(t, svc, LevelAdministrator, authed(adminUser)))
	check("DAEMON is not subject", dialPeer(t, svc, LevelDaemon, authed(daemonID)), all...)
	check("the owner is not subject", dialPeer(t, svc, LevelWrite, authed(ownerUser)), all...)
	check("unauthenticated", dialPeer(t, svc, LevelRead, NewPeer("", "unauthenticated@unmapped", "192.0.2.7:9618", false)))

	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSForce }), owner)
	check("the owner under FORCE", dialPeer(t, svc, LevelWrite, authed(ownerUser)), ownerUser)
	check("DAEMON under FORCE", dialPeer(t, svc, LevelDaemon, authed(daemonID)), all...)

	// Writes: bob inserts his own row, not alice's.
	bob := dialPeer(t, svc, LevelWrite, authed(bobUser))
	mustApply(t, a, grant(PrivInsert|PrivUpdate|PrivDelete, "svc", bobUser), owner)
	ctx := context.Background()
	write := func(user string) error {
		tx, err := bob.BeginTable(ctx, "svc")
		if err != nil {
			return err
		}
		if err := tx.NewClassAd(ctx, "new-"+user, fmt.Sprintf("User = %q", user)); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err := write(bobUser); err != nil {
		t.Errorf("bob inserts his own row: %v", err)
	}
	if err := write("alice@ap.example"); !errors.Is(err, dbrpc.ErrRowPolicy) {
		t.Errorf("bob inserts alice's row: %v, want ErrRowPolicy", err)
	}

	// Disabling returns every row to everyone with SELECT.
	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSDisable }), owner)
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed("carol@ap.example")), "svc"); len(got) != len(all)+1 {
		t.Errorf("after DISABLE carol reads %d rows", len(got))
	}
}

// TestRLSStoredPolicyFailsClosed: a stored policy that fails its load-time check makes its
// commands admit nothing for sessions it applies to; lint and the catalog say so.
func TestRLSStoredPolicyFailsClosed(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	seedUsers(t, svc, "unowned")
	rec := &ACLRecord{Table: "unowned", RLSEnabled: true, Revision: 1, Policies: []Policy{
		{Name: "all", Kind: PolicyPermissive, Command: PolicyAll, Roles: []string{PrincipalPublic}, Using: "true"},
		{Name: "later", Kind: PolicyRestrictive, Command: PolicySelect, Roles: []string{PrincipalPublic}, Using: `nosuchfn(User)`},
	}}
	if err := a.SetStored(StoredInput{Mode: StoredFinalized, Records: []*ACLRecord{rec}}); err != nil {
		t.Fatal(err)
	}
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed(bobUser)), "unowned"); len(got) != 0 {
		t.Errorf("a policy that cannot be applied admitted %v", got)
	}
	acc := a.AccessFor(LevelWrite, authed(bobUser))("unowned")
	if acc.Rows == nil || acc.Rows.Policies[1].Invalid == "" {
		t.Fatalf("access rows = %+v", acc.Rows)
	}
	found := false
	for _, f := range a.Lint() {
		found = found || (f.Check == "policy-not-applied" && strings.Contains(f.Message, "later"))
	}
	if !found {
		t.Error("lint does not report the policy")
	}
	rows := a.rlsCatalogRows(CatalogPolicies)
	for _, ad := range rows {
		n, _ := ad.EvaluateAttrString("Name")
		v, _ := ad.EvaluateAttrBool("Valid")
		if (n == "later") == v {
			t.Errorf("catalog row for %s: Valid = %v", n, v)
		}
	}
}

// --- impersonation ---

const svcUser = "portal@ap.example"

func applyImp(t *testing.T, a *TableACLs, kind string, users []string, grantee string, caller ACLCaller) (*ImpersonationChange, error) {
	t.Helper()
	ch, err := a.DecideImpersonation(ACLStatement{Kind: kind, Users: users, Principals: []string{grantee}}, caller, time.Now())
	if err != nil {
		return nil, err
	}
	imps := a.Impersonations()
	if ch.After != nil {
		imps = slices.DeleteFunc(imps, func(r *ImpersonationRecord) bool { return strings.EqualFold(r.Grantee, ch.Grantee) })
		imps = append(imps, ch.After)
	}
	mode, problem := a.Finalization()
	if err := a.SetStored(StoredInput{Mode: mode, Problem: problem, Records: a.Records(), Impersonations: imps}); err != nil {
		t.Fatal(err)
	}
	return ch, nil
}

// dialActing serves a connection for peer at level with the Act hook handleSession installs.
func dialActing(t *testing.T, svc *Service, level Level, peer Peer) *dbrpc.Client {
	t.Helper()
	cp, sp := net.Pipe()
	opts := svc.ServeOptionsFor(level, peer)
	opts.Act = svc.actFor(nil, level, peer)
	go func() { _ = svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(svc.RPC().SessionAttrs()))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestImpersonation(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	var events []RoleEvent
	svc.SetRoleHook(func(ev RoleEvent) { events = append(events, ev) })
	seedUsers(t, svc, "svc")
	owner := as(LevelWrite, ownerUser)
	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSEnable }), owner)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "own", "ALL", `same_user(User, current_user())`, ""), owner)

	// Only operators grant IMPERSONATE, to one identity, naming users.
	_, err := applyImp(t, a, ACLGrantImpersonate, []string{"bob@ap.example"}, svcUser, owner)
	wantCode(t, "an owner grants IMPERSONATE", err, CodeNotOwner)
	_, err = applyImp(t, a, ACLGrantImpersonate, []string{"bob@ap.example/host"}, svcUser, as(LevelAdministrator, adminUser))
	wantCode(t, "an entry with a host part", err, CodeBadRequest)
	_, err = applyImp(t, a, ACLGrantImpersonate, []string{"bob@ap.example"}, "*@ap.example", as(LevelAdministrator, adminUser))
	wantCode(t, "a glob grantee", err, CodeBadRequest)
	if _, ierr := applyImp(t, a, ACLGrantImpersonate, []string{"alice@ap.example", "bob@ap.example", "carol@ap.example", "reader@ap.example", "nobody@ap.example", "iri@ap.example"}, svcUser, as(LevelAdministrator, adminUser)); ierr != nil {
		t.Fatal(ierr)
	}

	// A DAEMON service acting for bob reads exactly bob's rows, and no private attribute.
	portal := dialActing(t, svc, LevelDaemon, authed(svcUser))
	ctx := context.Background()
	bobCtx := dbrpc.WithActingUser(ctx, bobUser)
	got := readUsers(t, portal, "svc")
	if len(got) != 6 {
		t.Fatalf("the service as itself reads %d rows", len(got))
	}
	rows, err := portal.QueryTable(bobCtx, "svc", "true", 0)
	if err != nil {
		t.Fatal(err)
	}
	direct := readUsers(t, dialPeer(t, svc, LevelWrite, authed(bobUser)), "svc")
	if len(rows) != len(direct) || len(rows) == 0 {
		t.Fatalf("acting for bob: %d rows, bob directly %d", len(rows), len(direct))
	}
	for _, r := range rows {
		if strings.Contains(r, "secret") {
			t.Fatal("an acting request was served a private attribute")
		}
	}
	// Outside the grant: refused, not served as the service.
	if _, ierr := portal.QueryTable(dbrpc.WithActingUser(ctx, "eve@elsewhere.example"), "svc", "true", 0); !errors.Is(ierr, dbrpc.ErrActingUserRefused) {
		t.Fatalf("acting outside the grant: %v", ierr)
	}
	if _, ierr := portal.QueryTable(dbrpc.WithActingUser(ctx, "*@ap.example"), "svc", "true", 0); !errors.Is(ierr, dbrpc.ErrActingUserRefused) {
		t.Fatalf("acting for a glob: %v", ierr)
	}
	// Acting for a user needs an IMPERSONATE grant, whoever owns the table.
	ownerPortal := dialActing(t, svc, LevelWrite, authed(ownerUser))
	if _, ierr := ownerPortal.QueryTable(bobCtx, "svc", "true", 0); !errors.Is(ierr, dbrpc.ErrActingUserRefused) {
		t.Fatalf("the owner, holding no IMPERSONATE, acting: %v", ierr)
	}

	// Writes are bounded by both: a WRITE-level bob through a READ-level service writes nothing.
	readPortal := dialActing(t, svc, LevelRead, authed(svcUser))
	mustApply(t, a, grant(PrivInsert, "svc", bobUser), owner)
	tx, err := readPortal.BeginTable(bobCtx, "svc")
	if err == nil {
		err = tx.NewClassAd(bobCtx, "x", fmt.Sprintf("User = %q", bobUser))
	}
	if err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Errorf("a write through a READ service acting for bob: %v", err)
	}

	// DECRYPT only when both hold it.
	mustApply(t, a, grant(PrivDecrypt, "svc", bobUser), as(LevelDaemon, daemonID))
	writePortal := dialActing(t, svc, LevelWrite, authed(svcUser))
	if acc := actingAccessFor(t, svc, LevelWrite, svcUser, bobUser, "svc"); acc.Decrypt {
		t.Error("a WRITE service without DECRYPT acting for bob decrypts")
	}
	if acc := actingAccessFor(t, svc, LevelDaemon, svcUser, bobUser, "svc"); !acc.Decrypt {
		t.Error("a DAEMON service acting for bob (who holds DECRYPT) does not decrypt")
	}
	_ = writePortal

	// SET ROLE, and the audit events.
	if err := portal.SetRole(ctx, bobUser); err != nil {
		t.Fatal(err)
	}
	if got := readUsers(t, portal, "svc"); !slices.Equal(got, direct) {
		t.Errorf("after SET ROLE: %v, want %v", got, direct)
	}
	var set, refused int
	for _, ev := range events {
		switch ev.Event {
		case RoleSet:
			set++
			if ev.SessionUser == "" || ev.ActingUser == "" {
				t.Errorf("an event without both identities: %+v", ev)
			}
		case RoleRefused:
			refused++
		}
	}
	if set == 0 || refused == 0 {
		t.Errorf("role events: %d set, %d refused", set, refused)
	}

	// Revoking takes effect on the next request of a connection already acting.
	if _, err := applyImp(t, a, ACLRevokeImpersonate, []string{"alice@ap.example", "bob@ap.example", "carol@ap.example", "reader@ap.example", "nobody@ap.example", "iri@ap.example"}, svcUser, as(LevelAdministrator, adminUser)); err != nil {
		t.Fatal(err)
	}
	if _, err := portal.QueryTable(ctx, "svc", "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("a role kept after its grant was revoked: %v", err)
	}

	// Safe mode refuses acting outright.
	if _, err := applyImp(t, a, ACLGrantImpersonate, []string{"alice@ap.example", "bob@ap.example", "carol@ap.example", "reader@ap.example", "nobody@ap.example", "iri@ap.example"}, svcUser, as(LevelAdministrator, adminUser)); err != nil {
		t.Fatal(err)
	}
	cfg := a.Config()
	cfg.Enforce = false
	_ = a.SetConfig(cfg)
	fresh := dialActing(t, svc, LevelDaemon, authed(svcUser))
	if _, err := fresh.QueryTable(bobCtx, "svc", "true", 0); !errors.Is(err, dbrpc.ErrActingUserRefused) {
		t.Errorf("acting in safe mode: %v", err)
	}
}

func actingAccessFor(t *testing.T, svc *Service, level Level, service, user, table string) dbrpc.TableAccess {
	t.Helper()
	opts, _, err := svc.actingOptions(level, authed(service), user, func(string) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	return opts.TableAccess(table)
}

// TestImpersonationLevelBound: the acting level is the lower of the service's and the user's.
func TestImpersonationLevelBound(t *testing.T) {
	svc, err := New(Config{Dir: t.TempDir(), DisableMaintenance: true, Authorize: func(perm, _, user string) bool {
		switch user {
		case svcUser:
			return true
		case "reader@ap.example":
			return perm == "READ"
		}
		return false
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	if _, ierr := svc.Catalog().CreateTable("t"); ierr != nil {
		t.Fatal(ierr)
	}
	a := svc.ACLs()
	if _, ierr := applyImp(t, a, ACLGrantImpersonate, []string{"alice@ap.example", "bob@ap.example", "carol@ap.example", "reader@ap.example", "nobody@ap.example", "iri@ap.example"}, svcUser, as(LevelDaemon, daemonID)); ierr != nil {
		t.Fatal(ierr)
	}
	opts, ev, err := svc.actingOptions(LevelDaemon, authed(svcUser), "reader@ap.example", func(string) bool { return true })
	if err != nil || !opts.ReadOnly || ev.Level != LevelRead {
		t.Fatalf("acting for a READ user: ro=%v level=%v err=%v", opts.ReadOnly, ev.Level, err)
	}
	if _, _, err := svc.actingOptions(LevelDaemon, authed(svcUser), "nobody@ap.example", func(string) bool { return true }); err == nil {
		t.Fatal("acting for a user with no ALLOW_READ")
	}
}

// TestImpersonationSubset: for random queries, a service acting for U never reads more than U
// reads directly, and with a DAEMON service exactly as much.
func TestImpersonationSubset(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	seedUsers(t, svc, "svc")
	owner := as(LevelWrite, ownerUser)
	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSEnable }), owner)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "own", "ALL", `same_user(User, current_user()) || N > 3`, ""), owner)
	if _, err := applyImp(t, a, ACLGrantImpersonate, []string{"alice@ap.example", "bob@ap.example", "carol@ap.example", "reader@ap.example", "nobody@ap.example", "iri@ap.example"}, svcUser, as(LevelAdministrator, adminUser)); err != nil {
		t.Fatal(err)
	}
	portal := dialActing(t, svc, LevelDaemon, authed(svcUser))
	rng := rand.New(rand.NewPCG(7, 9))
	users := []string{bobUser, "alice@ap.example", "carol@ap.example", ownerUser}
	attrs := []string{"N", "User", "Hidden"}
	for range 60 {
		u := users[rng.IntN(len(users))]
		var c string
		switch attrs[rng.IntN(len(attrs))] {
		case "N":
			c = fmt.Sprintf("N %s %d", []string{"<", ">", "==", ">="}[rng.IntN(4)], rng.IntN(7))
		case "User":
			c = fmt.Sprintf("User == %q", users[rng.IntN(len(users))])
		default:
			c = fmt.Sprintf("Hidden == %v || N == %d", rng.IntN(2) == 0, rng.IntN(6))
		}
		acting, err := portal.QueryTable(dbrpc.WithActingUser(context.Background(), u), "svc", c, 0)
		if err != nil {
			t.Fatal(err)
		}
		userDirect, _ := dialPeer(t, svc, LevelWrite, authed(u)).QueryTable(context.Background(), "svc", c, 0)
		if len(acting) != len(userDirect) {
			t.Fatalf("acting for %s with %q: %d rows; %s directly: %d", u, c, len(acting), u, len(userDirect))
		}
	}
}

// TestRLSPolicyRoles: a policy applies only to the principals it names.
func TestRLSPolicyRoles(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	seedUsers(t, svc, "svc")
	owner := as(LevelWrite, ownerUser)
	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSEnable }), owner)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "own", "ALL", `same_user(User, current_user())`, ""), owner)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "auditor", "SELECT", `true`, "", adminUser), owner)
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed(adminUser)), "svc"); len(got) != 6 {
		t.Errorf("the auditor policy's role reads %d rows, want 6", len(got))
	}
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed(bobUser)), "svc"); len(got) != 2 {
		t.Errorf("bob, not named by the auditor policy, reads %d rows, want 2", len(got))
	}
}

// TestImpersonationNeedsBothPrivileges: an acting request holds a privilege only when the service
// holds it too.
func TestImpersonationNeedsBothPrivileges(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	admin := as(LevelAdministrator, adminUser)
	if _, err := applyImp(t, a, ACLGrantImpersonate, []string{"alice@ap.example", "bob@ap.example", "carol@ap.example", "reader@ap.example", "nobody@ap.example", "iri@ap.example"}, svcUser, admin); err != nil {
		t.Fatal(err)
	}
	// bob holds every privilege on "unowned"; the service holds none.
	mustApply(t, a, revoke(PrivAll, "unowned", PrincipalPublic), admin)
	mustApply(t, a, grant(PrivAll, "unowned", bobUser), admin)
	acc := actingAccessFor(t, svc, LevelWrite, svcUser, bobUser, "unowned")
	if acc.Select || acc.Insert || acc.Update || acc.Delete {
		t.Errorf("a service holding nothing, acting for bob: %+v", acc)
	}
	mustApply(t, a, grant(PrivSelect|PrivInsert, "unowned", svcUser), admin)
	acc = actingAccessFor(t, svc, LevelWrite, svcUser, bobUser, "unowned")
	if !acc.Select || !acc.Insert || acc.Update || acc.Delete {
		t.Errorf("a service holding SELECT and INSERT, acting for bob: %+v", acc)
	}
	// And the other way: the service holds what the user does not.
	mustApply(t, a, grant(PrivAll, "unowned", svcUser), admin)
	acc = actingAccessFor(t, svc, LevelWrite, svcUser, "carol@ap.example", "unowned")
	if acc.Select || acc.Insert {
		t.Errorf("acting for carol, who holds nothing: %+v", acc)
	}
	// End to end: carol holds nothing, so acting for her reads nothing; bob reads through a
	// service that holds SELECT.
	c := dialActing(t, svc, LevelWrite, authed(svcUser))
	if _, err := c.QueryTable(dbrpc.WithActingUser(context.Background(), "carol@ap.example"), "unowned", "true", 0); !errors.Is(err, dbrpc.ErrTableNotReadable) {
		t.Errorf("acting for carol: %v", err)
	}
	if _, err := c.QueryTable(dbrpc.WithActingUser(context.Background(), bobUser), "unowned", "true", 0); err != nil {
		t.Errorf("acting for bob: %v", err)
	}
}
