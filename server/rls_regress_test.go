package server

import (
	"slices"
	"strings"
	"testing"
)

// Regressions from review: each fails on the code before its fix.

// TestImpersonationIdentityCase: a grant names one identity as HTCondor compares them -- the user
// part exactly, the domain without regard to case -- for the grantee and for the users.
func TestImpersonationIdentityCase(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	admin := as(LevelAdministrator, adminUser)
	if _, err := applyImp(t, a, ACLGrantImpersonate, []string{"bob@ap.example"}, svcUser, admin); err != nil {
		t.Fatal(err)
	}
	for session, want := range map[string]bool{
		"portal@ap.example": true, "portal@AP.EXAMPLE": true, "PORTAL@ap.example": false, "Portal@AP.EXAMPLE": false,
	} {
		err := a.MayImpersonate(authed(session).Session, bobUser)
		if (err == nil) != want {
			t.Errorf("session %s acting for bob: %v, want allowed=%v", session, err, want)
		}
	}
	for user, want := range map[string]bool{"bob@ap.example": true, "bob@AP.example": true, "BOB@ap.example": false, "Bob@ap.example": false} {
		err := a.MayImpersonate(authed(svcUser).Session, user)
		if (err == nil) != want {
			t.Errorf("acting for %s: %v, want allowed=%v", user, err, want)
		}
	}
}

// TestImpersonationEntries: an entry names each user; a pattern in the user part, or a domain that
// can match a daemon identity, is refused, and a stored one is ignored.
func TestImpersonationEntries(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	admin := as(LevelAdministrator, adminUser)
	for _, e := range []string{"*@*", "*@ap.example", "b*@ap.example", "bo?@ap.example", "condor@family", "condor@parent",
		"alice@*", "alice@unmapped", "alice@ap.example\\x"} {
		if _, err := applyImp(t, a, ACLGrantImpersonate, []string{e}, "svc2@ap.example", admin); err == nil {
			t.Errorf("the entry %q was accepted", e)
		}
	}
	if _, err := applyImp(t, a, ACLGrantImpersonate, []string{"alice@*.example"}, "svc2@ap.example", admin); err != nil {
		t.Errorf("a domain pattern: %v", err)
	}
	if err := a.MayImpersonate(authed("svc2@ap.example").Session, "alice@ap.example"); err != nil {
		t.Errorf("acting for alice under alice@*.example: %v", err)
	}
	// A row written outside the statements (an older daemon, a restore) holding such entries does
	// not let anyone act for a daemon identity.
	imps := append(a.Impersonations(), &ImpersonationRecord{Grantee: "svc3@ap.example", Users: []string{"*@*", "condor@family"}})
	mode, problem := a.Finalization()
	_ = a.SetStored(StoredInput{Mode: mode, Problem: problem, Records: a.Records(), Impersonations: imps})
	for _, u := range []string{"condor@family", "condor@parent", "anyone@ap.example"} {
		if err := a.MayImpersonate(authed("svc3@ap.example").Session, u); err == nil {
			t.Errorf("a stored pattern let svc3 act for %s", u)
		}
	}
}

// TestPolicyClockAttribute: CurrentTime is the clock, whatever scope names it.
func TestPolicyClockAttribute(t *testing.T) {
	for _, e := range []string{`CompletionDate > CurrentTime - 86400`, `MY.CurrentTime > 5`, `currenttime > 0`} {
		if _, err := CheckPolicyExpr(e); err == nil || !strings.Contains(err.Error(), "clock") {
			t.Errorf("%q: %v, want a refusal for reading the clock", e, err)
		}
	}
}

// TestPolicyIdentityUnauthenticated: a policy over an identity function admits nothing for a
// session with no proven identity, rather than comparing a row with undefined.
func TestPolicyIdentityUnauthenticated(t *testing.T) {
	anon := BindIdentity{Acting: Identity{User: "unauthenticated@unmapped"}, Session: Identity{User: "unauthenticated@unmapped"}}
	for _, e := range []string{`Owner =!= current_user()`, `isUndefined(current_user_name())`, `session_user() =?= undefined`} {
		got, err := BindPolicyExpr(mustCanon(t, e), anon)
		if err != nil || got != "false" {
			t.Errorf("%s bound for an unauthenticated session: %q %v, want false", e, got, err)
		}
	}
	// A policy that reads no identity is unaffected.
	if got, _ := BindPolicyExpr(mustCanon(t, `Kind != "x"`), anon); got == "false" {
		t.Error("a policy reading no identity admits nothing for an unauthenticated session")
	}
	// An acting session with a named session identity binds session_user.
	named := BindIdentity{Acting: Identity{User: "bob@x", Authenticated: true}, Session: Identity{User: "svc@x", Authenticated: true}}
	if got, _ := BindPolicyExpr(mustCanon(t, `session_user() == "svc@x"`), named); got == "false" {
		t.Error("session_user() for a named session")
	}
}

// TestRLSOwnerPatternIsSubject: a config owner written as a pattern owns the table but does not
// exempt the identities it matches from its row-level security; an exact owner does. Lint says so.
func TestRLSOwnerPatternIsSubject(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	if _, err := svc.Catalog().CreateTable("cfgglob"); err != nil {
		t.Fatal(err)
	}
	if err := svc.Owners().ClaimIdentities("config", map[string][]string{"cfgglob": {"*@ap.example", ownerUser}}); err != nil {
		t.Fatal(err)
	}
	seedUsers(t, svc, "cfgglob")
	dmn := as(LevelDaemon, daemonID)
	mustApply(t, a, rlsStmt(ACLRLS, "cfgglob", func(st *ACLStatement) { st.RLS = RLSEnable }), dmn)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "cfgglob", "own", "ALL", `same_user(User, current_user())`, ""), dmn)
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed(bobUser)), "cfgglob"); len(got) != 2 {
		t.Errorf("bob, matched only by the pattern owner entry, reads %d rows, want his 2", len(got))
	}
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed(ownerUser)), "cfgglob"); len(got) != 6 {
		t.Errorf("the exact owner reads %d rows, want 6", len(got))
	}
	found := slices.ContainsFunc(a.Lint(), func(f LintFinding) bool { return f.Check == "rls-owner-pattern" && f.Table == "cfgglob" })
	if !found {
		t.Error("lint does not report the pattern owner")
	}
}

// TestRLSRoleIdentityCase: a policy TO an identity applies to that identity only, compared as
// HTCondor compares users.
func TestRLSRoleIdentityCase(t *testing.T) {
	svc := aclService(t)
	a := svc.ACLs()
	seedUsers(t, svc, "svc")
	owner := as(LevelWrite, ownerUser)
	mustApply(t, a, rlsStmt(ACLRLS, "svc", func(st *ACLStatement) { st.RLS = RLSEnable }), owner)
	mustApply(t, a, policyStmt(ACLCreatePolicy, "svc", "auditor", "SELECT", `true`, "", bobUser), owner)
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed("BOB@ap.example")), "svc"); len(got) != 0 {
		t.Errorf("BOB@ap.example, another user, got bob's policy: %d rows", len(got))
	}
	if got := readUsers(t, dialPeer(t, svc, LevelWrite, authed("bob@AP.EXAMPLE")), "svc"); len(got) != 6 {
		t.Errorf("bob in another domain case: %d rows, want 6", len(got))
	}
}

// TestPolicyClockThroughRecords: CurrentTime cannot be reached through a record, a select or a
// subscript, and a real literal with no printed form is refused rather than stored.
func TestPolicyClockThroughRecords(t *testing.T) {
	for _, e := range []string{
		`[a = 1].CurrentTime > 5`, `[a = 1]["CurrentTime"] > 5`, `[a = 1].currenttime > 5`,
		`{[a = 1]}[0].CurrentTime > 5`, `Rec.CurrentTime > 5`, `Rec["CurrentTime"] > 5`, `Rec[Name] > 5`,
		`1e999 > 0`, `X > -1e999`, `[a = 1].a == 1`, `X == [a = 1]`, `size([a = 1]) > 0`,
	} {
		if c, err := CheckPolicyExpr(e); err == nil {
			t.Errorf("%q accepted as %q", e, c)
		}
	}
	for _, e := range []string{`L[0] == "a"`, `Rec.Owner == "a"`, `{"a", "b"}[1] == X`} {
		if _, err := CheckPolicyExpr(e); err != nil {
			t.Errorf("%q refused: %v", e, err)
		}
	}
}

// TestPolicyScopeAsValue: MY, TARGET and PARENT name ads, not attributes, so a policy may not use
// one as a value or select from one in parentheses; a select is only from a row attribute.
func TestPolicyScopeAsValue(t *testing.T) {
	for _, e := range []string{`(MY).Owner == "alice"`, `(TARGET).Owner == "alice"`, `(PARENT).Owner == "a"`,
		`size(MY) > 0`, `string(MY) == "x"`, `(my).owner == "a"`, `MY == MY`, `strcat("a").X == 1`} {
		if c, err := CheckPolicyExpr(e); err == nil {
			t.Errorf("%q accepted as %q", e, c)
		}
	}
	for _, e := range []string{`MY.Owner == "alice"`, `Owner == "alice"`, `Rec.Sub.Owner == "a"`} {
		if _, err := CheckPolicyExpr(e); err != nil {
			t.Errorf("%q refused: %v", e, err)
		}
	}
}
