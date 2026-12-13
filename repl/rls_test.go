package repl

import (
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

func TestParseRowSecurityStatements(t *testing.T) {
	cases := []struct {
		sql  string
		want ACLSpec
	}{
		{"ALTER TABLE iri_metrics ENABLE ROW LEVEL SECURITY", ACLSpec{Action: "rls", Tables: []string{"iri_metrics"}, RLS: "enable"}},
		{"alter table t disable row level security", ACLSpec{Action: "rls", Tables: []string{"t"}, RLS: "disable"}},
		{"ALTER TABLE t FORCE ROW LEVEL SECURITY", ACLSpec{Action: "rls", Tables: []string{"t"}, RLS: "force"}},
		{"ALTER TABLE t NO FORCE ROW LEVEL SECURITY", ACLSpec{Action: "rls", Tables: []string{"t"}, RLS: "noforce"}},
		{"DROP POLICY own_rows ON t", ACLSpec{Action: "drop_policy", Tables: []string{"t"}, PolicyName: "own_rows"}},
		{`CREATE POLICY own_rows ON iri_metrics FOR SELECT USING (same_user(User, current_user()))`,
			ACLSpec{Action: "create_policy", Tables: []string{"iri_metrics"}, PolicyName: "own_rows", PolicyCommand: "SELECT",
				Using: "same_user(User, current_user())", UsingRaw: "same_user(User, current_user())", HasUsing: true}},
		{`CREATE POLICY p ON t AS RESTRICTIVE FOR ALL TO PUBLIC, 'svc@x' USING (Hidden =!= true) WITH CHECK (Kind != "x")`,
			ACLSpec{Action: "create_policy", Tables: []string{"t"}, PolicyName: "p", PolicyKind: "restrictive", PolicyCommand: "ALL",
				Principals: []string{"PUBLIC", "svc@x"}, HasRoles: true, Using: "Hidden =!= true", UsingRaw: "Hidden =!= true", HasUsing: true,
				Check: `Kind != "x"`, CheckRaw: `Kind != "x"`, HasCheck: true}},
		{`ALTER POLICY p ON t WITH CHECK ((A > 1) && (B < 2))`,
			ACLSpec{Action: "alter_policy", Tables: []string{"t"}, PolicyName: "p", Check: "(A > 1) && (B < 2)", CheckRaw: "(A > 1) && (B < 2)", HasCheck: true}},
		{`GRANT IMPERSONATE ON USERS '*@example.org', 'bob@x' TO 'portal@example.org'`,
			ACLSpec{Action: "grant_impersonate", Users: []string{"*@example.org", "bob@x"}, Principals: []string{"portal@example.org"}}},
		{`REVOKE IMPERSONATE ON USERS 'bob@x' FROM 'portal@example.org'`,
			ACLSpec{Action: "revoke_impersonate", Users: []string{"bob@x"}, Principals: []string{"portal@example.org"}}},
	}
	for _, c := range cases {
		st, err := Parse(c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		if st.Kind != StmtRowSecurity || st.ACL == nil {
			t.Errorf("%s: kind %v", c.sql, st.Kind)
			continue
		}
		got := *st.ACL
		norm := func(s ACLSpec) string {
			s.Using, s.UsingRaw, s.Check, s.CheckRaw = strings.TrimSpace(s.Using), strings.TrimSpace(s.UsingRaw),
				strings.TrimSpace(s.Check), strings.TrimSpace(s.CheckRaw)
			return fmt.Sprintf("%+v", s)
		}
		if norm(got) != norm(c.want) {
			t.Errorf("%s:\n got %s\nwant %s", c.sql, norm(got), norm(c.want))
			continue
		}
		again, err := Parse(st.ACL.Render())
		if err != nil || norm(*again.ACL) != norm(got) {
			t.Errorf("%s: render %q re-parses to %+v, %v", c.sql, st.ACL.Render(), again, err)
		}
	}
	for _, bad := range []string{
		"ALTER TABLE t ENABLE ROW SECURITY",
		"ALTER TABLE t NO ROW LEVEL SECURITY",
		"CREATE POLICY p ON t",
		"CREATE POLICY p ON t FOR FROB USING (true)",
		"CREATE POLICY p ON t AS SOMETIMES USING (true)",
		"CREATE POLICY p ON t USING true",
		"CREATE POLICY p ON t USING (true",
		"CREATE POLICY p ON t USING ()",
		"CREATE POLICY p ON t USING (A IN (SELECT B FROM u))",
		"ALTER POLICY p ON t",
		"ALTER POLICY p ON t FOR SELECT USING (true)",
		"DROP POLICY p",
		"GRANT IMPERSONATE ON USERS 'a@x' TO PUBLIC",
		"GRANT IMPERSONATE ON t TO 'svc@x'",
		"GRANT IMPERSONATE ON USERS alice TO 'svc@x'",
		"SET ROLE alice",
		"SET search_path = x",
	} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestParseRole(t *testing.T) {
	for sql, want := range map[string]RoleSpec{
		"SET ROLE 'alice@x'":       {User: "alice@x"},
		"set local role 'alice@x'": {User: "alice@x", Local: true},
		"RESET ROLE":               {},
		"SET ROLE NONE":            {},
	} {
		st, err := Parse(sql)
		if err != nil || st.Kind != StmtSetRole || *st.Role != want {
			t.Errorf("%s: %+v %v", sql, st, err)
		}
	}
}

// FuzzParseRowSecurity: the parser never panics on the new statements, and what it accepts renders
// to a statement that parses to the same payload.
func FuzzParseRowSecurity(f *testing.F) {
	for _, s := range []string{"ALTER TABLE t ENABLE ROW LEVEL SECURITY", "DROP POLICY p ON t",
		`CREATE POLICY p ON t AS RESTRICTIVE FOR UPDATE TO 'a@b' USING (X == "y") WITH CHECK (Z > 1)`,
		"GRANT IMPERSONATE ON USERS '*@x' TO 's@x'", "SET LOCAL ROLE 'a@b'"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		st, err := Parse(s)
		if err != nil || st.ACL == nil || st.Kind != StmtRowSecurity {
			return
		}
		again, err := Parse(st.ACL.Render())
		if err != nil {
			t.Fatalf("%q renders to %q, which does not parse: %v", s, st.ACL.Render(), err)
		}
		if a, b := st.ACL.Request(), again.ACL.Request(); a.Action != b.Action || a.PolicyName != b.PolicyName ||
			a.RLS != b.RLS || fmt.Sprint(a.Users, a.Principals, a.Tables) != fmt.Sprint(b.Users, b.Principals, b.Tables) {
			t.Fatalf("%q -> %q: %+v vs %+v", s, st.ACL.Render(), a, b)
		}
	})
}

// TestSetLocalRoleRestores: SET LOCAL ROLE lasts until the transaction ends, and then the role in
// force before it applies again -- not the connection's own identity.
func TestSetLocalRoleRestores(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.CreateTable("t"); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var acting []string
	s := dbrpc.NewServerCatalog(cat)
	cp, sp := net.Pipe()
	opts := dbrpc.ServeOptions{
		Act: func(user string) (dbrpc.ServeOptions, error) { return dbrpc.ServeOptions{}, nil },
		QueryLog: func(q dbrpc.QueryLog) {
			mu.Lock()
			acting = append(acting, q.ActingUser)
			mu.Unlock()
		},
	}
	go func() { _ = s.ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(s.SessionAttrs()))
	defer func() { c.Close(); s.Close(); cat.Close() }()
	e := NewExecutor(c, ExecConfig{})
	last := func() string {
		for range 200 {
			mu.Lock()
			n := len(acting)
			var v string
			if n > 0 {
				v = acting[n-1]
			}
			mu.Unlock()
			if n > 0 {
				mu.Lock()
				acting = nil
				mu.Unlock()
				return v
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("no query was logged")
		return ""
	}
	mustExec(t, e, "SET ROLE 'alice@x'")
	mustExec(t, e, "SELECT * FROM t")
	if got := last(); got != "alice@x" {
		t.Fatalf("after SET ROLE: acting %q", got)
	}
	mustExec(t, e, "BEGIN")
	mustExec(t, e, "SET LOCAL ROLE 'bob@x'")
	mustExec(t, e, "ROLLBACK")
	mustExec(t, e, "SELECT * FROM t")
	if got := last(); got != "alice@x" {
		t.Fatalf("after the SET LOCAL ROLE transaction ended: acting %q, want alice@x again", got)
	}
}
