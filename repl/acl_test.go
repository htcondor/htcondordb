package repl

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// TestParseACLStatements: the grammar, and that each statement renders to a canonical form that
// parses back to the same payload.
func TestParseACLStatements(t *testing.T) {
	cases := []struct {
		sql  string
		want ACLSpec
	}{
		{"GRANT SELECT ON jobs TO PUBLIC", ACLSpec{Action: "grant", Tables: []string{"jobs"}, Privileges: []string{"SELECT"}, Principals: []string{"PUBLIC"}}},
		{"grant select, insert on table a, b to 'alice@x.org', CURRENT_USER;", ACLSpec{Action: "grant", Tables: []string{"a", "b"},
			Privileges: []string{"SELECT", "INSERT"}, Principals: []string{"alice@x.org", "CURRENT_USER"}}},
		{"GRANT ALL PRIVILEGES ON t TO '*@x.org'", ACLSpec{Action: "grant", Tables: []string{"t"}, Privileges: []string{"ALL"}, Principals: []string{"*@x.org"}}},
		{"GRANT DECRYPT ON t TO 'svc@x.org/10.0.0.0/8'", ACLSpec{Action: "grant", Tables: []string{"t"}, Privileges: []string{"DECRYPT"}, Principals: []string{"svc@x.org/10.0.0.0/8"}}},
		{"REVOKE ALL ON iri_secrets FROM PUBLIC", ACLSpec{Action: "revoke", Tables: []string{"iri_secrets"}, Privileges: []string{"ALL"}, Principals: []string{"PUBLIC"}}},
		{"REVOKE UPDATE, DELETE ON t FROM SESSION_USER, 'o''brien@x.org'", ACLSpec{Action: "revoke", Tables: []string{"t"},
			Privileges: []string{"UPDATE", "DELETE"}, Principals: []string{"SESSION_USER", "o'brien@x.org"}}},
		{"ALTER TABLE iri_jobs OWNER TO SESSION_USER", ACLSpec{Action: "owner", Tables: []string{"iri_jobs"}, OwnerTo: "session_user"}},
		{"ALTER TABLE iri_jobs OWNER TO NONE", ACLSpec{Action: "owner", Tables: []string{"iri_jobs"}, OwnerTo: "none"}},
		{"ALTER TABLE t OWNER TO 'a@x', 'b@y'", ACLSpec{Action: "owner", Tables: []string{"t"}, OwnerTo: "principals", Principals: []string{"a@x", "b@y"}}},
		{"ALTER TABLE t OWNER TO SESSION_USER, 'b@y'", ACLSpec{Action: "owner", Tables: []string{"t"}, OwnerTo: "principals", Principals: []string{"SESSION_USER", "b@y"}}},
		{`GRANT SELECT ON "odd-name" TO PUBLIC`, ACLSpec{Action: "grant", Tables: []string{"odd-name"}, Privileges: []string{"SELECT"}, Principals: []string{"PUBLIC"}}},
	}
	for _, c := range cases {
		st, err := Parse(c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		if st.ACL == nil || fmt.Sprintf("%+v", *st.ACL) != fmt.Sprintf("%+v", c.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", c.sql, st.ACL, c.want)
			continue
		}
		again, err := Parse(st.ACL.Render())
		if err != nil || fmt.Sprintf("%+v", *again.ACL) != fmt.Sprintf("%+v", c.want) {
			t.Errorf("%s: render %q re-parses to %+v, %v", c.sql, st.ACL.Render(), again.ACL, err)
		}
	}
	for _, bad := range []string{
		"GRANT FROB ON t TO PUBLIC",
		"GRANT SELECT t TO PUBLIC",
		"GRANT SELECT ON t FROM PUBLIC",
		"REVOKE SELECT ON t TO PUBLIC",
		"GRANT SELECT ON t TO alice",
		"GRANT SELECT ON t TO ''",
		"GRANT SELECT ON t TO GROUP 'ops'",
		"GRANT SELECT ON t TO PUBLIC WITH GRANT OPTION",
		"GRANT IMPERSONATE ON USERS '*@x' TO 'svc@x'",
		"ALTER TABLE t OWNER TO PUBLIC",
		"ALTER TABLE t OWNER 'a@x'",
	} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

// FuzzParseACL: the parser never panics, and whatever it accepts renders to a statement that
// parses to the same payload.
func FuzzParseACL(f *testing.F) {
	for _, s := range []string{"GRANT SELECT ON t TO PUBLIC", "REVOKE ALL ON a, b FROM 'x@y', CURRENT_USER",
		"ALTER TABLE t OWNER TO SESSION_USER", "ALTER TABLE t OWNER TO NONE", "GRANT DECRYPT ON t TO 'a''b@c'"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		st, err := Parse(s)
		if err != nil || st.ACL == nil {
			return
		}
		again, err := Parse(st.ACL.Render())
		if err != nil {
			t.Fatalf("%q renders to %q, which does not parse: %v", s, st.ACL.Render(), err)
		}
		if fmt.Sprintf("%+v", *again.ACL) != fmt.Sprintf("%+v", *st.ACL) {
			t.Fatalf("%q: %+v re-parses to %+v", s, *st.ACL, *again.ACL)
		}
	})
}

// TestExecACL: statements go to ACLControl with their payload; they are refused inside a
// transaction and on a connection with no ACL transport.
func TestExecACL(t *testing.T) {
	e, cleanup := newTestExec(t)
	defer cleanup()
	if _, err := e.ExecString("GRANT SELECT ON t TO PUBLIC"); !errors.Is(err, ErrACLUnsupported) {
		t.Errorf("no transport: %v", err)
	}
	var got []ACLRequest
	e.aclCtl = func(r ACLRequest) (ACLResponse, error) {
		got = append(got, r)
		switch r.Action {
		case "show":
			return ACLResponse{Text: "-- table " + r.Table + "\n"}, nil
		case "explain":
			return ACLResponse{Text: "identity " + r.Identity + " host " + r.Host + " op " + r.Op + "\n"}, nil
		}
		return ACLResponse{Note: "ACL changed on 1 table(s)"}, nil
	}
	res := mustExec(t, e, "grant insert on t to 'a@x'")
	if res.Note != "ACL changed on 1 table(s)" || len(got) != 1 || got[0].Statement != "GRANT INSERT ON t TO 'a@x'" ||
		!slices.Equal(got[0].Privileges, []string{"INSERT"}) {
		t.Errorf("sent %+v, result %+v", got, res)
	}
	mustExec(t, e, "BEGIN")
	if _, err := e.ExecString("REVOKE SELECT ON t FROM PUBLIC"); err == nil || !strings.Contains(err.Error(), "transaction") {
		t.Errorf("inside a transaction: %v", err)
	}
	mustExec(t, e, "ROLLBACK")
	if len(got) != 1 {
		t.Errorf("a statement inside a transaction was sent: %+v", got)
	}

	s := &session{exec: e, out: &bytes.Buffer{}}
	out := s.out.(*bytes.Buffer)
	runMeta(t, s, ".acl", "jobs")
	if !strings.Contains(out.String(), "-- table jobs") {
		t.Errorf(".acl printed %q", out.String())
	}
	out.Reset()
	runMeta(t, s, ".access", "explain alice@x/10.0.0.1 jobs insert")
	if !strings.Contains(out.String(), "identity alice@x host 10.0.0.1 op insert") {
		t.Errorf(".access explain printed %q", out.String())
	}
	if c := runMeta(t, s, ".access", "jobs"); !strings.Contains(c, "usage") {
		t.Errorf(".access without explain: %q", c)
	}
	if c := runMeta(t, s, ".acl", ""); !strings.Contains(c, "usage") {
		t.Errorf(".acl without a table: %q", c)
	}
	if n := len(got); n != 3 {
		t.Errorf("%d requests sent, want 3", n)
	}
}
