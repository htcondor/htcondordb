package repl

import (
	"errors"
	"fmt"
	"io"
	"strings"
)

// Table ACL statements (docs/design/table-acl.md §4).
//
//	GRANT  privilege[, ...] ON [TABLE] <table>[, ...] TO   principal[, ...]
//	REVOKE privilege[, ...] ON [TABLE] <table>[, ...] FROM principal[, ...]
//	    privilege := SELECT | INSERT | UPDATE | DELETE | DECRYPT | ALL [PRIVILEGES]
//	    principal := PUBLIC | '<identity entry>' | CURRENT_USER | SESSION_USER
//	ALTER TABLE <table> OWNER TO principal[, ...] | SESSION_USER | NONE
//
// The shell parses and checks a statement and carries it to the daemon over DBTableACL
// (ExecConfig.ACLControl); the daemon re-validates it and decides. Nothing here grants anything.

// ACLSpec is the payload of an ACL statement.
type ACLSpec struct {
	// Action is "grant", "revoke" or "owner".
	Action string
	Tables []string
	// Privileges are the privilege names as the daemon takes them (SELECT ... DECRYPT, ALL).
	Privileges []string
	// Principals are PUBLIC, identity entries (unquoted), CURRENT_USER or SESSION_USER.
	Principals []string
	// OwnerTo is "principals", "session_user" or "none" for ALTER TABLE ... OWNER TO.
	OwnerTo string

	// Row-level security and impersonation (rls.go). RLS is "enable", "disable", "force" or
	// "noforce"; the policy parts are CREATE/ALTER POLICY's, Using and Check as ClassAd text and
	// UsingRaw and CheckRaw as written; Has* say which parts an ALTER POLICY gave. Users are
	// IMPERSONATE's entries.
	RLS                          string
	PolicyName                   string
	PolicyKind                   string
	PolicyCommand                string
	Using, UsingRaw              string
	Check, CheckRaw              string
	HasRoles, HasUsing, HasCheck bool
	Users                        []string
}

// ACLRequest is what ExecConfig.ACLControl carries to the daemon.
type ACLRequest struct {
	// Action is "grant", "revoke", "owner", "show", "explain", "unverified", "finalize" or
	// "discard".
	Action     string
	Tables     []string
	Privileges []string
	Principals []string
	OwnerTo    string
	// Statement is the statement as the shell renders it, for the daemon's audit record.
	Statement string

	// Table, for show and explain.
	Table string
	// Identity, Host and Op, for explain.
	Identity string
	Host     string
	Op       string
	// Digest, for finalize: the digest `.acl unverified` reported for the rows being kept.
	Digest string

	// Row-level security and impersonation (rls.go; see ACLSpec).
	RLS                          string
	PolicyName                   string
	PolicyKind                   string
	PolicyCommand                string
	Using, WithCheck             string
	UsingWritten, CheckWritten   string
	Dialect                      string
	HasRoles, HasUsing, HasCheck bool
	Users                        []string
}

// ACLResponse is the daemon's answer.
type ACLResponse struct {
	Note string
	// Text is the rendered answer of show and explain.
	Text string
}

// ErrACLUnsupported is returned for an ACL statement on a connection with no ACL transport, or
// to a daemon that does not serve DBTableACL.
var ErrACLUnsupported = errors.New("ACL statements are not supported by this server")

// aclPrivileges are the privilege words a statement takes.
var aclPrivileges = []string{"SELECT", "INSERT", "UPDATE", "DELETE", "DECRYPT", "ALL"}

// parseGrant parses the rest of GRANT/REVOKE (the verb consumed).
func (p *parser) parseGrant(action string) (*Statement, error) {
	verb := strings.ToUpper(action)
	if p.takeKeyword("IMPERSONATE") {
		return p.parseImpersonate(action)
	}
	spec := &ACLSpec{Action: action}
	for {
		t := p.next()
		if t.kind != tIdent {
			return nil, fmt.Errorf("%s: expected a privilege, got %q", verb, t.text)
		}
		w := strings.ToUpper(t.text)
		if !containsString(aclPrivileges, w) {
			return nil, fmt.Errorf("%s: unknown privilege %q (want SELECT, INSERT, UPDATE, DELETE, DECRYPT or ALL)", verb, t.text)
		}
		if w == "ALL" {
			p.takeKeyword("PRIVILEGES")
		}
		if !containsString(spec.Privileges, w) {
			spec.Privileges = append(spec.Privileges, w)
		}
		if !p.atPunct(",") {
			break
		}
		p.pos++
	}
	if err := p.expectKeyword("ON"); err != nil {
		return nil, fmt.Errorf("%s: %w", verb, err)
	}
	if p.isKeyword("USERS") {
		return nil, fmt.Errorf("%s IMPERSONATE ON USERS is not supported yet", verb)
	}
	p.takeKeyword("TABLE")
	for {
		name, err := p.parseTableName()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", verb, err)
		}
		spec.Tables = append(spec.Tables, name)
		if !p.atPunct(",") {
			break
		}
		p.pos++
	}
	dir := "TO"
	if action == "revoke" {
		dir = "FROM"
	}
	if err := p.expectKeyword(dir); err != nil {
		return nil, fmt.Errorf("%s: %w", verb, err)
	}
	ps, err := p.parsePrincipals(verb)
	if err != nil {
		return nil, err
	}
	spec.Principals = ps
	if p.isKeyword("WITH") {
		return nil, fmt.Errorf("%s: WITH GRANT OPTION is not supported; only owners and operators grant", verb)
	}
	kind := StmtGrant
	if action == "revoke" {
		kind = StmtRevoke
	}
	return &Statement{Kind: kind, Table: spec.Tables[0], ACL: spec}, nil
}

// parseTableName takes a table name: an identifier, or a quoted name.
func (p *parser) parseTableName() (string, error) {
	t := p.peek()
	if t.kind == tString && t.text != "" {
		p.pos++
		return t.text, nil
	}
	return p.parseIdent()
}

// parsePrincipals parses principal[, ...].
func (p *parser) parsePrincipals(verb string) ([]string, error) {
	var out []string
	for {
		t := p.next()
		var pr string
		switch {
		case t.kind == tString:
			if strings.TrimSpace(t.text) == "" {
				return nil, fmt.Errorf("%s: an empty principal", verb)
			}
			pr = t.text
		case t.kind == tIdent && strings.EqualFold(t.text, "PUBLIC"):
			pr = "PUBLIC"
		case t.kind == tIdent && strings.EqualFold(t.text, "CURRENT_USER"):
			pr = "CURRENT_USER"
		case t.kind == tIdent && strings.EqualFold(t.text, "SESSION_USER"):
			pr = "SESSION_USER"
		case t.kind == tIdent && strings.EqualFold(t.text, "GROUP"):
			return nil, fmt.Errorf("%s: GROUP principals are not supported yet", verb)
		default:
			return nil, fmt.Errorf("%s: expected PUBLIC, CURRENT_USER, SESSION_USER or a quoted identity, got %q", verb, t.text)
		}
		if !containsString(out, pr) {
			out = append(out, pr)
		}
		if !p.atPunct(",") {
			return out, nil
		}
		p.pos++
	}
}

// parseAlterOwner parses the rest of ALTER TABLE <t> OWNER (OWNER consumed).
func (p *parser) parseAlterOwner(table string) (*Statement, error) {
	if err := p.expectKeyword("TO"); err != nil {
		return nil, fmt.Errorf("ALTER TABLE %s OWNER: %w", table, err)
	}
	spec := &ACLSpec{Action: "owner", Tables: []string{table}}
	switch {
	case p.takeKeyword("NONE"):
		spec.OwnerTo = "none"
	case p.isKeyword("SESSION_USER") && p.pos+1 == len(p.toks):
		p.pos++
		spec.OwnerTo = "session_user"
	default:
		ps, err := p.parsePrincipals("ALTER TABLE " + table + " OWNER TO")
		if err != nil {
			return nil, err
		}
		for _, pr := range ps {
			if pr == "PUBLIC" {
				return nil, fmt.Errorf("ALTER TABLE %s OWNER TO: PUBLIC cannot own a table", table)
			}
		}
		spec.OwnerTo, spec.Principals = "principals", ps
	}
	return &Statement{Kind: StmtAlterOwner, Table: table, ACL: spec}, nil
}

func containsString(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

// Render returns the statement as SQL, in the canonical spelling `.acl` prints.
func (s *ACLSpec) Render() string {
	tables := make([]string, len(s.Tables))
	for i, t := range s.Tables {
		tables[i] = renderTableName(t)
	}
	switch s.Action {
	case "grant", "revoke":
		dir := "TO"
		if s.Action == "revoke" {
			dir = "FROM"
		}
		return fmt.Sprintf("%s %s ON %s %s %s", strings.ToUpper(s.Action), strings.Join(s.Privileges, ", "),
			strings.Join(tables, ", "), dir, renderPrincipals(s.Principals))
	case "owner":
		switch s.OwnerTo {
		case "none":
			return fmt.Sprintf("ALTER TABLE %s OWNER TO NONE", tables[0])
		case "session_user":
			return fmt.Sprintf("ALTER TABLE %s OWNER TO SESSION_USER", tables[0])
		}
		return fmt.Sprintf("ALTER TABLE %s OWNER TO %s", tables[0], renderPrincipals(s.Principals))
	}
	return s.renderRLS()
}

func renderPrincipals(ps []string) string {
	out := make([]string, len(ps))
	for i, p := range ps {
		switch p {
		case "PUBLIC", "CURRENT_USER", "SESSION_USER":
			out[i] = p
		default:
			out[i] = "'" + strings.ReplaceAll(p, "'", "''") + "'"
		}
	}
	return strings.Join(out, ", ")
}

func renderTableName(t string) string {
	plain := t != ""
	for i := 0; i < len(t); i++ {
		c := t[i]
		if c != '_' && (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (i == 0 || c < '0' || c > '9') {
			plain = false
		}
	}
	if plain {
		return t
	}
	if strings.Contains(t, `"`) {
		// A double-quoted name cannot hold one; a single-quoted one doubles its quotes.
		return "'" + strings.ReplaceAll(t, "'", "''") + "'"
	}
	return `"` + t + `"`
}

// execACL sends an ACL statement to the daemon.
func (e *Executor) execACL(st *Statement) (*Result, error) {
	if e.txActive {
		return nil, fmt.Errorf("%s cannot run inside a transaction; each ACL statement is its own atomic change",
			StatementKindName(st))
	}
	if e.aclCtl == nil {
		return nil, ErrACLUnsupported
	}
	req := st.ACL.Request()
	if err := e.lowerPolicy(&req); err != nil {
		return nil, err
	}
	resp, err := e.aclCtl(req)
	if err != nil {
		return nil, err
	}
	return &Result{Note: resp.Note}, nil
}

// ShowACL asks the daemon for table's ACL as `.acl` prints it.
func (e *Executor) ShowACL(table string) (string, error) {
	if e.aclCtl == nil {
		return "", ErrACLUnsupported
	}
	resp, err := e.aclCtl(ACLRequest{Action: "show", Table: table})
	return resp.Text, err
}

// ExplainAccess asks the daemon what identity (with an optional /host) may do to table.
func (e *Executor) ExplainAccess(identity, table, op string) (string, error) {
	if e.aclCtl == nil {
		return "", ErrACLUnsupported
	}
	user, host, _ := strings.Cut(identity, "/")
	resp, err := e.aclCtl(ACLRequest{Action: "explain", Identity: user, Host: host, Table: table, Op: op})
	return resp.Text, err
}

// RecoverACLs runs a table-ACL recovery action on the daemon: "unverified" (list table_acls),
// "finalize" (keep it; digest is what "unverified" reported) or "discard".
func (e *Executor) RecoverACLs(action, digest string) (string, error) {
	if e.aclCtl == nil {
		return "", ErrACLUnsupported
	}
	resp, err := e.aclCtl(ACLRequest{Action: action, Digest: digest})
	if resp.Text != "" {
		return resp.Text, err
	}
	return resp.Note, err
}

// showACL is `.acl <table>`, and the recovery actions `.acl unverified`, `.acl finalize <digest>`
// and `.acl discard` (a table with one of those names is shown by quoting it).
func (s *session) showACL(console io.Writer, arg string) {
	table := strings.TrimSpace(arg)
	if table == "" {
		_, _ = fmt.Fprintln(console, "usage: .acl <table> | .acl unverified | .acl finalize <digest> | .acl discard")
		return
	}
	if f := strings.Fields(table); len(f) > 0 {
		switch a := strings.ToLower(f[0]); a {
		case "unverified", "finalize", "discard":
			digest := ""
			if len(f) > 1 {
				digest = f[1]
			}
			out, err := s.exec.RecoverACLs(a, digest)
			if err != nil {
				_, _ = fmt.Fprintf(console, "error: %v\n", err)
				return
			}
			_, _ = fmt.Fprint(s.out, strings.TrimSuffix(out, "\n")+"\n")
			return
		}
	}
	table = strings.Trim(table, `"`)
	text, err := s.exec.ShowACL(table)
	if err != nil {
		_, _ = fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	_, _ = fmt.Fprint(s.out, text)
}

// accessExplain is `.access explain <identity>[/host] <table> [op]`.
func (s *session) accessExplain(console io.Writer, arg string) {
	f := strings.Fields(arg)
	if len(f) < 3 || !strings.EqualFold(f[0], "explain") || len(f) > 4 {
		_, _ = fmt.Fprintln(console, "usage: .access explain <identity>[/host] <table> [select|insert|update|delete|decrypt|ddl|acl]")
		return
	}
	op := ""
	if len(f) == 4 {
		op = f[3]
	}
	text, err := s.exec.ExplainAccess(f[1], f[2], op)
	if err != nil {
		_, _ = fmt.Fprintf(console, "error: %v\n", err)
		return
	}
	_, _ = fmt.Fprint(s.out, text)
}
