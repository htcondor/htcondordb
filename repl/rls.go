package repl

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// Row-level security and impersonation statements (docs/design/table-acl.md §5.1, §7.1):
//
//	ALTER TABLE <t> {ENABLE | DISABLE} ROW LEVEL SECURITY
//	ALTER TABLE <t> [NO] FORCE ROW LEVEL SECURITY
//	CREATE POLICY <name> ON <t> [AS {PERMISSIVE | RESTRICTIVE}] [FOR {ALL | SELECT | INSERT | UPDATE | DELETE}]
//	    [TO principal[, ...]] [USING (<expr>)] [WITH CHECK (<expr>)]
//	ALTER POLICY <name> ON <t> [TO principal[, ...]] [USING (<expr>)] [WITH CHECK (<expr>)]
//	DROP POLICY <name> ON <t>
//	GRANT  IMPERSONATE ON USERS '<entry>'[, ...] TO   '<service identity>'
//	REVOKE IMPERSONATE ON USERS '<entry>'[, ...] FROM '<service identity>'
//	SET [LOCAL] ROLE '<user@domain>'
//	RESET ROLE
//
// A policy expression is read like a WHERE clause, in the session's dialect, and sent as ClassAd
// text beside the text as written; the daemon re-checks it. SET ROLE runs on the query
// connection itself (dbrpc's SetRole); every other statement rides DBTableACL.

// policyCommands are the commands a policy may name.
var policyCommands = []string{"ALL", "SELECT", "INSERT", "UPDATE", "DELETE"}

// parseAlterRLS parses the rest of ALTER TABLE <t> {ENABLE|DISABLE|[NO] FORCE} ROW LEVEL SECURITY.
func (p *parser) parseAlterRLS(table string) (*Statement, error) {
	var action string
	switch {
	case p.takeKeyword("ENABLE"):
		action = "enable"
	case p.takeKeyword("DISABLE"):
		action = "disable"
	case p.takeKeyword("FORCE"):
		action = "force"
	case p.takeKeyword("NO"):
		if err := p.expectKeyword("FORCE"); err != nil {
			return nil, fmt.Errorf("ALTER TABLE %s NO: %w", table, err)
		}
		action = "noforce"
	}
	for _, kw := range []string{"ROW", "LEVEL", "SECURITY"} {
		if err := p.expectKeyword(kw); err != nil {
			return nil, fmt.Errorf("ALTER TABLE %s: expected ROW LEVEL SECURITY: %w", table, err)
		}
	}
	spec := &ACLSpec{Action: "rls", Tables: []string{table}, RLS: action}
	return &Statement{Kind: StmtRowSecurity, Table: table, ACL: spec}, nil
}

// parsePolicy parses the rest of CREATE, ALTER or DROP POLICY (POLICY consumed).
func (p *parser) parsePolicy(verb string) (*Statement, error) {
	what := strings.ToUpper(verb) + " POLICY"
	name, err := p.parseIdent()
	if err == nil && name == "" {
		err = errors.New("expected a policy name")
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", what, err)
	}
	if kerr := p.expectKeyword("ON"); kerr != nil {
		return nil, fmt.Errorf("%s %s: %w", what, name, kerr)
	}
	p.takeKeyword("TABLE")
	table, err := p.parseTableName()
	if err == nil && table == "" {
		err = errors.New("expected a table name")
	}
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", what, name, err)
	}
	spec := &ACLSpec{Action: verb + "_policy", Tables: []string{table}, PolicyName: name}
	st := &Statement{Kind: StmtRowSecurity, Table: table, ACL: spec}
	if verb == "drop" {
		return st, nil
	}
	if verb == "create" && p.takeKeyword("AS") {
		switch {
		case p.takeKeyword("PERMISSIVE"):
			spec.PolicyKind = "permissive"
		case p.takeKeyword("RESTRICTIVE"):
			spec.PolicyKind = "restrictive"
		default:
			return nil, fmt.Errorf("%s %s: AS takes PERMISSIVE or RESTRICTIVE, got %q", what, name, p.peek().text)
		}
	}
	if verb == "create" && p.takeKeyword("FOR") {
		t := p.next()
		c := strings.ToUpper(t.text)
		if t.kind != tIdent || !containsString(policyCommands, c) {
			return nil, fmt.Errorf("%s %s: FOR takes ALL, SELECT, INSERT, UPDATE or DELETE, got %q", what, name, t.text)
		}
		spec.PolicyCommand = c
	}
	if p.takeKeyword("TO") {
		ps, err := p.parsePrincipals(what + " " + name + " TO")
		if err != nil {
			return nil, err
		}
		spec.Principals, spec.HasRoles = ps, true
	}
	if p.takeKeyword("USING") {
		expr, raw, err := p.parsePolicyExpr(what + " " + name + " USING")
		if err != nil {
			return nil, err
		}
		spec.Using, spec.UsingRaw, spec.HasUsing = expr, raw, true
	}
	if p.takeKeyword("WITH") {
		if err := p.expectKeyword("CHECK"); err != nil {
			return nil, fmt.Errorf("%s %s: WITH: %w", what, name, err)
		}
		expr, raw, err := p.parsePolicyExpr(what + " " + name + " WITH CHECK")
		if err != nil {
			return nil, err
		}
		spec.Check, spec.CheckRaw, spec.HasCheck = expr, raw, true
	}
	if verb == "alter" && !spec.HasRoles && !spec.HasUsing && !spec.HasCheck {
		return nil, fmt.Errorf("%s %s: give TO, USING or WITH CHECK", what, name)
	}
	if verb == "create" && !spec.HasUsing && !spec.HasCheck {
		return nil, fmt.Errorf("%s %s: give USING or WITH CHECK", what, name)
	}
	return st, nil
}

// parsePolicyExpr parses `( <expr> )`: the expression is read as a WHERE clause is, and returned
// as ClassAd text and as written.
func (p *parser) parsePolicyExpr(what string) (expr, raw string, err error) {
	if perr := p.expectPunct("("); perr != nil {
		return "", "", fmt.Errorf("%s: %w", what, perr)
	}
	start, depth := p.pos, 1
	for ; p.pos < len(p.toks); p.pos++ {
		t := p.toks[p.pos]
		if t.kind == tPunct && t.text == "(" {
			depth++
		}
		if t.kind == tPunct && t.text == ")" {
			depth--
			if depth == 0 {
				break
			}
		}
	}
	if depth != 0 {
		return "", "", fmt.Errorf("%s: unclosed (", what)
	}
	end := p.pos
	p.pos++ // the closing )
	if end == start {
		return "", "", fmt.Errorf("%s: an empty expression", what)
	}
	sub := &parser{toks: p.toks[start:end], src: p.src}
	expr, raw, err = sub.parseWhere()
	if err != nil {
		return "", "", fmt.Errorf("%s: %w", what, err)
	}
	if !sub.atEnd() {
		return "", "", fmt.Errorf("%s: unexpected %q", what, sub.peek().text)
	}
	return expr, raw, nil
}

// parseImpersonate parses the rest of GRANT/REVOKE IMPERSONATE (IMPERSONATE consumed).
func (p *parser) parseImpersonate(action string) (*Statement, error) {
	verb := strings.ToUpper(action) + " IMPERSONATE"
	if err := p.expectKeyword("ON"); err != nil {
		return nil, fmt.Errorf("%s: %w", verb, err)
	}
	if err := p.expectKeyword("USERS"); err != nil {
		return nil, fmt.Errorf("%s: %w", verb, err)
	}
	spec := &ACLSpec{Action: action + "_impersonate"}
	for {
		t := p.next()
		if t.kind != tString || strings.TrimSpace(t.text) == "" {
			return nil, fmt.Errorf("%s: expected a quoted user entry ('alice@example.org', '*@example.org'), got %q", verb, t.text)
		}
		spec.Users = append(spec.Users, t.text)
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
	if len(ps) != 1 || ps[0] == "PUBLIC" {
		return nil, fmt.Errorf("%s: name one service identity", verb)
	}
	spec.Principals = ps
	return &Statement{Kind: StmtRowSecurity, ACL: spec}, nil
}

// RoleSpec is SET ROLE's payload: User, or "" for RESET ROLE. Local is SET LOCAL ROLE.
type RoleSpec struct {
	User  string
	Local bool
}

// parseRole parses SET [LOCAL] ROLE '<user>' and RESET ROLE.
func (p *parser) parseRole() (*Statement, error) {
	if p.takeKeyword("RESET") {
		if err := p.expectKeyword("ROLE"); err != nil {
			return nil, fmt.Errorf("RESET: %w", err)
		}
		return &Statement{Kind: StmtSetRole, Role: &RoleSpec{}}, nil
	}
	p.takeKeyword("SET")
	spec := &RoleSpec{Local: p.takeKeyword("LOCAL")}
	if err := p.expectKeyword("ROLE"); err != nil {
		return nil, fmt.Errorf("SET: only SET [LOCAL] ROLE is supported: %w", err)
	}
	t := p.next()
	if t.kind != tString || strings.TrimSpace(t.text) == "" {
		if t.kind == tIdent && strings.EqualFold(t.text, "NONE") {
			return &Statement{Kind: StmtSetRole, Role: &RoleSpec{}}, nil
		}
		return nil, fmt.Errorf("SET ROLE: expected a quoted identity ('alice@example.org'), got %q", t.text)
	}
	spec.User = t.text
	return &Statement{Kind: StmtSetRole, Role: spec}, nil
}

// ErrRoleUnsupported is returned by SET ROLE on a connection whose server does not act for users.
var ErrRoleUnsupported = errors.New("SET ROLE is not supported by this server")

// execRole runs SET ROLE or RESET ROLE on the query connection. SET LOCAL ROLE lasts until the
// transaction ends, so it is refused outside one.
func (e *Executor) execRole(st *Statement) (*Result, error) {
	r := st.Role
	ctx := e.opCtx()
	if r.Local && !e.txActive {
		return nil, fmt.Errorf("SET LOCAL ROLE lasts until the transaction ends; BEGIN first")
	}
	if r.Local && e.tx != nil {
		return nil, fmt.Errorf("SET LOCAL ROLE must come before the transaction's first statement (a transaction is used under the identity that began it)")
	}
	if e.txActive && !r.Local {
		return nil, fmt.Errorf("SET ROLE cannot run inside a transaction (a transaction is used under the identity that began it)")
	}
	var err error
	if r.User == "" {
		err = e.c.ResetRole(ctx)
	} else {
		err = e.c.SetRole(ctx, r.User)
	}
	switch {
	case errors.Is(err, dbrpc.ErrActingUserUnsupported):
		return nil, fmt.Errorf("%w: %v", ErrRoleUnsupported, err)
	case err != nil:
		return nil, err
	}
	if r.User == "" {
		e.role = ""
		return &Result{Note: "role reset"}, nil
	}
	if r.Local && !e.localRole {
		e.prevRole = e.role // restored when the transaction ends
	}
	e.role = r.User
	if r.Local {
		e.localRole = true
	}
	return &Result{Note: "acting as " + r.User}, nil
}

// endLocalRole returns the connection to its own identity when a transaction that ran SET LOCAL
// ROLE ends.
func (e *Executor) endLocalRole(ctx context.Context) {
	if !e.localRole {
		return
	}
	e.localRole = false
	prev := e.prevRole
	e.prevRole, e.role = "", prev
	if prev != "" {
		_ = e.c.SetRole(ctx, prev) //nolint:errcheck // the next request fails visibly if the role stuck
		return
	}
	_ = e.c.ResetRole(ctx) //nolint:errcheck // the next request fails visibly if the role stuck
}

// Request is the DBTableACL request for the statement, before dialect lowering.
func (s *ACLSpec) Request() ACLRequest {
	return ACLRequest{Action: s.Action, Tables: s.Tables, Privileges: s.Privileges,
		Principals: s.Principals, OwnerTo: s.OwnerTo, Statement: s.Render(),
		RLS: s.RLS, PolicyName: s.PolicyName, PolicyKind: s.PolicyKind, PolicyCommand: s.PolicyCommand,
		Using: s.Using, WithCheck: s.Check, UsingWritten: s.UsingRaw, CheckWritten: s.CheckRaw,
		HasRoles: s.HasRoles, HasUsing: s.HasUsing, HasCheck: s.HasCheck, Users: s.Users}
}

// AddRowSecurityAttrs adds the request's row-level security and impersonation parts to a
// DBTableACL request ad.
func (r ACLRequest) AddRowSecurityAttrs(ad *classad.ClassAd) {
	for name, v := range map[string]string{"RLS": r.RLS, "PolicyName": r.PolicyName, "PolicyKind": r.PolicyKind,
		"PolicyCommand": r.PolicyCommand, "Using": r.Using, "WithCheck": r.WithCheck, "UsingWritten": r.UsingWritten,
		"CheckWritten": r.CheckWritten, "Dialect": r.Dialect} {
		if v != "" {
			ad.InsertAttrString(name, v)
		}
	}
	if strings.HasSuffix(r.Action, "_policy") {
		ad.InsertAttrBool("HasRoles", r.HasRoles)
		ad.InsertAttrBool("HasUsing", r.HasUsing)
		ad.InsertAttrBool("HasCheck", r.HasCheck)
	}
	if len(r.Users) > 0 {
		if err := ad.Set("Users", r.Users); err != nil {
			ad.InsertAttrString("Users", "") // not a list: the daemon refuses the request
		}
	}
}

// renderRLS renders a row-level security or impersonation statement.
func (s *ACLSpec) renderRLS() string {
	t := ""
	if len(s.Tables) > 0 {
		t = renderTableName(s.Tables[0])
	}
	switch s.Action {
	case "rls":
		switch s.RLS {
		case "enable":
			return "ALTER TABLE " + t + " ENABLE ROW LEVEL SECURITY"
		case "disable":
			return "ALTER TABLE " + t + " DISABLE ROW LEVEL SECURITY"
		case "force":
			return "ALTER TABLE " + t + " FORCE ROW LEVEL SECURITY"
		}
		return "ALTER TABLE " + t + " NO FORCE ROW LEVEL SECURITY"
	case "drop_policy":
		return "DROP POLICY " + s.PolicyName + " ON " + t
	case "create_policy", "alter_policy":
		var b strings.Builder
		b.WriteString(strings.ToUpper(strings.TrimSuffix(s.Action, "_policy")) + " POLICY " + s.PolicyName + " ON " + t)
		if s.PolicyKind != "" {
			b.WriteString(" AS " + strings.ToUpper(s.PolicyKind))
		}
		if s.PolicyCommand != "" {
			b.WriteString(" FOR " + s.PolicyCommand)
		}
		if s.HasRoles {
			b.WriteString(" TO " + renderPrincipals(s.Principals))
		}
		if s.HasUsing {
			b.WriteString(" USING (" + orRaw(s.UsingRaw, s.Using) + ")")
		}
		if s.HasCheck {
			b.WriteString(" WITH CHECK (" + orRaw(s.CheckRaw, s.Check) + ")")
		}
		return b.String()
	case "grant_impersonate", "revoke_impersonate":
		users := make([]string, len(s.Users))
		for i, u := range s.Users {
			users[i] = "'" + strings.ReplaceAll(u, "'", "''") + "'"
		}
		dir := "TO"
		verb := "GRANT"
		if s.Action == "revoke_impersonate" {
			dir, verb = "FROM", "REVOKE"
		}
		return verb + " IMPERSONATE ON USERS " + strings.Join(users, ", ") + " " + dir + " " + renderPrincipals(s.Principals)
	}
	return ""
}

func orRaw(raw, expr string) string {
	if strings.TrimSpace(raw) != "" {
		return strings.TrimSpace(raw)
	}
	return expr
}

// lowerPolicy translates a policy's expressions for the session's dialect, as applyDialect does a
// WHERE clause.
func (e *Executor) lowerPolicy(req *ACLRequest) error {
	req.Dialect = e.dialect.String()
	if e.dialect != DialectANSI || len(req.Tables) == 0 {
		return nil
	}
	for _, side := range []struct {
		raw string
		out *string
		has bool
		w   string
	}{{req.UsingWritten, &req.Using, req.HasUsing, "USING"}, {req.CheckWritten, &req.WithCheck, req.HasCheck, "WITH CHECK"}} {
		if !side.has || side.raw == "" {
			continue
		}
		lowered, err := e.lowerPredicate(req.Tables[0], side.raw)
		if err != nil {
			return fmt.Errorf("in the policy's %s: %w", side.w, err)
		}
		*side.out = lowered
	}
	return nil
}
