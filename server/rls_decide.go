package server

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"time"
	"unicode"
)

// Row-level security and impersonation statements (docs/design/table-acl.md §5.1, §7.1):
//
//	ALTER TABLE <t> {ENABLE | DISABLE} ROW LEVEL SECURITY
//	ALTER TABLE <t> [NO] FORCE ROW LEVEL SECURITY
//	CREATE POLICY <name> ON <t> [AS {PERMISSIVE | RESTRICTIVE}] [FOR <command>] [TO principal, ...]
//	    [USING (<expr>)] [WITH CHECK (<expr>)]
//	ALTER POLICY <name> ON <t> [TO principal, ...] [USING (<expr>)] [WITH CHECK (<expr>)]
//	DROP POLICY <name> ON <t>
//	GRANT | REVOKE IMPERSONATE ON USERS '<entry>', ... TO | FROM '<service>'
//
// They are decided as every ACL statement is: on a finalized node, by the table's owner at WRITE,
// ADMINISTRATOR or DAEMON (IMPERSONATE: ADMINISTRATOR or DAEMON only), each its own atomic change
// to one stored record.

// Statement kinds.
const (
	ACLRLS               = "rls"
	ACLCreatePolicy      = "create_policy"
	ACLAlterPolicy       = "alter_policy"
	ACLDropPolicy        = "drop_policy"
	ACLGrantImpersonate  = "grant_impersonate"
	ACLRevokeImpersonate = "revoke_impersonate"
)

// RLS actions.
const (
	RLSEnable  = "enable"
	RLSDisable = "disable"
	RLSForce   = "force"
	RLSNoForce = "noforce"
)

// PolicySpec is a policy as a statement gives it. Expressions are ClassAd text, as the shell
// translated them; the daemon checks and canonicalizes them.
type PolicySpec struct {
	Kind    string // PolicyPermissive (default) or PolicyRestrictive; CREATE only
	Command string // PolicyAll (default) ...; CREATE only
	// HasRoles, HasUsing and HasCheck say which parts an ALTER POLICY replaces. CREATE sets
	// what it was given.
	HasRoles, HasUsing, HasCheck bool
	Using, WithCheck             string
	UsingWritten, CheckWritten   string
	Dialect                      string
}

// IsRowSecurityKind reports whether kind is a row-level security statement on a table.
func IsRowSecurityKind(kind string) bool {
	switch kind {
	case ACLRLS, ACLCreatePolicy, ACLAlterPolicy, ACLDropPolicy:
		return true
	}
	return false
}

// IsImpersonationKind reports whether kind is GRANT or REVOKE IMPERSONATE.
func IsImpersonationKind(kind string) bool {
	return kind == ACLGrantImpersonate || kind == ACLRevokeImpersonate
}

// validPolicyName is the schedule-name rule: letters, digits and '_'.
func validPolicyName(n string) bool {
	if n == "" || len(n) > 64 {
		return false
	}
	return !strings.ContainsFunc(n, func(r rune) bool {
		return r != '_' && !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func (a *TableACLs) decideRowSecurity(st ACLStatement, roles []string, caller ACLCaller, e *EffectiveACL,
	now time.Time, narrowGate func() error) (*ACLRecord, error) {
	if !IsRowSecurityKind(st.Kind) {
		return nil, aclErr(CodeBadRequest, "unknown ACL statement %q", st.Kind)
	}
	if err := mayEditACL(caller, e, "change its row-level security"); err != nil {
		return nil, err
	}
	rec := e.Record.Clone()
	if rec == nil {
		rec = &ACLRecord{Table: e.Table}
	}
	before := rec.Clone()
	var err error
	switch st.Kind {
	case ACLRLS:
		err = applyRLSFlag(rec, st.RLS)
	case ACLCreatePolicy:
		err = createPolicy(rec, st, roles, caller, now)
	case ACLAlterPolicy:
		err = alterPolicy(rec, st, roles, caller, now)
	case ACLDropPolicy:
		err = dropPolicy(rec, st.PolicyName)
	}
	if err != nil {
		return nil, err
	}
	if rlsEqual(before, rec) {
		return nil, nil
	}
	// Enabling, forcing, or changing the policies of a table that has row-level security on, can
	// narrow what a session reads.
	if narrowGate != nil && (rec.RLSEnabled || st.Kind == ACLRLS) && narrowsReads(before, rec) {
		if err := narrowGate(); err != nil {
			return nil, err
		}
	}
	if st.Kind == ACLRLS {
		rec.RLSBy, rec.RLSAt = caller.Peer.Acting.User, now
	}
	stamp(rec, caller, now)
	return rec, nil
}

// narrowsReads reports whether going from before to after can leave some session reading fewer
// rows: row-level security turned on or forced, or any policy change while it is on.
func narrowsReads(before, after *ACLRecord) bool {
	switch {
	case after.RLSEnabled && !before.RLSEnabled, after.RLSForced && !before.RLSForced:
		return true
	case after.RLSEnabled:
		return !slices.EqualFunc(before.Policies, after.Policies, policyEqual)
	}
	return false
}

func rlsEqual(a, b *ACLRecord) bool {
	return a.RLSEnabled == b.RLSEnabled && a.RLSForced == b.RLSForced &&
		slices.EqualFunc(a.Policies, b.Policies, policyEqual)
}

func policyEqual(a, b Policy) bool {
	return a.Name == b.Name && a.Kind == b.Kind && a.Command == b.Command && slices.Equal(a.Roles, b.Roles) &&
		a.Using == b.Using && a.WithCheck == b.WithCheck
}

func applyRLSFlag(rec *ACLRecord, action string) error {
	switch action {
	case RLSEnable:
		rec.RLSEnabled = true
	case RLSDisable:
		rec.RLSEnabled = false
	case RLSForce:
		rec.RLSForced = true
	case RLSNoForce:
		rec.RLSForced = false
	default:
		return aclErr(CodeBadRequest, "unknown row-level security action %q", action)
	}
	return nil
}

func policyIndex(rec *ACLRecord, name string) int {
	return slices.IndexFunc(rec.Policies, func(p Policy) bool { return strings.EqualFold(p.Name, name) })
}

// policyRoles checks a policy's roles: PUBLIC or one user@domain each (CURRENT_USER and
// SESSION_USER were resolved to the caller's).
func policyRoles(roles []string) ([]string, error) {
	if len(roles) == 0 {
		return []string{PrincipalPublic}, nil
	}
	for _, r := range roles {
		if r != PrincipalPublic && !singleIdentity(r) {
			return nil, aclErr(CodeBadRequest, "%q is not one identity; a policy applies TO PUBLIC or to identities written user@domain", r)
		}
	}
	if slices.Contains(roles, PrincipalPublic) {
		return []string{PrincipalPublic}, nil
	}
	return roles, nil
}

// checkSide checks one policy expression: "" stays "".
func checkSide(what, text string) (string, error) {
	if strings.TrimSpace(text) == "" {
		return "", nil
	}
	canon, err := CheckPolicyExpr(text)
	if err != nil {
		return "", aclErr(CodeBadPolicy, "%s: %v", what, err)
	}
	return canon, nil
}

// validatePolicy checks a policy's shape: FOR SELECT and FOR DELETE take only USING, FOR INSERT
// only WITH CHECK, and every policy at least one.
func validatePolicy(p *Policy) error {
	switch p.Command {
	case PolicySelect, PolicyDelete:
		if p.WithCheck != "" {
			return aclErr(CodeBadPolicy, "a FOR %s policy takes only USING", p.Command)
		}
	case PolicyInsert:
		if p.Using != "" {
			return aclErr(CodeBadPolicy, "a FOR INSERT policy takes only WITH CHECK")
		}
	case PolicyAll, PolicyUpdate:
	default:
		return aclErr(CodeBadPolicy, "unknown policy command %q", p.Command)
	}
	if p.Using == "" && p.WithCheck == "" {
		return aclErr(CodeBadPolicy, "policy %q has neither USING nor WITH CHECK", p.Name)
	}
	if p.Kind != PolicyPermissive && p.Kind != PolicyRestrictive {
		return aclErr(CodeBadPolicy, "unknown policy kind %q", p.Kind)
	}
	return nil
}

func createPolicy(rec *ACLRecord, st ACLStatement, roles []string, caller ACLCaller, now time.Time) error {
	if !validPolicyName(st.PolicyName) {
		return aclErr(CodeBadRequest, "%q is not a policy name (letters, digits and _)", st.PolicyName)
	}
	if policyIndex(rec, st.PolicyName) >= 0 {
		return aclErr(CodeBadRequest, "table %q already has a policy %q; ALTER POLICY changes it", rec.Table, st.PolicyName)
	}
	sp := st.Policy
	if sp == nil {
		return aclErr(CodeBadRequest, "CREATE POLICY carries no policy")
	}
	p := Policy{Name: st.PolicyName, Kind: strings.ToLower(sp.Kind), Command: strings.ToUpper(sp.Command),
		UsingWritten: sp.UsingWritten, CheckWritten: sp.CheckWritten, Dialect: sp.Dialect,
		By: caller.Peer.Acting.User, At: now}
	if p.Kind == "" {
		p.Kind = PolicyPermissive
	}
	if p.Command == "" {
		p.Command = PolicyAll
	}
	var err error
	if p.Roles, err = policyRoles(roles); err != nil {
		return err
	}
	if p.Using, err = checkSide("USING", sp.Using); err != nil {
		return err
	}
	if p.WithCheck, err = checkSide("WITH CHECK", sp.WithCheck); err != nil {
		return err
	}
	if err := validatePolicy(&p); err != nil {
		return err
	}
	rec.Policies = append(rec.Policies, p)
	return nil
}

func alterPolicy(rec *ACLRecord, st ACLStatement, roles []string, caller ACLCaller, now time.Time) error {
	i := policyIndex(rec, st.PolicyName)
	if i < 0 {
		return aclErr(CodeBadRequest, "table %q has no policy %q", rec.Table, st.PolicyName)
	}
	sp := st.Policy
	if sp == nil || (!sp.HasRoles && !sp.HasUsing && !sp.HasCheck) {
		return aclErr(CodeBadRequest, "ALTER POLICY changes nothing")
	}
	p := rec.Policies[i].Clone()
	var err error
	if sp.HasRoles {
		if p.Roles, err = policyRoles(roles); err != nil {
			return err
		}
	}
	if sp.HasUsing {
		if p.Using, err = checkSide("USING", sp.Using); err != nil {
			return err
		}
		p.UsingWritten = sp.UsingWritten
	}
	if sp.HasCheck {
		if p.WithCheck, err = checkSide("WITH CHECK", sp.WithCheck); err != nil {
			return err
		}
		p.CheckWritten = sp.CheckWritten
	}
	if sp.HasUsing || sp.HasCheck {
		p.Dialect = sp.Dialect
	}
	if err := validatePolicy(&p); err != nil {
		return err
	}
	p.By, p.At = caller.Peer.Acting.User, now
	rec.Policies[i] = p
	return nil
}

func dropPolicy(rec *ACLRecord, name string) error {
	i := policyIndex(rec, name)
	if i < 0 {
		return aclErr(CodeBadRequest, "table %q has no policy %q", rec.Table, name)
	}
	rec.Policies = slices.Delete(rec.Policies, i, i+1)
	return nil
}

// ImpersonationChange is the outcome of GRANT or REVOKE IMPERSONATE. After is nil when nothing
// changes.
type ImpersonationChange struct {
	Grantee string
	Before  *ImpersonationRecord
	After   *ImpersonationRecord
}

// impersonationEntry checks one USERS entry: user@domain, where either part may be a glob
// ('*@example.org'), with no host part, list separator or network.
func impersonationEntry(e string) error {
	user, domain, ok := strings.Cut(e, "@")
	if !ok || user == "" || domain == "" || strings.Contains(domain, "@") {
		return aclErr(CodeBadRequest, "%q is not a user entry; write user@domain (the domain may be a glob)", e)
	}
	if strings.ContainsFunc(e, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r) || strings.ContainsRune(",/()!\\", r)
	}) {
		return aclErr(CodeBadRequest, "%q holds a separator, a host part or a network; an IMPERSONATE entry names users only", e)
	}
	if strings.ContainsAny(user, "*?[]") {
		return aclErr(CodeBadRequest, "%q has a pattern in its user part; an IMPERSONATE entry names each user", e)
	}
	if _, err := path.Match(domain, ""); err != nil {
		return aclErr(CodeBadRequest, "%q: bad domain pattern: %v", e, err)
	}
	for _, r := range reservedDomains {
		if m, err := path.Match(strings.ToLower(domain), r); err != nil || m {
			return aclErr(CodeBadRequest, "%q can name a daemon identity (@%s); an IMPERSONATE entry names users only", e, r)
		}
	}
	return nil
}

// DecideImpersonation decides GRANT or REVOKE IMPERSONATE for caller: ADMINISTRATOR, DAEMON or
// local root, on a finalized node. It does not write anything.
func (a *TableACLs) DecideImpersonation(st ACLStatement, caller ACLCaller, now time.Time) (*ImpersonationChange, error) {
	s := a.stored.Load()
	if s.mode != StoredFinalized {
		return nil, aclErr(CodeNotFinalized, "table ACLs are not finalized on this node (%s): %s", s.mode, s.problem)
	}
	if !a.Enforced() && !caller.superuser() {
		return nil, aclErr(CodeEnforcementOff, "table ACLs are not enforced (HTCONDORDB_ACL_ENFORCE = false); "+
			"only DAEMON or a local root session may change them")
	}
	if !caller.admin() {
		return nil, aclErr(CodeNotOwner, "only ADMINISTRATOR or DAEMON may grant or revoke IMPERSONATE")
	}
	grantees, err := resolvePrincipals(st.Principals, caller)
	if err != nil {
		return nil, err
	}
	if len(grantees) != 1 || grantees[0] == PrincipalPublic || !singleIdentity(grantees[0]) {
		return nil, aclErr(CodeBadRequest, "IMPERSONATE is granted to one service identity, written user@domain")
	}
	grantee := grantees[0]
	if len(st.Users) == 0 {
		return nil, aclErr(CodeBadRequest, "IMPERSONATE names no users")
	}
	for _, u := range st.Users {
		if err := impersonationEntry(u); err != nil {
			return nil, err
		}
	}
	var before *ImpersonationRecord
	if si := s.imps[identityKey(grantee)]; si != nil {
		before = si.rec.Clone()
	}
	rec := before.Clone()
	if rec == nil {
		rec = &ImpersonationRecord{Grantee: grantee}
	}
	changed := false
	for _, u := range st.Users {
		i := slices.IndexFunc(rec.Users, func(x string) bool { return identityKey(x) == identityKey(u) })
		switch {
		case st.Kind == ACLGrantImpersonate && i < 0:
			rec.Users = append(rec.Users, u)
			changed = true
		case st.Kind == ACLRevokeImpersonate && i >= 0:
			rec.Users = slices.Delete(rec.Users, i, i+1)
			changed = true
		}
	}
	if !IsImpersonationKind(st.Kind) {
		return nil, aclErr(CodeBadRequest, "unknown impersonation statement %q", st.Kind)
	}
	if !changed {
		return &ImpersonationChange{Grantee: grantee, Before: before}, nil
	}
	rec.By, rec.At = caller.Peer.Acting.User, now
	rec.Revision++
	rec.ChangedBy, rec.ChangedByActing, rec.ChangedAt = caller.Peer.Session.User, caller.Peer.Acting.User, now
	return &ImpersonationChange{Grantee: grantee, Before: before, After: rec}, nil
}

// String renders the grant as the statement that recreates it.
func (r *ImpersonationRecord) String() string {
	users := make([]string, len(r.Users))
	for i, u := range r.Users {
		users[i] = "'" + strings.ReplaceAll(u, "'", "''") + "'"
	}
	return fmt.Sprintf("GRANT IMPERSONATE ON USERS %s TO '%s'", strings.Join(users, ", "), strings.ReplaceAll(r.Grantee, "'", "''"))
}
