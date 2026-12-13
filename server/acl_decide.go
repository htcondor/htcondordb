package server

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
)

// ACL statement kinds.
const (
	ACLGrant  = "grant"
	ACLRevoke = "revoke"
	ACLOwner  = "owner"
)

// Owner targets of ALTER TABLE ... OWNER TO.
const (
	OwnerToPrincipals  = "principals"
	OwnerToSessionUser = "session_user"
	OwnerToNone        = "none"
)

// Special principals resolved when a statement runs.
const (
	PrincipalCurrentUser = "CURRENT_USER"
	PrincipalSessionUser = "SESSION_USER"
)

// ACLStatement is one ACL statement as the daemon decides it.
type ACLStatement struct {
	// Kind is ACLGrant, ACLRevoke or ACLOwner.
	Kind   string
	Tables []string
	// Privileges of a GRANT or REVOKE.
	Privileges Privilege
	// Principals of a GRANT, REVOKE, or OWNER TO <principals>: PUBLIC, identity entries,
	// CURRENT_USER or SESSION_USER.
	Principals []string
	// OwnerTo is the target of an OWNER statement: OwnerToPrincipals, OwnerToSessionUser or
	// OwnerToNone.
	OwnerTo string
	// Text is the statement as written, for the audit record.
	Text string
	// ExpectRevision, when non-zero, is the revision the caller read; a record at another
	// revision refuses the statement with RevisionMismatch. Only for a one-table statement.
	ExpectRevision int64

	// Row-level security and impersonation (rls_decide.go).
	//
	// RLS is the ALTER TABLE ... ROW LEVEL SECURITY action: RLSEnable, RLSDisable, RLSForce or
	// RLSNoForce.
	RLS string
	// Policy is the policy of CREATE POLICY and ALTER POLICY (for ALTER, only the parts set
	// replace the stored ones); PolicyName names it for every policy statement.
	Policy     *PolicySpec
	PolicyName string
	// Users are the identity entries of GRANT/REVOKE IMPERSONATE ON USERS; Principals names the
	// grantee.
	Users []string
}

// ACLCaller is who runs a statement.
type ACLCaller struct {
	Level Level
	Peer  Peer
	// LocalRoot is a session FS-authenticated on this host as root or the daemon's own user. It
	// may run every ACL statement, as DAEMON may.
	LocalRoot bool
}

func (c ACLCaller) superuser() bool { return c.Level == LevelDaemon || c.LocalRoot }
func (c ACLCaller) admin() bool     { return c.Level == LevelAdministrator || c.superuser() }

// ACL refusal codes. Each refusal carries one beside its text.
const (
	CodeNotOwner         = "NotOwner"
	CodeConfigControlled = "ConfigControlled"
	CodeDaemonOwned      = "DaemonOwned"
	CodeLocked           = "Locked"
	CodeRevisionMismatch = "RevisionMismatch"
	CodeClaimNotAllowed  = "ClaimNotAllowed"
	CodeNotFinalized     = "NotFinalized"
	CodeBadPolicy        = "BadPolicy"
	CodeUnsupported      = "Unsupported"
	// CodeNotLeader: the node does not take ACL statements; the message names the one that does.
	CodeNotLeader = "NotLeader"
	// CodeMemberNotReady: a member of the cluster has not announced ACL support, so a statement
	// that narrows reads is refused (see the note's mixed-version rules).
	CodeMemberNotReady = "MemberNotReady"
	// CodeBadRequest: the request does not parse.
	CodeBadRequest = "BadRequest"
	// CodeEnforcementOff: HTCONDORDB_ACL_ENFORCE is false and the caller is not DAEMON or local root.
	CodeEnforcementOff = "EnforcementOff"
)

// ACLError is a refused ACL statement.
type ACLError struct {
	Code string
	Msg  string
}

func (e *ACLError) Error() string { return e.Msg }

func aclErr(code, format string, args ...any) *ACLError {
	return &ACLError{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// AsACLError returns err's ACLError, or one with CodeBadRequest.
func AsACLError(err error) *ACLError {
	var ae *ACLError
	if errors.As(err, &ae) {
		return ae
	}
	return &ACLError{Code: CodeBadRequest, Msg: err.Error()}
}

// ACLChange is the outcome of a statement for one table. Before is nil for a table with no record;
// After is nil when nothing changes.
type ACLChange struct {
	Table  string
	Before *ACLRecord
	After  *ACLRecord
}

// Decide decides st for caller against the current registry and returns the record of each table
// it changes. A refusal changes nothing, on any table. narrowGate, when non-nil, is asked before a
// statement that narrows reads (REVOKE SELECT, GRANT DECRYPT) and refuses it with its error.
//
// Decide does not write anything; the caller writes the After records under Lock.
func (a *TableACLs) Decide(st ACLStatement, caller ACLCaller, now time.Time, narrowGate func() error) ([]ACLChange, error) {
	s := a.stored.Load()
	if s.mode != StoredFinalized {
		return nil, aclErr(CodeNotFinalized, "table ACLs are not finalized on this node (%s): %s", s.mode, s.problem)
	}
	cfg := a.cfg.Load()
	if !cfg.Enforce && !caller.superuser() {
		return nil, aclErr(CodeEnforcementOff, "table ACLs are not enforced (HTCONDORDB_ACL_ENFORCE = false); "+
			"only DAEMON or a local root session may change them")
	}
	if len(st.Tables) == 0 {
		return nil, aclErr(CodeBadRequest, "the statement names no table")
	}
	if st.ExpectRevision != 0 && len(st.Tables) != 1 {
		return nil, aclErr(CodeBadRequest, "an expected revision applies to one table only")
	}
	principals, err := resolvePrincipals(st.Principals, caller)
	if err != nil {
		return nil, err
	}
	// The edit view applies stored records whatever HTCONDORDB_ACL_ENFORCE says: a statement edits
	// the stored record.
	editCfg := *cfg
	editCfg.Enforce = true
	os := a.owners.snap.Load()

	var changes []ACLChange
	seen := map[string]bool{}
	for _, t := range st.Tables {
		if seen[foldTable(t)] {
			continue
		}
		seen[foldTable(t)] = true
		if err := validTableName(t); err != nil {
			return nil, err
		}
		e := a.effective(t, os, &editCfg, s)
		if st.ExpectRevision != 0 {
			var rev int64
			if e.Record != nil {
				rev = e.Record.Revision
			}
			if rev != st.ExpectRevision {
				return nil, aclErr(CodeRevisionMismatch, "table %q is at revision %d, not %d", t, rev, st.ExpectRevision)
			}
		}
		var after *ACLRecord
		switch st.Kind {
		case ACLGrant, ACLRevoke:
			after, err = a.decideGrant(st, principals, caller, e, now, narrowGate)
		case ACLOwner:
			after, err = a.decideOwner(st, principals, caller, e, &editCfg, now)
		default:
			after, err = a.decideRowSecurity(st, principals, caller, e, now, narrowGate)
		}
		if err != nil {
			return nil, err
		}
		changes = append(changes, ACLChange{Table: t, Before: e.Record.Clone(), After: after})
	}
	return changes, nil
}

// validTableName refuses names no table may have.
func validTableName(t string) error {
	if t == "" || strings.ContainsAny(t, "/\\\x00") {
		return aclErr(CodeBadRequest, "%q is not a table name", t)
	}
	if foldTable(t) == TableACLsTable || slices.Contains(CatalogTables(), foldTable(t)) {
		return aclErr(CodeDaemonOwned, "%q is the daemon's own table", t)
	}
	return nil
}

// resolvePrincipals canonicalizes principals, resolving CURRENT_USER and SESSION_USER to the
// caller's exact identities, and checks every entry parses.
func resolvePrincipals(in []string, caller ACLCaller) ([]string, error) {
	var out []string
	for _, p := range in {
		p = CanonicalPrincipal(p)
		switch strings.ToUpper(p) {
		case PrincipalCurrentUser:
			if !caller.Peer.Acting.named() {
				return nil, aclErr(CodeBadRequest, "CURRENT_USER names no authenticated identity")
			}
			p = exactIdentity(caller.Peer.Acting.User)
		case PrincipalSessionUser:
			if !caller.Peer.Session.named() {
				return nil, aclErr(CodeBadRequest, "SESSION_USER names no authenticated identity")
			}
			p = exactIdentity(caller.Peer.Session.User)
		}
		if p == "" {
			return nil, aclErr(CodeBadRequest, "an empty principal")
		}
		if p != PrincipalPublic {
			if _, err := newIdentityMatcher([]string{p}); err != nil {
				return nil, aclErr(CodeBadRequest, "principal %q: %v", p, err)
			}
		}
		if !slices.ContainsFunc(out, func(q string) bool { return strings.EqualFold(q, p) }) {
			out = append(out, p)
		}
	}
	return out, nil
}

// grantKey is the key grants already holds p under, matched as identity entries match (without
// regard to case), or p itself when it holds none.
func grantKey(grants map[string]Grant, p string) string {
	if _, ok := grants[p]; ok {
		return p
	}
	for k := range grants {
		if strings.EqualFold(k, p) {
			return k
		}
	}
	return p
}

// singleIdentity reports whether p names exactly one identity, user@domain: one '@' with a
// non-empty user and domain, and none of the characters an ALLOW_* entry list gives meaning to --
// a separator (',', space), a host part ('/'), or a pattern ('*', '?', '[', ']'). An owner, a
// claimer and a grantee must be one; REVOKE accepts any entry, to remove one stored earlier.
func singleIdentity(p string) bool {
	user, domain, ok := strings.Cut(p, "@")
	if !ok || user == "" || domain == "" || strings.Contains(domain, "@") {
		return false
	}
	return !strings.ContainsFunc(p, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r) || strings.ContainsRune(",/*?[]()!", r)
	})
}

// exactIdentity is a user identity as an entry matching only that identity: no host part.
func exactIdentity(user string) string {
	if i := strings.IndexByte(user, '/'); i >= 0 {
		user = user[:i]
	}
	return user
}

// mayEditACL decides whether caller may change e's privileges (or release its owner): its owner
// at WRITE, ADMINISTRATOR or DAEMON; only ADMINISTRATOR and DAEMON on a locked table.
func mayEditACL(caller ACLCaller, e *EffectiveACL, what string) error {
	if caller.admin() {
		return nil
	}
	if e.Locked {
		return aclErr(CodeLocked, "the ACL of table %q is locked (%s); only ADMINISTRATOR or DAEMON may %s",
			e.Table, tableKnob(e.Table, "_ACL_LOCKED"), what)
	}
	if caller.Level >= LevelWrite && e.isOwner(func(m *identityMatcher) bool { return m.admits(caller.Peer) }) {
		return nil
	}
	return aclErr(CodeNotOwner, "only the owner of table %q, ADMINISTRATOR or DAEMON may %s", e.Table, what)
}

func tableKnob(table, suffix string) string {
	return "HTCONDORDB_TABLE_" + strings.ToUpper(table) + suffix
}

func (a *TableACLs) decideGrant(st ACLStatement, principals []string, caller ACLCaller, e *EffectiveACL,
	now time.Time, narrowGate func() error) (*ACLRecord, error) {
	verb := "GRANT"
	if st.Kind == ACLRevoke {
		verb = "REVOKE"
	}
	if st.Privileges == 0 {
		return nil, aclErr(CodeBadRequest, "%s names no privilege", verb)
	}
	if len(principals) == 0 {
		return nil, aclErr(CodeBadRequest, "%s names no principal", verb)
	}
	if st.Kind == ACLGrant {
		for _, p := range principals {
			if p != PrincipalPublic && !singleIdentity(p) {
				return nil, aclErr(CodeBadRequest, "%q is not one identity; a grantee is PUBLIC or written user@domain", p)
			}
		}
	}
	if st.Privileges&PrivDecrypt != 0 && !caller.superuser() {
		return nil, aclErr(CodeNotOwner, "only DAEMON may %s DECRYPT", verb)
	}
	if e.OwnerSource == SourceDaemon && st.Privileges&(PrivInsert|PrivUpdate|PrivDelete) != 0 {
		return nil, aclErr(CodeDaemonOwned, "table %q is maintained by a writer in this daemon (%s); "+
			"only SELECT and DECRYPT may be granted or revoked on it", e.Table, strings.Join(e.DaemonOwners, ", "))
	}
	if err := mayEditACL(caller, e, "change its privileges"); err != nil {
		return nil, err
	}
	narrows := (st.Kind == ACLRevoke && st.Privileges&PrivSelect != 0) ||
		(st.Kind == ACLGrant && st.Privileges&PrivDecrypt != 0)
	if narrows && narrowGate != nil {
		if err := narrowGate(); err != nil {
			return nil, err
		}
	}
	rec := e.Record.Clone()
	if rec == nil {
		rec = &ACLRecord{Table: e.Table}
	}
	if rec.Grants == nil {
		// The first GRANT or REVOKE stores the default and applies the change to it.
		rec.Grants = map[string]Grant{}
		for p, g := range storableDefaults(e) {
			rec.Grants[p] = g
		}
	}
	changed := e.Record == nil || e.Record.Grants == nil
	for _, p := range principals {
		p = grantKey(rec.Grants, p)
		g := rec.Grants[p]
		next := g.Privileges | st.Privileges
		if st.Kind == ACLRevoke {
			next = g.Privileges &^ st.Privileges
		}
		if next == g.Privileges {
			continue
		}
		changed = true
		if next == 0 {
			delete(rec.Grants, p)
			continue
		}
		rec.Grants[p] = Grant{Privileges: next, By: caller.Peer.Acting.User, At: now}
	}
	if !changed {
		return nil, nil
	}
	stamp(rec, caller, now)
	return rec, nil
}

func (a *TableACLs) decideOwner(st ACLStatement, principals []string, caller ACLCaller, e *EffectiveACL,
	cfg *aclConfig, now time.Time) (*ACLRecord, error) {
	match := func(m *identityMatcher) bool { return m.admits(caller.Peer) }
	switch e.OwnerSource {
	case SourceDaemon:
		return nil, aclErr(CodeDaemonOwned, "table %q is maintained by a writer in this daemon (%s); its owner "+
			"cannot be changed", e.Table, strings.Join(e.DaemonOwners, ", "))
	case SourceConfig:
		if st.OwnerTo == OwnerToSessionUser && !caller.admin() && caller.Level >= LevelWrite && e.isOwner(match) {
			return nil, nil // already the caller's, through config
		}
		return nil, aclErr(CodeConfigControlled, "the owner of table %q is set by %s; change the configuration "+
			"instead", e.Table, tableKnob(e.Table, "_OWNER"))
	}
	rec := e.Record.Clone()
	if rec == nil {
		rec = &ACLRecord{Table: e.Table}
	}
	var newOwner []string
	switch st.OwnerTo {
	case OwnerToNone:
		if err := mayEditACL(caller, e, "release its owner"); err != nil {
			return nil, err
		}
		if len(rec.Owner) == 0 {
			return nil, nil
		}
	case OwnerToSessionUser:
		if !caller.Peer.Session.named() {
			return nil, aclErr(CodeClaimNotAllowed, "a session with no authenticated identity cannot own a table")
		}
		if !singleIdentity(exactIdentity(caller.Peer.Session.User)) {
			// Stored as an owner it would be an entry matching identities other than the claimer.
			return nil, aclErr(CodeClaimNotAllowed, "the identity %q is not one user@domain and cannot own a table",
				caller.Peer.Session.User)
		}
		newOwner = []string{exactIdentity(caller.Peer.Session.User)}
		if !caller.admin() {
			if caller.Level < LevelWrite {
				return nil, aclErr(CodeClaimNotAllowed, "claiming table %q needs WRITE", e.Table)
			}
			if e.OwnerSource == SourceStored {
				if e.isOwner(match) {
					return nil, nil // first claim wins, and it was ours
				}
				return nil, aclErr(CodeNotOwner, "table %q is already owned (stored owner)", e.Table)
			}
			if e.Locked {
				return nil, aclErr(CodeLocked, "the ACL of table %q is locked (%s)", e.Table, tableKnob(e.Table, "_ACL_LOCKED"))
			}
			if !cfg.claimAllowed(caller.Peer.Session, caller.Peer.Addr, e.Table) {
				return nil, aclErr(CodeClaimNotAllowed, "claiming table %q is not allowed for this identity "+
					"(HTCONDORDB_ACL_CLAIM, HTCONDORDB_ACL_CLAIM_TABLES)", e.Table)
			}
		}
	case OwnerToPrincipals:
		if !caller.admin() {
			return nil, aclErr(CodeNotOwner, "only ADMINISTRATOR or DAEMON may give table %q an owner; "+
				"a service claims an unowned table with OWNER TO SESSION_USER", e.Table)
		}
		for _, p := range principals {
			if p == PrincipalPublic {
				return nil, aclErr(CodeBadRequest, "PUBLIC cannot own a table")
			}
			if !singleIdentity(p) {
				return nil, aclErr(CodeBadRequest, "%q is not one identity; an owner is written user@domain", p)
			}
		}
		if len(principals) == 0 {
			return nil, aclErr(CodeBadRequest, "OWNER TO names no principal")
		}
		newOwner = principals
	default:
		return nil, aclErr(CodeBadRequest, "unknown OWNER TO target %q", st.OwnerTo)
	}
	if slices.Equal(rec.Owner, newOwner) {
		return nil, nil
	}
	transferGrants(rec, newOwner, caller, now)
	rec.Owner = slices.Clone(newOwner)
	if len(newOwner) > 0 {
		rec.OwnerBy, rec.OwnerAt = caller.Peer.Acting.User, now
	} else {
		rec.OwnerBy, rec.OwnerAt = "", time.Time{}
	}
	stamp(rec, caller, now)
	return rec, nil
}

// transferGrants moves the privileges stored for the old owner's entries to the new owner, as
// PostgreSQL's ALTER ... OWNER TO does. With no stored privileges there is nothing to move: the
// default follows the owner. DECRYPT moves only when the caller may grant it (DAEMON or local
// root); otherwise the old owner's DECRYPT ends with its ownership.
func transferGrants(rec *ACLRecord, newOwner []string, caller ACLCaller, now time.Time) {
	if rec.Grants == nil || len(rec.Owner) == 0 {
		return
	}
	var moved Privilege
	for _, o := range rec.Owner {
		k := grantKey(rec.Grants, o)
		if g, ok := rec.Grants[k]; ok {
			moved |= g.Privileges
			delete(rec.Grants, k)
		}
	}
	if !caller.superuser() {
		moved &^= PrivDecrypt
	}
	if moved == 0 {
		return
	}
	for _, o := range newOwner {
		k := grantKey(rec.Grants, o)
		g := rec.Grants[k]
		rec.Grants[k] = Grant{Privileges: g.Privileges | moved, By: caller.Peer.Acting.User, At: now}
	}
}

// storableDefaults is the default ACL a first GRANT or REVOKE stores: the defaults less a config
// owner's entries, whose rights come from the config while it names them and are never stored.
func storableDefaults(e *EffectiveACL) map[string]Grant {
	d := DefaultGrants(e.defaultSrc, e.Owner)
	if e.OwnerSource == SourceConfig {
		for p := range d {
			if p != PrincipalPublic {
				delete(d, p)
			}
		}
	}
	return d
}

func stamp(rec *ACLRecord, caller ACLCaller, now time.Time) {
	rec.Revision++
	rec.ChangedBy = caller.Peer.Session.User
	rec.ChangedByActing = caller.Peer.Acting.User
	rec.ChangedAt = now
}
