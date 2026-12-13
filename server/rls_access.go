package server

import (
	"fmt"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/golang-htcondor/authz"
)

// How a table's row-level security reaches a connection: the stored policies compiled once per
// record (compileRLS), and bound per acting identity (rowsFor) into the dbrpc RowSecurity the
// connection's TableAccess carries.

// compiledRLS is a record's row-level security, checked and ready to bind.
type compiledRLS struct {
	enabled, forced bool
	policies        []compiledPolicy

	mu    sync.Mutex
	bound map[string]*dbrpc.RowSecurity // bindKey -> bound policies
}

// maxBoundIdentities bounds the bound sets a record keeps; past it they are rebuilt on demand.
const maxBoundIdentities = 4096

type compiledPolicy struct {
	p      Policy
	cmds   dbrpc.RowCommand
	using  string // canonical, or "" for none
	check  string
	public bool
	roles  []string // user@domain identities, compared as authz.SameUser compares them
	// invalid says why the policy cannot be applied: it failed the expression rules when it was
	// loaded (a function this build does not have, say). Its commands then admit no row for a
	// connection it applies to.
	invalid string
}

// policyCommands maps a policy's command to dbrpc's.
func policyCommands(cmd string) (dbrpc.RowCommand, bool) {
	switch strings.ToUpper(cmd) {
	case PolicyAll, "":
		return dbrpc.RowAll, true
	case PolicySelect:
		return dbrpc.RowSelect, true
	case PolicyInsert:
		return dbrpc.RowInsert, true
	case PolicyUpdate:
		return dbrpc.RowUpdate, true
	case PolicyDelete:
		return dbrpc.RowDelete, true
	}
	return 0, false
}

// compileRLS checks a record's policies, as when a stored policy is loaded. A policy that fails
// -- its expressions, or a role that is not PUBLIC or one identity -- is kept, marked invalid, so
// it fails closed where it applies; the record is still applied.
func compileRLS(r *ACLRecord) *compiledRLS {
	if !r.hasRLS() {
		return nil
	}
	c := &compiledRLS{enabled: r.RLSEnabled, forced: r.RLSForced}
	for i := range r.Policies {
		p := r.Policies[i]
		cp := compiledPolicy{p: p}
		cmds, ok := policyCommands(p.Command)
		cp.cmds = cmds
		if !ok {
			cp.invalid = fmt.Sprintf("unknown command %q", p.Command)
			cp.cmds = dbrpc.RowAll
		}
		for _, side := range []struct {
			text string
			out  *string
		}{{p.Using, &cp.using}, {p.WithCheck, &cp.check}} {
			if side.text == "" || cp.invalid != "" {
				continue
			}
			canon, err := CheckPolicyExpr(side.text)
			if err != nil {
				cp.invalid = err.Error()
				continue
			}
			*side.out = canon
		}
		if p.Kind != PolicyPermissive && p.Kind != PolicyRestrictive && cp.invalid == "" {
			cp.invalid = fmt.Sprintf("unknown kind %q", p.Kind)
		}
		for _, role := range p.Roles {
			if role == PrincipalPublic {
				cp.public = true
				continue
			}
			if !singleIdentity(role) {
				// It matches nobody, and the policy admits nothing for anyone: a restrictive one
				// may have been meant for everyone it could have named.
				if cp.invalid == "" {
					cp.invalid = fmt.Sprintf("role %q is not one identity", role)
				}
				cp.public = true
				continue
			}
			cp.roles = append(cp.roles, role)
		}
		if len(p.Roles) == 0 {
			// Every stored policy names its roles (PUBLIC at least); one that names none could not
			// be read, and applies to everyone so that it admits nothing.
			cp.public = true
			if cp.invalid == "" {
				cp.invalid = "names no roles"
			}
		}
		c.policies = append(c.policies, cp)
	}
	return c
}

// invalidPolicies lists the policies of the record that cannot be applied, and why.
func (c *compiledRLS) invalidPolicies() map[string]string {
	if c == nil {
		return nil
	}
	out := map[string]string{}
	for i := range c.policies {
		cp := &c.policies[i]
		if cp.invalid != "" {
			out[cp.p.Name] = cp.invalid
		}
	}
	return out
}

// IsActing reports whether the connection runs as a user other than the one it authenticated
// as (SET ROLE, or a request acting for a user).
func (p Peer) IsActing() bool { return p.Acting != p.Session }

// rowsFor is the row-level security peer is held to on the table sr records: nil when the table
// has none enabled, for a DAEMON session not acting for anyone, and for the table's owner unless
// FORCE (§5.5). The owner check reads the acting identity: a service acting for a user is not the
// owner for that request.
func (a *TableACLs) rowsFor(level Level, peer Peer, sr *storedRecord, owners []string) *dbrpc.RowSecurity {
	if sr == nil || sr.rls == nil || !sr.rls.enabled {
		return nil
	}
	acting := peer.IsActing()
	if level == LevelDaemon && !acting {
		return nil
	}
	owner := isExactOwner(peer.Acting, owners)
	if owner && !sr.rls.forced {
		return nil
	}
	c := sr.rls
	var applies []int
	for i := range c.policies {
		cp := &c.policies[i]
		ok := cp.public
		for _, r := range cp.roles {
			ok = ok || sameIdentity(peer.Acting, r)
		}
		if ok {
			applies = append(applies, i)
		}
	}
	key := fmt.Sprintf("%s\x00%v\x00%s\x00%v\x00%v\x00%v", peer.Acting.User, peer.Acting.Authenticated,
		peer.Session.User, peer.Session.Authenticated, owner, applies)
	c.mu.Lock()
	if rs := c.bound[key]; rs != nil {
		c.mu.Unlock()
		return rs
	}
	c.mu.Unlock()

	id := BindIdentity{Acting: peer.Acting, Session: peer.Session}
	rs := &dbrpc.RowSecurity{Note: rlsNote(peer, owner)}
	for _, i := range applies {
		cp := &c.policies[i]
		rp := dbrpc.RowPolicy{Name: cp.p.Name, Restrictive: cp.p.Restrictive(), Commands: cp.cmds, Invalid: cp.invalid}
		if rp.Invalid == "" {
			var err error
			if cp.using != "" {
				if rp.Using, err = BindPolicyExpr(cp.using, id); err != nil {
					rp.Invalid = err.Error()
				}
			}
			if cp.check != "" && rp.Invalid == "" {
				if rp.Check, err = BindPolicyExpr(cp.check, id); err != nil {
					rp.Invalid = err.Error()
				}
			}
		}
		rs.Policies = append(rs.Policies, rp)
	}
	c.mu.Lock()
	if c.bound == nil || len(c.bound) >= maxBoundIdentities {
		c.bound = map[string]*dbrpc.RowSecurity{}
	}
	c.bound[key] = rs
	c.mu.Unlock()
	return rs
}

func rlsNote(peer Peer, owner bool) string {
	who := "unauthenticated"
	if peer.Acting.named() {
		who = exactIdentity(peer.Acting.User)
	}
	var why []string
	if owner {
		why = append(why, "owner, FORCE ROW LEVEL SECURITY")
	} else {
		why = append(why, "not owner")
	}
	why = append(why, "RLS enabled")
	note := "acting as " + who
	if peer.IsActing() && peer.Session.named() {
		note += " for session " + exactIdentity(peer.Session.User)
	}
	return note + " (" + strings.Join(why, ", ") + ")"
}

// --- impersonation grants ---

type storedImp struct {
	rec *ImpersonationRecord
}

func compileImpersonations(in []*ImpersonationRecord, bad []string) (map[string]*storedImp, []string) {
	out := map[string]*storedImp{}
	for _, r := range in {
		var kept []string
		for _, u := range r.Users {
			if err := impersonationEntry(u); err != nil {
				bad = append(bad, fmt.Sprintf("impersonation grant to %q: entry %q ignored: %v", r.Grantee, u, err))
				continue
			}
			kept = append(kept, u)
		}
		rc := *r
		rc.Users = kept
		// A grant whose users were all revoked stays, so its revision carries on, and names nobody.
		out[identityKey(r.Grantee)] = &storedImp{rec: &rc}
	}
	return out, bad
}

// Impersonation returns the stored IMPERSONATE grant to grantee, or nil.
func (a *TableACLs) Impersonation(grantee string) *ImpersonationRecord {
	if si := a.stored.Load().imps[identityKey(grantee)]; si != nil {
		return si.rec.Clone()
	}
	return nil
}

// Impersonations returns every stored IMPERSONATE grant.
func (a *TableACLs) Impersonations() []*ImpersonationRecord {
	s := a.stored.Load()
	out := make([]*ImpersonationRecord, 0, len(s.imps))
	for _, k := range sortedPrincipals(s.imps) {
		out = append(out, s.imps[k].rec.Clone())
	}
	return out
}

// MayImpersonate decides whether a connection authenticated as session may act as user: table
// ACLs enforced and finalized, user one exact identity, and an IMPERSONATE grant to session's
// exact identity whose entries name user. The error says why not.
func (a *TableACLs) MayImpersonate(session Identity, user string) error {
	if !a.Enforced() {
		return fmt.Errorf("table ACLs are not enforced (HTCONDORDB_ACL_ENFORCE = false), so no connection acts for a user")
	}
	s := a.stored.Load()
	if s.mode != StoredFinalized {
		return fmt.Errorf("table ACLs are not finalized on this node (%s)", s.mode)
	}
	if !session.named() {
		return fmt.Errorf("an unauthenticated session cannot act for a user")
	}
	if !singleIdentity(user) {
		return fmt.Errorf("%q is not one identity; an acting user is written user@domain", user)
	}
	if reservedDomain(user) {
		return fmt.Errorf("%s is a daemon identity; no connection acts for it", user)
	}
	si := s.imps[identityKey(exactIdentity(session.User))]
	if si == nil || !impersonationCovers(si.rec.Users, user) {
		return fmt.Errorf("%s holds no IMPERSONATE grant naming %s", exactIdentity(session.User), user)
	}
	return nil
}

// impersonationVersion changes whenever session's IMPERSONATE grant does.
func (a *TableACLs) impersonationVersion(session Identity) uint64 {
	si := a.stored.Load().imps[identityKey(exactIdentity(session.User))]
	if si == nil {
		return 0x51
	}
	return uint64(si.rec.Revision)<<8 | 0x52
}

// RLSEnabled reports whether table has row-level security enabled in an applied stored record.
func (a *TableACLs) RLSEnabled(table string) bool {
	if !a.Enforced() {
		return false
	}
	s := a.stored.Load()
	if s.mode != StoredFinalized {
		return false
	}
	sr := s.records[foldTable(table)]
	return sr != nil && sr.rec.RLSEnabled
}

// sameIdentity reports whether id is the one identity entry names (user@domain), as HTCondor
// compares two fully qualified users: the user part exactly, the domain without regard to case.
func sameIdentity(id Identity, entry string) bool {
	return id.named() && singleIdentity(entry) && authz.SameUser(exactIdentity(id.User), entry)
}

// isExactOwner reports whether id is one of owners, each of which counts only when it names one
// identity. An owner entry that is a pattern, a list or carries a host part (possible only from
// configuration) owns the table but does not exempt anyone from its row-level security.
func isExactOwner(id Identity, owners []string) bool {
	for _, o := range owners {
		if sameIdentity(id, o) {
			return true
		}
	}
	return false
}

// impersonationCovers reports whether one of entries names user: the user parts equal, exactly,
// and the domain matching the entry's, which may be a glob, without regard to case.
func impersonationCovers(entries []string, user string) bool {
	u, d, ok := strings.Cut(user, "@")
	if !ok {
		return false
	}
	for _, e := range entries {
		eu, ed, ok := strings.Cut(e, "@")
		if !ok || eu != u {
			continue
		}
		if m, err := path.Match(strings.ToLower(ed), strings.ToLower(d)); err == nil && m {
			return true
		}
	}
	return false
}

// reservedDomains are the domains of HTCondor's own daemon identities: no grant names them, and
// no connection acts for one.
var reservedDomains = []string{"family", "parent", "unmapped", "child", "execute-side"}

func reservedDomain(id string) bool {
	_, d, _ := strings.Cut(id, "@")
	return slices.Contains(reservedDomains, strings.ToLower(d))
}
