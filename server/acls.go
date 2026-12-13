package server

import (
	"fmt"
	"hash/fnv"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/PelicanPlatform/classad/dbrpc"
)

// TableACLs is the effective ACL of every table: the in-process and config owners TableOwners
// holds, the per-table config locks, and the records stored in TableACLsTable. Inputs, in
// increasing precedence: stored records, config, in-process owners.
//
// The request gates (Access, DDLGate) read lock-free snapshots on every request, so a change
// applies to the next request on an existing connection. ACL statements are serialized by
// Lock/Unlock (see the DBTableACL controller).
//
// A nil *TableACLs is the behaviour before table ACLs existed: TableOwners alone.
type TableACLs struct {
	owners *TableOwners

	// writeMu serializes ACL statements: the check and the record write happen under it.
	writeMu sync.Mutex

	cfg    atomic.Pointer[aclConfig]
	stored atomic.Pointer[storedACLs]

	// catalog answers whether a table exists, and lists them. Set by the Service.
	exists func(table string) bool
	list   func() []string
	// isView answers whether a name is a materialized view. Set by the Service.
	isView func(name string) bool
}

// ACLConfig is the configuration side of the ACLs.
type ACLConfig struct {
	// Enforce is HTCONDORDB_ACL_ENFORCE. False ignores every stored record: config owners and
	// in-process writers only, as before table ACLs.
	Enforce bool
	// Locked holds the tables with HTCONDORDB_TABLE_<NAME>_ACL_LOCKED = true.
	Locked []string
	// Claim is HTCONDORDB_ACL_CLAIM: the identity entries that may claim a table. Empty disables
	// claims.
	Claim []string
	// ClaimTables is HTCONDORDB_ACL_CLAIM_TABLES: the table-name globs that may be claimed.
	ClaimTables []string
}

// DefaultACLConfig is the configuration with no knob set.
func DefaultACLConfig() ACLConfig {
	return ACLConfig{Enforce: true, Claim: []string{"*"}, ClaimTables: []string{"*"}}
}

type aclConfig struct {
	ACLConfig
	locked map[string]bool
	claim  *identityMatcher // nil: claims disabled
}

// StoredMode is what this node can establish about TableACLsTable (see the daemon's finalization).
type StoredMode uint8

const (
	// StoredFinalized: table ACLs are finalized here and TableACLsTable carries this node's
	// finalization, so its records apply.
	StoredFinalized StoredMode = iota
	// StoredUnfinalized: table ACLs are not finalized, so no stored rule can be legitimate; any
	// rows TableACLsTable holds are ignored, as a daemon without table ACLs ignores them.
	StoredUnfinalized
	// StoredUnverified: stored rules may exist, but this node cannot establish that
	// TableACLsTable is the one it finalized. Its records are not applied, and below DAEMON every
	// table they name is refused (Named, All).
	StoredUnverified
)

func (m StoredMode) String() string {
	switch m {
	case StoredFinalized:
		return "finalized"
	case StoredUnfinalized:
		return "unfinalized"
	}
	return "unverified"
}

// StoredInput is the stored input as the daemon read it from TableACLsTable.
type StoredInput struct {
	Mode StoredMode
	// Problem says why Mode is not StoredFinalized.
	Problem string
	// Records are applied when Mode is StoredFinalized.
	Records []*ACLRecord
	// Named lists the tables an unverified TableACLsTable's rows name; All is set when some row
	// names none that can be read.
	Named []string
	All   bool
	// Impersonations are the stored IMPERSONATE grants, applied with Records.
	Impersonations []*ImpersonationRecord
}

// storedACLs is the stored input: the records of TableACLsTable as last loaded.
type storedACLs struct {
	mode    StoredMode
	problem string
	records map[string]*storedRecord // folded table name -> record; finalized only
	named   map[string]bool          // folded tables an unverified table_acls names
	all     bool
	imps    map[string]*storedImp // folded grantee -> IMPERSONATE grant; finalized only
}

// applied reports whether stored records apply.
func (s *storedACLs) applied(enforce bool) bool { return enforce && s.mode == StoredFinalized }

// withheld reports whether folded table k is refused below DAEMON because an unverified
// table_acls names it.
func (s *storedACLs) withheld(k string, enforce bool) bool {
	return enforce && s.mode == StoredUnverified && (s.all || s.named[k])
}

type storedRecord struct {
	rec    *ACLRecord
	owner  *identityMatcher            // nil when the record sets no owner
	grants map[string]*identityMatcher // principal (not PUBLIC) -> matcher
	rls    *compiledRLS                // nil when the record stores no row-level security
}

// NewTableACLs returns the registry over owners, with the default configuration and no stored
// records.
func NewTableACLs(owners *TableOwners) *TableACLs {
	a := &TableACLs{owners: owners}
	_ = a.SetConfig(DefaultACLConfig())
	a.stored.Store(&storedACLs{mode: StoredFinalized, records: map[string]*storedRecord{}})
	return a
}

// Owners is the in-process and config owner registry beneath the ACLs.
func (a *TableACLs) Owners() *TableOwners { return a.owners }

// SetCatalog tells the registry how to see which tables exist, and which names are views.
func (a *TableACLs) SetCatalog(exists func(string) bool, list func() []string, isView func(string) bool) {
	a.exists, a.list, a.isView = exists, list, isView
}

// defaultSource is the owner source whose default grants table has: its own, except that an
// unowned view defaults as a table no session writes does -- PUBLIC SELECT -- since a view's rows
// are maintained from its base, and reads through it are also decided against the base.
func (a *TableACLs) defaultSource(ownerSource, table string) string {
	if ownerSource == "" && a.isView != nil && a.isView(table) {
		return SourceDaemon
	}
	return ownerSource
}

// SetConfig replaces the configuration input. An entry list that cannot be parsed changes nothing.
func (a *TableACLs) SetConfig(c ACLConfig) error {
	nc := &aclConfig{ACLConfig: c, locked: map[string]bool{}}
	for _, t := range c.Locked {
		nc.locked[foldTable(t)] = true
	}
	if len(c.Claim) > 0 {
		m, err := newIdentityMatcher(c.Claim)
		if err != nil {
			return fmt.Errorf("HTCONDORDB_ACL_CLAIM: %w", err)
		}
		nc.claim = m
	}
	for _, g := range c.ClaimTables {
		if _, err := path.Match(strings.ToLower(g), ""); err != nil {
			return fmt.Errorf("HTCONDORDB_ACL_CLAIM_TABLES: bad glob %q: %w", g, err)
		}
	}
	a.cfg.Store(nc)
	return nil
}

// Config returns the configuration input.
func (a *TableACLs) Config() ACLConfig { return a.cfg.Load().ACLConfig }

// Enforced reports whether stored records are applied.
func (a *TableACLs) Enforced() bool { return a.cfg.Load().Enforce }

// SetStored replaces the stored input. Records that cannot be matched (an entry that does not
// parse) are dropped with an error naming them; the rest are applied.
func (a *TableACLs) SetStored(in StoredInput) error {
	s := &storedACLs{mode: in.Mode, problem: in.Problem, records: map[string]*storedRecord{},
		named: map[string]bool{}, all: in.All}
	for _, t := range in.Named {
		s.named[foldTable(t)] = true
	}
	var bad []string
	for _, r := range in.Records {
		sr, err := compileRecord(r)
		if err != nil {
			bad = append(bad, err.Error())
		}
		if sr != nil {
			s.records[foldTable(r.Table)] = sr
		}
	}
	s.imps, bad = compileImpersonations(in.Impersonations, bad)
	a.stored.Store(s)
	if len(bad) > 0 {
		return fmt.Errorf("stored ACL records not applied: %s", strings.Join(bad, "; "))
	}
	return nil
}

// compileRecord builds the matchers of a stored record. Every stored owner and principal is one
// identity (singleIdentity); an entry that is not -- a pattern, a list, a host -- is dropped from
// the record and reported in the error, and the rest of the record applies.
func compileRecord(r *ACLRecord) (*storedRecord, error) {
	var dropped []string
	r = r.Clone()
	if slices.ContainsFunc(r.Owner, func(o string) bool { return !singleIdentity(o) }) {
		dropped = append(dropped, fmt.Sprintf("owner %q", strings.Join(r.Owner, ", ")))
		r.Owner = nil
	}
	for p := range r.Grants {
		if p != PrincipalPublic && !singleIdentity(p) {
			dropped = append(dropped, fmt.Sprintf("principal %q", p))
			delete(r.Grants, p)
		}
	}
	sr := &storedRecord{rec: r, grants: map[string]*identityMatcher{}}
	if len(r.Owner) > 0 {
		m, err := newIdentityMatcher(r.Owner)
		if err != nil {
			return nil, fmt.Errorf("table %q owner: %w", r.Table, err)
		}
		sr.owner = m
	}
	for p := range r.Grants {
		if p == PrincipalPublic {
			continue
		}
		m, err := newIdentityMatcher([]string{p})
		if err != nil {
			return nil, fmt.Errorf("table %q principal %q: %w", r.Table, p, err)
		}
		sr.grants[p] = m
	}
	sr.rls = compileRLS(r)
	if len(dropped) > 0 {
		slices.Sort(dropped)
		return sr, fmt.Errorf("table %q: not one identity, ignored: %s", r.Table, strings.Join(dropped, ", "))
	}
	return sr, nil
}

// Finalization reports what this node established about TableACLsTable, and why it is not
// finalized.
func (a *TableACLs) Finalization() (StoredMode, string) {
	s := a.stored.Load()
	return s.mode, s.problem
}

// Finalized reports whether table ACLs are finalized here and their records apply.
func (a *TableACLs) Finalized() bool { return a.stored.Load().mode == StoredFinalized }

// Record returns the stored record of table (applied or not), or nil.
func (a *TableACLs) Record(table string) *ACLRecord {
	if sr := a.stored.Load().records[foldTable(table)]; sr != nil {
		return sr.rec.Clone()
	}
	return nil
}

// Records returns every stored record.
func (a *TableACLs) Records() []*ACLRecord {
	s := a.stored.Load()
	out := make([]*ACLRecord, 0, len(s.records))
	for _, k := range sortedPrincipals(s.records) {
		out = append(out, s.records[k].rec.Clone())
	}
	return out
}

// Lock serializes an ACL statement against every other.
func (a *TableACLs) Lock()   { a.writeMu.Lock() }
func (a *TableACLs) Unlock() { a.writeMu.Unlock() }

// Owner sources.
const (
	SourceDefault = "default"
	SourceStored  = "stored"
	SourceConfig  = "config"
	SourceDaemon  = "daemon"
)

// EffectiveACL is one table's ACL as the gates apply it.
type EffectiveACL struct {
	Table string
	// OwnerSource is "" for an unowned table, else SourceDaemon, SourceConfig or SourceStored.
	OwnerSource string
	// DaemonOwners are the in-process writers that own the table.
	DaemonOwners []string
	// ConfigOwner is the HTCONDORDB_TABLE_<NAME>_OWNER entries; StoredOwner the stored owner's,
	// applied or shadowed.
	ConfigOwner []string
	StoredOwner []string
	// Owner is the owner identity entries in effect (config or stored); nil for an unowned or
	// daemon-owned table.
	Owner []string
	// Locked is HTCONDORDB_TABLE_<NAME>_ACL_LOCKED.
	Locked bool
	// GrantsSource is SourceDefault or SourceStored; Grants the privileges in effect.
	GrantsSource string
	Grants       map[string]Grant
	// Record is the stored record (nil when none), Applied whether it is in effect.
	Record  *ACLRecord
	Applied bool
	// ReservedName is set for a name a new table may not take.
	ReservedName bool
	// defaultSrc is the owner source the default grants follow (defaultSource).
	defaultSrc string

	ownerMatcher  *identityMatcher
	grantMatchers map[string]*identityMatcher
}

// DefaultGrants is the ACL a table with no stored privileges has: today's behaviour as grants.
// An unowned table gives PUBLIC every row privilege; an owned one gives its owner every row
// privilege and PUBLIC SELECT; a daemon-owned one -- and an unowned view (defaultSource) -- gives
// PUBLIC SELECT (no session writes its rows).
func DefaultGrants(ownerSource string, owner []string) map[string]Grant {
	switch ownerSource {
	case "":
		return map[string]Grant{PrincipalPublic: {Privileges: PrivAll}}
	case SourceDaemon:
		return map[string]Grant{PrincipalPublic: {Privileges: PrivSelect}}
	default:
		g := map[string]Grant{PrincipalPublic: {Privileges: PrivSelect}}
		for _, e := range owner {
			g[CanonicalPrincipal(e)] = Grant{Privileges: PrivAll}
		}
		return g
	}
}

// Effective returns table's effective ACL.
func (a *TableACLs) Effective(table string) *EffectiveACL {
	if a == nil {
		return nil
	}
	return a.effective(table, a.owners.snap.Load(), a.cfg.Load(), a.stored.Load())
}

func (a *TableACLs) effective(table string, os *ownersSnapshot, cfg *aclConfig, st *storedACLs) *EffectiveACL {
	k := foldTable(table)
	e := &EffectiveACL{Table: table, Locked: cfg.locked[k]}
	e.DaemonOwners = slices.Clone(os.inproc[k])
	cfgM := os.idents[k]
	if cfgM != nil {
		e.ConfigOwner = slices.Clone(cfgM.entries)
	}
	var sr *storedRecord
	if st.applied(cfg.Enforce) {
		sr = st.records[k]
	}
	if r := st.records[k]; r != nil {
		e.Record = r.rec
		e.StoredOwner = slices.Clone(r.rec.Owner)
		if e.Record.Table != "" {
			e.Table = e.Record.Table
		}
	}
	e.Applied = sr != nil
	switch {
	case len(e.DaemonOwners) > 0:
		e.OwnerSource = SourceDaemon
	case cfgM != nil:
		e.OwnerSource, e.Owner, e.ownerMatcher = SourceConfig, e.ConfigOwner, cfgM
	case sr != nil && sr.owner != nil:
		e.OwnerSource, e.Owner, e.ownerMatcher = SourceStored, slices.Clone(sr.rec.Owner), sr.owner
	}
	e.defaultSrc = a.defaultSource(e.OwnerSource, table)
	if sr != nil && sr.rec.Grants != nil {
		e.GrantsSource, e.Grants, e.grantMatchers = SourceStored, sr.rec.Grants, sr.grants
	} else {
		e.GrantsSource = SourceDefault
		e.Grants = DefaultGrants(e.defaultSrc, e.Owner)
	}
	if strings.HasPrefix(k, ReservedPrefix) && a.exists != nil && !a.exists(table) {
		e.ReservedName = true
	}
	return e
}

// matchFunc decides whether a matcher admits the connection's acting identity.
type matchFunc func(*identityMatcher) bool

// privilegesFor returns the privileges the identity holds through e's grants.
func (e *EffectiveACL) privilegesFor(match matchFunc) Privilege {
	if e.GrantsSource == SourceDefault {
		return defaultPrivileges(e.defaultSrc, e.ownerMatcher, match)
	}
	p := storedPrivileges(e.Grants, e.grantMatchers, match)
	if e.OwnerSource == SourceConfig && e.ownerMatcher != nil && match(e.ownerMatcher) {
		p |= PrivAll
	}
	return p
}

// defaultPrivileges is what DefaultGrants gives the identity, without building the grants.
func defaultPrivileges(ownerSource string, owner *identityMatcher, match matchFunc) Privilege {
	switch ownerSource {
	case "":
		return PrivAll
	case SourceDaemon:
		return PrivSelect
	default:
		if owner != nil && match(owner) {
			return PrivAll
		}
		return PrivSelect
	}
}

// storedPrivileges is what stored grants give the identity.
func storedPrivileges(grants map[string]Grant, matchers map[string]*identityMatcher, match matchFunc) Privilege {
	var p Privilege
	for principal, g := range grants {
		if principal == PrincipalPublic {
			p |= g.Privileges
			continue
		}
		if m := matchers[principal]; m != nil && match(m) {
			p |= g.Privileges
		}
	}
	return p
}

// isOwner reports whether the identity matches e's owner (config or stored).
func (e *EffectiveACL) isOwner(match matchFunc) bool {
	return e.ownerMatcher != nil && match(e.ownerMatcher)
}

// aclVersion is a digest of what decides access to a table, so it changes when a decision for
// some connection may.
func aclVersion(ownerSource string, daemonOwners, owner []string, sr *storedRecord, reserved, enforce bool) uint64 {
	h := fnv.New64a()
	w := func(s string) { _, _ = h.Write([]byte(s)); _, _ = h.Write([]byte{0}) }
	w(ownerSource)
	for _, o := range daemonOwners {
		w(o)
	}
	w("|")
	for _, o := range owner {
		w(o)
	}
	if sr != nil {
		w(fmt.Sprint(sr.rec.Revision, sr.rec.Grants != nil, len(sr.rec.Grants)))
	}
	if reserved {
		w("reserved")
	}
	if enforce {
		w("enforce")
	}
	return h.Sum64()
}

// connMatcher returns a matchFunc remembering, per connection, each matcher's answer for peer:
// matching an entry with a host part may resolve the peer's address.
func connMatcher(peer Peer) matchFunc {
	var mu sync.Mutex
	seen := map[*identityMatcher]bool{}
	return func(m *identityMatcher) bool {
		mu.Lock()
		ok, found := seen[m]
		mu.Unlock()
		if found {
			return ok
		}
		ok = m.admits(peer)
		mu.Lock()
		seen[m] = ok
		mu.Unlock()
		return ok
	}
}

// AccessFor is the dbrpc TableAccess hook for one connection from peer at level.
//
//   - Select: DAEMON always; otherwise the SELECT privilege.
//   - Insert/Update/Delete: on a table an in-process writer owns, only a session granted to one
//     of its owners (as before ACLs); otherwise the privilege. The level still bounds them (a
//     READ connection is read-only in dbrpc whatever this says).
//   - Decrypt: the DECRYPT privilege (DAEMON sees private attributes through IncludePrivate).
func (a *TableACLs) AccessFor(level Level, peer Peer) func(table string) dbrpc.TableAccess {
	match := connMatcher(peer)
	return func(table string) dbrpc.TableAccess {
		return a.access(level, peer, table, match)
	}
}

func (a *TableACLs) access(level Level, peer Peer, table string, match matchFunc) dbrpc.TableAccess {
	os := a.owners.snap.Load()
	cfg := a.cfg.Load()
	st := a.stored.Load()
	k := foldTable(table)
	var sr *storedRecord
	if st.applied(cfg.Enforce) {
		sr = st.records[k]
	}
	ownerSource, ownerM, owner := ownerOf(os, sr, k)
	reserved := strings.HasPrefix(k, ReservedPrefix) && a.exists != nil && !a.exists(table)
	if level != LevelDaemon && st.withheld(k, cfg.Enforce) {
		// table_acls names this table and this node cannot establish its rules: nothing below
		// DAEMON until it can.
		return dbrpc.TableAccess{Version: aclVersion(ownerSource, os.inproc[k], owner, nil, reserved, cfg.Enforce) ^ 0x7e1d}
	}

	var privs Privilege
	if sr != nil && sr.rec.Grants != nil {
		privs = storedPrivileges(sr.rec.Grants, sr.grants, match)
		if ownerSource == SourceConfig && match(ownerM) {
			// A config owner's rights come from the config, and are never stored.
			privs |= PrivAll
		}
	} else {
		privs = defaultPrivileges(a.defaultSource(ownerSource, table), ownerM, match)
	}
	out := dbrpc.TableAccess{
		Select:  privs&PrivSelect != 0 || level == LevelDaemon,
		Decrypt: privs&PrivDecrypt != 0,
		Version: aclVersion(ownerSource, os.inproc[k], owner, sr, reserved, cfg.Enforce),
	}
	if level == LevelDaemon && !peer.IsActing() {
		// What DAEMON reads never changes: every row, private attributes included. Its watches --
		// a follower's replication among them -- must not end because a statement changed what
		// other sessions may read.
		out.Version = 0
	}
	if k == TableACLsTable && level != LevelDaemon {
		// Read directly only at DAEMON; every other session reads the catalog tables.
		out.Select, out.Decrypt = false, false
	}
	out.Rows = a.rowsFor(level, peer, sr, ownerM, match)
	switch {
	case reserved:
		// a new table may not take a reserved name
	case ownerSource == SourceDaemon:
		w := os.sessionGranted(k, peer.SessionID)
		out.Insert, out.Update, out.Delete = w, w, w
	default:
		out.Insert = privs&PrivInsert != 0
		out.Update = privs&PrivUpdate != 0
		out.Delete = privs&PrivDelete != 0
	}
	return out
}

// ownerOf is the owner of folded table k: its source, matcher and entries.
func ownerOf(os *ownersSnapshot, sr *storedRecord, k string) (string, *identityMatcher, []string) {
	switch {
	case len(os.inproc[k]) > 0:
		return SourceDaemon, nil, nil
	case os.idents[k] != nil:
		return SourceConfig, os.idents[k], os.idents[k].entries
	case sr != nil && sr.owner != nil:
		return SourceStored, sr.owner, sr.rec.Owner
	}
	return "", nil, nil
}

// DDLGateFor is the dbrpc TableWritable for one connection from peer at level: whether it may
// create, drop, truncate, rotate, change the primary key of, or otherwise reshape table. An
// unowned table: yes, unless privileges are stored for it, which takes ADMINISTRATOR. A table an in-process writer owns: only a session granted to one of its
// owners. An owned table (config or stored owner): only its owner. A reserved name no table has
// yet: no. A table an unverified table_acls names: DAEMON only.
func (a *TableACLs) DDLGateFor(level Level, peer Peer) func(table string) bool {
	match := connMatcher(peer)
	return func(table string) bool {
		os := a.owners.snap.Load()
		cfg := a.cfg.Load()
		st := a.stored.Load()
		k := foldTable(table)
		var sr *storedRecord
		if st.applied(cfg.Enforce) {
			sr = st.records[k]
		}
		ownerSource, ownerM, _ := ownerOf(os, sr, k)
		switch {
		case level != LevelDaemon && st.withheld(k, cfg.Enforce):
			return false
		case strings.HasPrefix(k, ReservedPrefix) && a.exists != nil && !a.exists(table):
			return false
		case ownerSource == SourceDaemon:
			return os.sessionGranted(k, peer.SessionID)
		case ownerSource == "" && sr != nil && sr.rec.Grants != nil:
			// Unowned, but privileges are stored for it: dropping or re-creating the table would
			// defeat them, so it takes an operator.
			return level >= LevelAdministrator
		case ownerSource == "":
			return true
		default:
			return match(ownerM)
		}
	}
}

// Writable reports whether a connection on CEDAR session sessionID with no authenticated identity
// may reshape table (DDLGateFor). Used by the paths that know no identity.
func (a *TableACLs) Writable(table, sessionID string) bool {
	return a.DDLGateFor(LevelWrite, NewPeer(sessionID, "", "", false))(table)
}

// claimAllowed reports whether identity may claim table under HTCONDORDB_ACL_CLAIM and
// HTCONDORDB_ACL_CLAIM_TABLES.
func (c *aclConfig) claimAllowed(id Identity, addr, table string) bool {
	if c.claim == nil || !c.claim.admitsIdentity(id, addr) {
		return false
	}
	t := strings.ToLower(table)
	for _, g := range c.ClaimTables {
		if ok, _ := path.Match(strings.ToLower(g), t); ok {
			return true
		}
	}
	return false
}

// ReadNarrowed reports whether an applied stored record narrows reads below the default: a table
// whose PUBLIC lacks SELECT, or any DECRYPT grant. A replica that does not enforce ACLs would serve
// such a table's rows to every reader.
func (a *TableACLs) ReadNarrowed() bool {
	if !a.Enforced() {
		return false
	}
	s := a.stored.Load()
	if s.mode == StoredUnverified {
		return true // rules may exist that this node cannot read
	}
	if s.mode != StoredFinalized {
		return false
	}
	for _, sr := range s.records {
		if sr.rec.RLSEnabled {
			return true
		}
		if sr.rec.Grants == nil {
			continue
		}
		if sr.rec.Grants[PrincipalPublic].Privileges&PrivSelect == 0 {
			return true
		}
		for _, g := range sr.rec.Grants {
			if g.Privileges&PrivDecrypt != 0 {
				return true
			}
		}
	}
	return false
}

// TableNarrowed reports whether reads of table are narrowed below the default: an applied stored
// record whose PUBLIC lacks SELECT or that grants DECRYPT, or an unverified table_acls that names
// it. A replica that does not enforce table ACLs would serve such a table's rows to every reader.
func (a *TableACLs) TableNarrowed(table string) bool {
	if !a.Enforced() {
		return false
	}
	s := a.stored.Load()
	k := foldTable(table)
	if s.withheld(k, true) {
		return true
	}
	sr := s.records[k]
	if s.mode == StoredFinalized && sr != nil && sr.rec.RLSEnabled {
		return true
	}
	if s.mode != StoredFinalized || sr == nil || sr.rec.Grants == nil {
		return false
	}
	if sr.rec.Grants[PrincipalPublic].Privileges&PrivSelect == 0 {
		return true
	}
	for _, g := range sr.rec.Grants {
		if g.Privileges&PrivDecrypt != 0 {
			return true
		}
	}
	return false
}
