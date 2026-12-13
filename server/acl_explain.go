package server

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// quotePrincipal spells a principal as a statement takes it: PUBLIC bare, an entry quoted.
func quotePrincipal(p string) string {
	if p == PrincipalPublic {
		return p
	}
	return "'" + strings.ReplaceAll(p, "'", "''") + "'"
}

func quotePrincipals(ps []string) string {
	out := make([]string, len(ps))
	for i, p := range ps {
		out[i] = quotePrincipal(p)
	}
	return strings.Join(out, ", ")
}

// quoteTable spells a table name for a statement: bare when it is a plain identifier.
func quoteTable(t string) string {
	plain := t != ""
	for i, r := range t {
		if r != '_' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (i == 0 || r < '0' || r > '9') {
			plain = false
		}
	}
	if plain {
		return t
	}
	return `"` + strings.ReplaceAll(t, `"`, `""`) + `"`
}

// Show renders table's ACL the way `.acl` prints it: the stored part as the statements that
// recreate it, and the config and daemon parts as comments, including the HTCONDORDB_TABLE_<NAME>
// lines that keep a config owner. It is also the export format.
func (a *TableACLs) Show(table string) string {
	editCfg := *a.cfg.Load()
	editCfg.Enforce = true
	e := a.effective(table, a.owners.snap.Load(), &editCfg, a.stored.Load())
	var b strings.Builder
	t := quoteTable(e.Table)
	fmt.Fprintf(&b, "-- table %s\n", e.Table)
	if !a.Enforced() {
		b.WriteString("-- HTCONDORDB_ACL_ENFORCE = false: the stored part below is kept but not applied\n")
	}
	if mode, problem := a.Finalization(); mode != StoredFinalized {
		fmt.Fprintf(&b, "-- table ACLs are %s here (%s): the stored part below is not applied\n", mode, problem)
	}
	if len(e.DaemonOwners) > 0 {
		fmt.Fprintf(&b, "-- owner: maintained by this daemon (%s); no session writes its rows\n", strings.Join(e.DaemonOwners, ", "))
	}
	if len(e.ConfigOwner) > 0 {
		fmt.Fprintf(&b, "-- owner from config:\n--   %s = %s\n", tableKnob(e.Table, "_OWNER"), strings.Join(e.ConfigOwner, ", "))
	}
	if e.Locked {
		fmt.Fprintf(&b, "--   %s = true\n", tableKnob(e.Table, "_ACL_LOCKED"))
	}
	r := e.Record
	if r == nil || r.empty() {
		fmt.Fprintf(&b, "-- privileges: the default\n")
		for _, p := range sortedPrincipals(e.Grants) {
			fmt.Fprintf(&b, "--   %s: %s\n", p, e.Grants[p].Privileges)
		}
		return b.String()
	}
	fmt.Fprintf(&b, "-- stored record: revision %d, changed by %s at %s\n", r.Revision, r.ChangedBy, r.ChangedAt.Format(time.RFC3339))
	if len(r.Owner) > 0 {
		shadow := ""
		if e.OwnerSource != SourceStored {
			shadow = "-- shadowed by the " + e.OwnerSource + " owner above\n"
		}
		fmt.Fprintf(&b, "%sALTER TABLE %s OWNER TO %s;\n", shadow, t, quotePrincipals(r.Owner))
		if len(e.ConfigOwner) == 0 {
			fmt.Fprintf(&b, "-- before rolling back to a release without table ACLs, keep this owner with:\n--   %s = %s\n",
				tableKnob(e.Table, "_OWNER"), strings.Join(r.Owner, ", "))
		}
	}
	if r.Grants != nil {
		// The first GRANT or REVOKE stores the default; clear it, then grant what is stored.
		owner := r.Owner
		src := SourceStored
		switch {
		case len(e.DaemonOwners) > 0:
			src, owner = SourceDaemon, nil
		case len(e.ConfigOwner) > 0:
			src, owner = SourceConfig, e.ConfigOwner
		case len(owner) == 0:
			src = ""
		}
		def := DefaultGrants(a.defaultSource(src, e.Table), owner)
		var clear []string
		var clearPrivs Privilege
		for _, p := range sortedPrincipals(def) {
			clear = append(clear, p)
			clearPrivs |= def[p].Privileges
		}
		fmt.Fprintf(&b, "REVOKE %s ON %s FROM %s;\n", clearPrivs, t, quotePrincipals(clear))
		for _, p := range r.Principals() {
			fmt.Fprintf(&b, "GRANT %s ON %s TO %s;\n", r.Grants[p].Privileges, t, quotePrincipal(p))
		}
	}
	return b.String()
}

// AccessQuestion is what `.access explain` asks.
type AccessQuestion struct {
	// User is the identity asked about; Host the address it connects from ("" for any).
	User string
	Host string
	// Table is the table; Op one of select, insert, update, delete, decrypt, ddl, acl ("" for all).
	Table string
	Op    string
}

// ExplainOps are the operations `.access explain` answers, in order.
var ExplainOps = []string{"select", "decrypt", "insert", "update", "delete", "ddl", "acl"}

// ExplainAccess answers q: one line per operation naming the rule that decides it and its source.
func (s *Service) ExplainAccess(q AccessQuestion) (string, error) {
	if q.User == "" || q.Table == "" {
		return "", fmt.Errorf("explain needs an identity and a table")
	}
	ops := ExplainOps
	if q.Op != "" {
		op := strings.ToLower(q.Op)
		if !slices.Contains(ExplainOps, op) {
			return "", fmt.Errorf("unknown operation %q (want %s)", q.Op, strings.Join(ExplainOps, ", "))
		}
		ops = []string{op}
	}
	addr := ""
	if q.Host != "" {
		addr = q.Host + ":0"
	}
	level := s.levelWithin(addr, q.User, func(string) bool { return true })
	peer := NewPeer("", q.User, addr, true)
	a := s.acls
	e := a.Effective(q.Table)
	match := connMatcher(peer)
	privs := e.privilegesFor(match)
	acc := a.AccessFor(level, peer)(q.Table)
	var b strings.Builder
	fmt.Fprintf(&b, "%-9s %-22s level (ALLOW_*): %s   (a token's scopes can lower this)\n", "identity", q.User, level)
	if q.Host == "" {
		fmt.Fprintf(&b, "%-9s %-22s entries with a host part were evaluated for no host; name one with /host\n", "", "")
	}
	fmt.Fprintf(&b, "%-9s %-22s owner: %s\n", "table", e.Table, ownerLine(e))
	if !a.Enforced() {
		fmt.Fprintf(&b, "%-9s %-22s HTCONDORDB_ACL_ENFORCE = false: stored records are ignored\n", "", "")
	}
	grantSrc := func(p Privilege) string {
		var who []string
		for _, pr := range sortedPrincipals(e.Grants) {
			if e.Grants[pr].Privileges&p == 0 {
				continue
			}
			if pr == PrincipalPublic || (e.grantMatchers[pr] != nil && match(e.grantMatchers[pr])) ||
				(e.GrantsSource == SourceDefault && e.ownerMatcher != nil && match(e.ownerMatcher) && slices.Contains(e.Owner, pr)) {
				who = append(who, pr)
			}
		}
		src := e.GrantsSource
		if e.Record != nil && e.Record.Grants != nil && src == SourceStored {
			src = fmt.Sprintf("stored, rev %d", e.Record.Revision)
		}
		if len(who) == 0 {
			return "no grant to this identity or PUBLIC (" + src + ")"
		}
		return "granted to " + strings.Join(who, ", ") + " (" + src + ")"
	}
	isOwner := e.isOwner(match)
	for _, op := range ops {
		var yes bool
		var why string
		switch op {
		case "select":
			yes = acc.Select
			why = grantSrc(PrivSelect)
			switch {
			case level == LevelDaemon:
				why = "DAEMON reads every table"
			case foldTable(q.Table) == TableACLsTable:
				why = "read directly only at DAEMON; read " + CatalogACL + " instead"
			}
		case "decrypt":
			yes = level == LevelDaemon || acc.Decrypt
			switch {
			case level == LevelDaemon:
				why = "DAEMON sees private attributes"
			case privs&PrivDecrypt == 0:
				why = "no DECRYPT grant"
			default:
				why = grantSrc(PrivDecrypt)
			}
		case "insert", "update", "delete":
			bit := map[string]Privilege{"insert": PrivInsert, "update": PrivUpdate, "delete": PrivDelete}[op]
			have := map[string]bool{"insert": acc.Insert, "update": acc.Update, "delete": acc.Delete}[op]
			yes = have && level >= LevelWrite
			switch {
			case level < LevelWrite:
				why = "level below WRITE"
			case e.OwnerSource == SourceDaemon:
				why = "maintained by this daemon (" + strings.Join(e.DaemonOwners, ", ") + "); no session writes its rows"
			case e.ReservedName:
				why = "reserved name (" + ReservedPrefix + "...); a new table may not take it"
			default:
				why = grantSrc(bit)
			}
		case "ddl":
			gate := a.DDLGateFor(level, peer)(q.Table)
			yes = gate && level >= LevelWrite
			switch {
			case level < LevelWrite:
				why = "level below WRITE"
			case e.ReservedName:
				why = "reserved name"
			case e.OwnerSource == "" && e.Applied && e.Record.Grants != nil:
				why = "unowned, with stored privileges: ADMINISTRATOR or DAEMON"
			case e.OwnerSource == "":
				why = "unowned table"
			case e.OwnerSource == SourceDaemon:
				why = "maintained by this daemon"
			case gate:
				why = "owner (" + e.OwnerSource + ")"
			default:
				why = "not owner"
			}
		case "acl":
			caller := ACLCaller{Level: level, Peer: peer}
			switch {
			case caller.admin():
				yes, why = true, level.String()
			case e.Locked:
				why = "locked (" + tableKnob(e.Table, "_ACL_LOCKED") + "); not ADMINISTRATOR/DAEMON"
			case isOwner && level >= LevelWrite:
				yes, why = true, "owner ("+e.OwnerSource+")"
			default:
				why = "not owner, not ADMINISTRATOR/DAEMON"
			}
		}
		verdict := "NO"
		if yes {
			verdict = "YES"
		}
		fmt.Fprintf(&b, "%-9s %-7s %s\n", op, verdict, why)
	}
	return b.String(), nil
}

func ownerLine(e *EffectiveACL) string {
	switch e.OwnerSource {
	case SourceDaemon:
		return "this daemon (" + strings.Join(e.DaemonOwners, ", ") + ")"
	case SourceConfig:
		return strings.Join(e.ConfigOwner, ", ") + " (config, " + tableKnob(e.Table, "_OWNER") + ")"
	case SourceStored:
		at := ""
		if e.Record != nil && !e.Record.OwnerAt.IsZero() {
			at = ", since " + e.Record.OwnerAt.Format("2006-01-02")
		}
		return strings.Join(e.Owner, ", ") + " (stored" + at + ")"
	}
	return "none"
}

// LintFinding is one row of htcondordb_acl_lint.
type LintFinding struct {
	Table, Check, Message, Fix string
}

// Lint checks the ACLs for likely mistakes.
func (a *TableACLs) Lint() []LintFinding {
	var out []LintFinding
	if !a.Enforced() {
		out = append(out, LintFinding{Check: "enforcement-off",
			Message: "HTCONDORDB_ACL_ENFORCE is false: stored owners and privileges are ignored",
			Fix:     "repair what made it necessary, then set HTCONDORDB_ACL_ENFORCE = true and reconfigure"})
	}
	if mode, problem := a.Finalization(); mode != StoredFinalized {
		out = append(out, LintFinding{Table: TableACLsTable, Check: "not-finalized",
			Message: "table ACLs are " + mode.String() + ": " + problem,
			Fix:     "inspect it, then run `.acl finalize` (keep its rules) or `.acl discard` (drop them) as DAEMON"})
	}
	exists := func(t string) bool { return a.exists != nil && a.exists(t) }
	os := a.owners.snap.Load()
	for k, m := range os.idents {
		if !exists(k) && a.Record(k) == nil {
			out = append(out, LintFinding{Table: k, Check: "config-owner-no-table",
				Message: tableKnob(k, "_OWNER") + " names a table that does not exist and has no stored record",
				Fix:     "check the table name (entries: " + strings.Join(m.entries, ", ") + ")"})
		}
	}
	for _, r := range a.Records() {
		k := foldTable(r.Table)
		if len(r.Owner) == 0 {
			continue
		}
		switch {
		case len(os.inproc[k]) > 0:
			out = append(out, LintFinding{Table: r.Table, Check: "stored-owner-shadowed",
				Message: "the stored owner is shadowed by a writer in this daemon (" + strings.Join(os.inproc[k], ", ") + ")",
				Fix:     "ALTER TABLE " + quoteTable(r.Table) + " OWNER TO NONE"})
		case os.idents[k] != nil:
			if slices.Equal(os.idents[k].entries, r.Owner) {
				out = append(out, LintFinding{Table: r.Table, Check: "config-owner-agrees",
					Message: tableKnob(r.Table, "_OWNER") + " agrees with the stored owner and is redundant",
					Fix:     "remove " + tableKnob(r.Table, "_OWNER") + " once every node accepts claims"})
			} else {
				out = append(out, LintFinding{Table: r.Table, Check: "stored-owner-shadowed",
					Message: "the stored owner is shadowed by " + tableKnob(r.Table, "_OWNER"),
					Fix:     "unset the knob, or release the stored owner"})
			}
		}
	}
	if a.list != nil {
		for _, t := range a.list() {
			if strings.HasPrefix(foldTable(t), ReservedPrefix) {
				out = append(out, LintFinding{Table: t, Check: "reserved-prefix",
					Message: "the name has the reserved prefix " + ReservedPrefix + "; new tables may not take it",
					Fix:     "rename the table"})
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Table != out[j].Table {
			return out[i].Table < out[j].Table
		}
		return out[i].Check < out[j].Check
	})
	return out
}

// aclCatalog serves the catalog tables (CatalogTables) to one connection: dbrpc.VirtualTables.
type aclCatalog struct {
	a     *TableACLs
	level Level
}

// CatalogFor returns the catalog tables for a connection at level. htcondordb_acl_lint is only
// served at ADMINISTRATOR and DAEMON.
func (a *TableACLs) CatalogFor(level Level) *aclCatalog { return &aclCatalog{a: a, level: level} }

func (c *aclCatalog) Names() []string {
	names := []string{CatalogACL, CatalogPolicies, CatalogRLS, CatalogImpersonation}
	if c.level >= LevelAdministrator {
		names = append(names, CatalogACLLint)
	}
	return names
}

func (c *aclCatalog) Rows(name string) (map[string]*classad.ClassAd, bool) {
	switch foldTable(name) {
	case CatalogACL:
		return c.a.aclRows(), true
	case CatalogPolicies, CatalogRLS, CatalogImpersonation:
		// Row-level security and impersonation come later; the tables exist and are empty.
		return map[string]*classad.ClassAd{}, true
	case CatalogACLLint:
		if c.level < LevelAdministrator {
			return nil, false
		}
		rows := map[string]*classad.ClassAd{}
		for i, f := range c.a.Lint() {
			ad := classad.New()
			ad.InsertAttrString("Table", f.Table)
			ad.InsertAttrString("Check", f.Check)
			ad.InsertAttrString("Message", f.Message)
			ad.InsertAttrString("Fix", f.Fix)
			rows[fmt.Sprintf("%04d", i)] = ad
		}
		return rows, true
	}
	return nil, false
}

// ACLTables lists every table with an ACL worth reporting: the catalog's, the stored records',
// and those config or an in-process writer owns.
func (a *TableACLs) ACLTables() []string {
	seen := map[string]string{}
	add := func(t string) {
		if _, ok := seen[foldTable(t)]; !ok {
			seen[foldTable(t)] = t
		}
	}
	if a.list != nil {
		for _, t := range a.list() {
			add(t)
		}
	}
	for _, r := range a.Records() {
		add(r.Table)
	}
	os := a.owners.snap.Load()
	for k := range os.tables {
		add(k)
	}
	out := make([]string, 0, len(seen))
	for _, t := range seen {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// aclRows is htcondordb_acl: one row per (table, principal, privilege), OWNER included.
func (a *TableACLs) aclRows() map[string]*classad.ClassAd {
	rows := map[string]*classad.ClassAd{}
	add := func(table, principal, priv, source, by string, at time.Time) {
		ad := classad.New()
		ad.InsertAttrString("Table", table)
		ad.InsertAttrString("Principal", principal)
		ad.InsertAttrString("Privilege", priv)
		ad.InsertAttrString("Source", source)
		ad.InsertAttrString("GrantedBy", by)
		if !at.IsZero() {
			ad.InsertAttr("GrantedAt", at.Unix())
		}
		rows[table+"\x00"+principal+"\x00"+priv] = ad
	}
	for _, t := range a.ACLTables() {
		e := a.Effective(t)
		switch e.OwnerSource {
		case SourceDaemon:
			for _, o := range e.DaemonOwners {
				add(e.Table, o, "OWNER", SourceDaemon, "", time.Time{})
			}
		case SourceConfig, SourceStored:
			var by string
			var at time.Time
			if e.OwnerSource == SourceStored && e.Record != nil {
				by, at = e.Record.OwnerBy, e.Record.OwnerAt
			}
			for _, o := range e.Owner {
				add(e.Table, o, "OWNER", e.OwnerSource, by, at)
			}
		}
		for _, p := range sortedPrincipals(e.Grants) {
			g := e.Grants[p]
			for _, n := range g.Privileges.Names() {
				add(e.Table, p, n, e.GrantsSource, g.By, g.At)
			}
		}
	}
	return rows
}
