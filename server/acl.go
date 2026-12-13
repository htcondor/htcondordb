package server

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// Table privileges, after PostgreSQL's (see docs/design/table-acl.md).
//
// A table's ACL is its owner and the privileges granted on it. A table with no stored ACL has a
// default one that is today's behaviour expressed as grants (DefaultGrants), so nothing changes
// until someone acts. The ACL only narrows the level ALLOW_* gives a session: a privilege never
// raises it. DECRYPT is the exception, and only DAEMON grants it.

// Privilege is a set of table privileges.
type Privilege uint8

// The privileges. PrivAll is what ALL [PRIVILEGES] names; DECRYPT is never part of it.
const (
	PrivSelect Privilege = 1 << iota
	PrivInsert
	PrivUpdate
	PrivDelete
	PrivDecrypt

	PrivAll = PrivSelect | PrivInsert | PrivUpdate | PrivDelete
)

// privNames are the privileges in the order they are printed.
var privNames = []struct {
	p    Privilege
	name string
}{
	{PrivSelect, "SELECT"},
	{PrivInsert, "INSERT"},
	{PrivUpdate, "UPDATE"},
	{PrivDelete, "DELETE"},
	{PrivDecrypt, "DECRYPT"},
}

// Names returns the privileges in p, upper case, in a fixed order.
func (p Privilege) Names() []string {
	var out []string
	for _, n := range privNames {
		if p&n.p != 0 {
			out = append(out, n.name)
		}
	}
	return out
}

// String is the privileges as SQL lists them; "ALL" stands for SELECT, INSERT, UPDATE, DELETE.
func (p Privilege) String() string {
	if p == 0 {
		return "NONE"
	}
	var parts []string
	rest := p
	if p&PrivAll == PrivAll {
		parts = append(parts, "ALL")
		rest &^= PrivAll
	}
	parts = append(parts, rest.Names()...)
	return strings.Join(parts, ", ")
}

// ParsePrivilege parses one privilege name (case-insensitive); "ALL" and "ALL PRIVILEGES" give
// PrivAll.
func ParsePrivilege(name string) (Privilege, error) {
	n := strings.ToUpper(strings.Join(strings.Fields(name), " "))
	if n == "ALL" || n == "ALL PRIVILEGES" {
		return PrivAll, nil
	}
	for _, pn := range privNames {
		if pn.name == n {
			return pn.p, nil
		}
	}
	return 0, fmt.Errorf("unknown privilege %q (want SELECT, INSERT, UPDATE, DELETE, DECRYPT or ALL)", name)
}

// PrincipalPublic is the principal every session ALLOW_* admits.
const PrincipalPublic = "PUBLIC"

// CanonicalPrincipal returns the stored spelling of a principal: PUBLIC for any case of the word,
// otherwise the identity entry with surrounding space removed.
func CanonicalPrincipal(p string) string {
	p = strings.TrimSpace(p)
	if strings.EqualFold(p, PrincipalPublic) {
		return PrincipalPublic
	}
	return p
}

// Grant is the privileges one principal holds on a table, and who last changed them.
type Grant struct {
	Privileges Privilege
	By         string
	At         time.Time
}

// ACLRecord is one table's stored ACL: a row of TableACLsTable.
type ACLRecord struct {
	// Table is the table's name as first written.
	Table string
	// Owner is the stored owner's identity entries; empty when the record sets none.
	Owner   []string
	OwnerBy string
	OwnerAt time.Time
	// Grants holds the stored privileges by canonical principal. Nil means the record stores no
	// privileges, so the table's default applies; non-nil (even empty) replaces the default.
	Grants map[string]Grant
	// Revision counts the changes made to the record.
	Revision int64
	// ChangedBy and ChangedByActing are the session and acting identities of the last change.
	ChangedBy       string
	ChangedByActing string
	ChangedAt       time.Time

	// Row-level security (rls.go): whether it is enabled and forced on the table's owner, who
	// last changed either, and the table's policies.
	RLSEnabled bool
	RLSForced  bool
	RLSBy      string
	RLSAt      time.Time
	Policies   []Policy
}

// Clone returns a deep copy.
func (r *ACLRecord) Clone() *ACLRecord {
	if r == nil {
		return nil
	}
	c := *r
	c.Owner = slices.Clone(r.Owner)
	c.Policies = nil
	for _, p := range r.Policies {
		c.Policies = append(c.Policies, p.Clone())
	}
	if r.Grants != nil {
		c.Grants = make(map[string]Grant, len(r.Grants))
		for k, v := range r.Grants {
			c.Grants[k] = v
		}
	}
	return &c
}

// empty reports whether the record says nothing: no owner and no stored privileges.
func (r *ACLRecord) empty() bool {
	return r == nil || (len(r.Owner) == 0 && r.Grants == nil && !r.hasRLS())
}

// Principals returns the record's principals, PUBLIC first, then sorted.
func (r *ACLRecord) Principals() []string {
	return sortedPrincipals(r.Grants)
}

func sortedPrincipals[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if (out[i] == PrincipalPublic) != (out[j] == PrincipalPublic) {
			return out[i] == PrincipalPublic
		}
		return out[i] < out[j]
	})
	return out
}

// Storage of ACL records.
const (
	// TableACLsTable holds the stored ACL records, one row per table. The daemon owns it (in-process
	// owner OwnerACL), so no session writes its rows; they change only through DBTableACL.
	TableACLsTable = "table_acls"
	// OwnerACL is the in-process owner name of TableACLsTable.
	OwnerACL = "acl"
	// ACLMetaKey is the row of TableACLsTable holding its adoption token.
	ACLMetaKey = "meta"
	// aclKeyPrefix opens the key of a table's record: "t:" + the folded table name.
	aclKeyPrefix = "t:"
)

// ACLKey is the TableACLsTable row key of table's record.
func ACLKey(table string) string { return aclKeyPrefix + foldTable(table) }

// Attributes of a record row.
const (
	attrKind            = "Kind"
	attrTable           = "Table"
	attrOwner           = "Owner"
	attrOwnerBy         = "OwnerBy"
	attrOwnerAt         = "OwnerAt"
	attrHasGrants       = "HasGrants"
	attrGrants          = "Grants"
	attrPrincipal       = "Principal"
	attrPrivileges      = "Privileges"
	attrGrantedBy       = "GrantedBy"
	attrGrantedAt       = "GrantedAt"
	attrRevision        = "Revision"
	attrChangedBy       = "ChangedBy"
	attrChangedByActing = "ChangedByActing"
	attrChangedAt       = "ChangedAt"
	kindTable           = "table"
)

// Ad encodes the record as its TableACLsTable row.
func (r *ACLRecord) Ad() *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(attrKind, kindTable)
	ad.InsertAttrString(attrTable, r.Table)
	if len(r.Owner) > 0 {
		_ = ad.Set(attrOwner, slices.Clone(r.Owner))
		ad.InsertAttrString(attrOwnerBy, r.OwnerBy)
		ad.InsertAttr(attrOwnerAt, r.OwnerAt.Unix())
	}
	ad.InsertAttrBool(attrHasGrants, r.Grants != nil)
	if r.Grants != nil {
		grants := make([]*classad.ClassAd, 0, len(r.Grants))
		for _, p := range r.Principals() {
			g := r.Grants[p]
			ga := classad.New()
			ga.InsertAttrString(attrPrincipal, p)
			_ = ga.Set(attrPrivileges, g.Privileges.Names())
			ga.InsertAttrString(attrGrantedBy, g.By)
			ga.InsertAttr(attrGrantedAt, g.At.Unix())
			grants = append(grants, ga)
		}
		_ = ad.Set(attrGrants, grants)
	}
	ad.InsertAttr(attrRevision, r.Revision)
	ad.InsertAttrString(attrChangedBy, r.ChangedBy)
	ad.InsertAttrString(attrChangedByActing, r.ChangedByActing)
	ad.InsertAttr(attrChangedAt, r.ChangedAt.Unix())
	r.rlsAd(ad)
	return ad
}

// ParseACLRecord decodes a TableACLsTable row. A row that is not a table record (the meta row) is
// an error.
func ParseACLRecord(ad *classad.ClassAd) (*ACLRecord, error) {
	if ad == nil {
		return nil, fmt.Errorf("no record")
	}
	if k, _ := ad.EvaluateAttrString(attrKind); k != kindTable {
		return nil, fmt.Errorf("not a table ACL record (Kind %q)", k)
	}
	r := &ACLRecord{}
	var ok bool
	if r.Table, ok = ad.EvaluateAttrString(attrTable); !ok || r.Table == "" {
		return nil, fmt.Errorf("record names no table")
	}
	owner, err := stringList(ad, attrOwner)
	if err != nil {
		return nil, fmt.Errorf("table %q: %w", r.Table, err)
	}
	r.Owner = owner
	r.OwnerBy, _ = ad.EvaluateAttrString(attrOwnerBy)
	r.OwnerAt = unixAttr(ad, attrOwnerAt)
	if has, _ := ad.EvaluateAttrBool(attrHasGrants); has {
		r.Grants = map[string]Grant{}
		v := ad.EvaluateAttr(attrGrants)
		if v.IsList() {
			items, _ := v.ListValue()
			for _, it := range items {
				ga, err := it.ClassAdValue()
				if err != nil || ga == nil {
					return nil, fmt.Errorf("table %q: a grant is not a record", r.Table)
				}
				p, _ := ga.EvaluateAttrString(attrPrincipal)
				if p == "" {
					return nil, fmt.Errorf("table %q: a grant names no principal", r.Table)
				}
				names, err := stringList(ga, attrPrivileges)
				if err != nil {
					return nil, fmt.Errorf("table %q: %w", r.Table, err)
				}
				var privs Privilege
				for _, n := range names {
					pv, err := ParsePrivilege(n)
					if err != nil {
						return nil, fmt.Errorf("table %q: %w", r.Table, err)
					}
					privs |= pv
				}
				by, _ := ga.EvaluateAttrString(attrGrantedBy)
				r.Grants[CanonicalPrincipal(p)] = Grant{Privileges: privs, By: by, At: unixAttr(ga, attrGrantedAt)}
			}
		}
	}
	r.Revision, _ = ad.EvaluateAttrInt(attrRevision)
	r.ChangedBy, _ = ad.EvaluateAttrString(attrChangedBy)
	r.ChangedByActing, _ = ad.EvaluateAttrString(attrChangedByActing)
	r.ChangedAt = unixAttr(ad, attrChangedAt)
	if err := r.parseRLS(ad); err != nil {
		return nil, fmt.Errorf("table %q: %w", r.Table, err)
	}
	return r, nil
}

// stringList reads a list-of-strings attribute; absent is nil.
func stringList(ad *classad.ClassAd, name string) ([]string, error) {
	if _, ok := ad.Lookup(name); !ok {
		return nil, nil
	}
	v := ad.EvaluateAttr(name)
	if !v.IsList() {
		return nil, fmt.Errorf("%s is not a list", name)
	}
	items, _ := v.ListValue()
	out := make([]string, 0, len(items))
	for _, it := range items {
		s, err := it.StringValue()
		if err != nil {
			return nil, fmt.Errorf("%s holds a non-string", name)
		}
		out = append(out, s)
	}
	return out, nil
}

func unixAttr(ad *classad.ClassAd, name string) time.Time {
	n, ok := ad.EvaluateAttrInt(name)
	if !ok || n == 0 {
		return time.Time{}
	}
	return time.Unix(n, 0).UTC()
}

// ReservedPrefix opens the names reserved for the daemon's catalog tables. A new table may not
// take one; a table that already has one keeps working (lint lists it).
const ReservedPrefix = "htcondordb_"

// The catalog tables: virtual, read-only, built from the registry on each read.
const (
	CatalogACL           = "htcondordb_acl"
	CatalogPolicies      = "htcondordb_policies"
	CatalogRLS           = "htcondordb_rls"
	CatalogImpersonation = "htcondordb_impersonation"
	CatalogACLLint       = "htcondordb_acl_lint"
)

// CatalogTables lists the catalog tables.
func CatalogTables() []string {
	return []string{CatalogACL, CatalogPolicies, CatalogRLS, CatalogImpersonation, CatalogACLLint}
}

// IsCatalogTable reports whether name is one of the virtual catalog tables (CatalogTables).
func IsCatalogTable(name string) bool { return slices.Contains(CatalogTables(), foldTable(name)) }

// Reserved reports whether name is TableACLsTable, a catalog table, or carries ReservedPrefix.
func Reserved(name string) bool {
	f := foldTable(name)
	return f == TableACLsTable || strings.HasPrefix(f, ReservedPrefix)
}

// ACLProtocolVersion is what the daemon advertises as HTCondorDBTableACL: the version of the
// DBTableACL request/response protocol it serves.
//
// 1 is owners, privileges and finalization; 2 adds row-level security and impersonation. A member
// or follower that states 1 enforces table privileges but not policies.
const ACLProtocolVersion = 2

// RLSProtocolVersion is the first ACLProtocolVersion that enforces row-level security.
const RLSProtocolVersion = 2
