package server

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// Row-level security, after PostgreSQL's (docs/design/table-acl.md §5): a table's RLS flags and
// its policies, stored in the table's ACLRecord, and impersonation grants (§7), stored as rows of
// their own in TableACLsTable. Both are stored records: they apply only once table ACLs are
// finalized, as every stored record does.

// Policy kinds.
const (
	PolicyPermissive  = "permissive"
	PolicyRestrictive = "restrictive"
	// policyUnreadable marks a stored policy whose row could not be read (parseRLS).
	policyUnreadable = "unreadable"
)

// Policy commands.
const (
	PolicyAll    = "ALL"
	PolicySelect = "SELECT"
	PolicyInsert = "INSERT"
	PolicyUpdate = "UPDATE"
	PolicyDelete = "DELETE"
)

// Policy is one row-level security policy on a table.
type Policy struct {
	Name string
	// Kind is PolicyPermissive or PolicyRestrictive.
	Kind string
	// Command is PolicyAll, PolicySelect, PolicyInsert, PolicyUpdate or PolicyDelete.
	Command string
	// Roles are the principals the policy applies to: PUBLIC or user@domain identities.
	Roles []string
	// Using and WithCheck are canonical ClassAd expressions ("" when the policy has none).
	Using     string
	WithCheck string
	// UsingWritten and CheckWritten are the expressions as written, in Dialect.
	UsingWritten string
	CheckWritten string
	Dialect      string
	By           string
	At           time.Time
}

// Clone returns a deep copy.
func (p Policy) Clone() Policy {
	p.Roles = slices.Clone(p.Roles)
	return p
}

// Restrictive reports whether the policy is AND'd rather than OR'd.
func (p *Policy) Restrictive() bool { return p.Kind == PolicyRestrictive }

// ImpersonationRecord is the stored IMPERSONATE grant to one service identity: the users it may
// act as, as identity entries (`alice@example.org`, `*@example.org`). A row of TableACLsTable.
type ImpersonationRecord struct {
	Grantee         string
	Users           []string
	By              string
	At              time.Time
	Revision        int64
	ChangedBy       string
	ChangedByActing string
	ChangedAt       time.Time
}

// Clone returns a deep copy.
func (r *ImpersonationRecord) Clone() *ImpersonationRecord {
	if r == nil {
		return nil
	}
	c := *r
	c.Users = slices.Clone(r.Users)
	return &c
}

// impKeyPrefix opens the key of an impersonation grant: "i:" + the folded grantee.
const impKeyPrefix = "i:"

// ImpersonationKey is the TableACLsTable row key of grantee's impersonation grant.
// The user part keeps its case and the domain folds, as HTCondor compares identities
// (authz.SameUser): alice@x and Alice@x are two users with two grants.
func ImpersonationKey(grantee string) string { return impKeyPrefix + identityKey(grantee) }

// identityKey is user@domain with the domain folded: one spelling per identity as authz.SameUser
// tells them apart.
func identityKey(id string) string {
	user, domain, ok := strings.Cut(id, "@")
	if !ok {
		return id
	}
	return user + "@" + strings.ToLower(domain)
}

// IsImpersonationKey reports whether a TableACLsTable row key is an impersonation grant's.
func IsImpersonationKey(k string) bool { return strings.HasPrefix(k, impKeyPrefix) }

// Attributes of the RLS part of a record row, and of an impersonation row.
const (
	attrRLSEnabled   = "RLSEnabled"
	attrRLSForced    = "RLSForced"
	attrRLSBy        = "RLSBy"
	attrRLSAt        = "RLSAt"
	attrPolicies     = "Policies"
	attrPolicyName   = "Name"
	attrPolicyKind   = "PolicyKind"
	attrCommand      = "Command"
	attrRoles        = "Roles"
	attrUsing        = "Using"
	attrWithCheck    = "WithCheck"
	attrUsingWritten = "UsingWritten"
	attrCheckWritten = "CheckWritten"
	attrDialect      = "Dialect"
	attrGrantee      = "Grantee"
	attrUsers        = "Users"
	kindImpersonate  = "impersonate"
)

// hasRLS reports whether the record stores any row-level security state.
func (r *ACLRecord) hasRLS() bool {
	return r != nil && (r.RLSEnabled || r.RLSForced || len(r.Policies) > 0)
}

// rlsAd writes the record's row-level security state into its row.
func (r *ACLRecord) rlsAd(ad *classad.ClassAd) {
	if !r.hasRLS() {
		return
	}
	ad.InsertAttrBool(attrRLSEnabled, r.RLSEnabled)
	ad.InsertAttrBool(attrRLSForced, r.RLSForced)
	ad.InsertAttrString(attrRLSBy, r.RLSBy)
	ad.InsertAttr(attrRLSAt, r.RLSAt.Unix())
	if len(r.Policies) == 0 {
		return
	}
	pols := make([]*classad.ClassAd, 0, len(r.Policies))
	for i := range r.Policies {
		p := &r.Policies[i]
		pa := classad.New()
		pa.InsertAttrString(attrPolicyName, p.Name)
		pa.InsertAttrString(attrPolicyKind, p.Kind)
		pa.InsertAttrString(attrCommand, p.Command)
		if err := pa.Set(attrRoles, slices.Clone(p.Roles)); err != nil {
			// Not a list: the policy reads back as unreadable, which admits nothing (parseRLS).
			pa.InsertAttrString(attrRoles, "")
		}
		pa.InsertAttrString(attrUsing, p.Using)
		pa.InsertAttrString(attrWithCheck, p.WithCheck)
		pa.InsertAttrString(attrUsingWritten, p.UsingWritten)
		pa.InsertAttrString(attrCheckWritten, p.CheckWritten)
		pa.InsertAttrString(attrDialect, p.Dialect)
		pa.InsertAttrString(attrGrantedBy, p.By)
		pa.InsertAttr(attrGrantedAt, p.At.Unix())
		pols = append(pols, pa)
	}
	if err := ad.Set(attrPolicies, pols); err != nil {
		ad.InsertAttrString(attrPolicies, "") // reads back as one unreadable policy (parseRLS)
	}
}

// parseRLS reads the record's row-level security state from its row. A policy that cannot be
// read is kept as an unreadable policy -- one that compileRLS marks invalid and that applies to
// everyone -- so every command on the table admits nothing for sessions subject to it, rather
// than the table losing its policies with the record.
func (r *ACLRecord) parseRLS(ad *classad.ClassAd) {
	r.RLSEnabled, _ = ad.EvaluateAttrBool(attrRLSEnabled)
	r.RLSForced, _ = ad.EvaluateAttrBool(attrRLSForced)
	r.RLSBy, _ = ad.EvaluateAttrString(attrRLSBy)
	r.RLSAt = unixAttr(ad, attrRLSAt)
	if _, ok := ad.Lookup(attrPolicies); !ok {
		return
	}
	unreadable := func(name string) {
		if name == "" {
			name = fmt.Sprintf("unreadable_%d", len(r.Policies))
		}
		r.Policies = append(r.Policies, Policy{Name: name, Kind: policyUnreadable, Command: PolicyAll})
	}
	v := ad.EvaluateAttr(attrPolicies)
	items, err := v.ListValue()
	if !v.IsList() || err != nil {
		unreadable("")
		return
	}
	for _, it := range items {
		pa, perr := it.ClassAdValue()
		if perr != nil || pa == nil {
			unreadable("")
			continue
		}
		var p Policy
		p.Name, _ = pa.EvaluateAttrString(attrPolicyName)
		p.Kind, _ = pa.EvaluateAttrString(attrPolicyKind)
		p.Command, _ = pa.EvaluateAttrString(attrCommand)
		roles, rerr := stringList(pa, attrRoles)
		if rerr != nil || len(roles) == 0 || p.Name == "" {
			unreadable(p.Name)
			continue
		}
		p.Roles = roles
		p.Using, _ = pa.EvaluateAttrString(attrUsing)
		p.WithCheck, _ = pa.EvaluateAttrString(attrWithCheck)
		p.UsingWritten, _ = pa.EvaluateAttrString(attrUsingWritten)
		p.CheckWritten, _ = pa.EvaluateAttrString(attrCheckWritten)
		p.Dialect, _ = pa.EvaluateAttrString(attrDialect)
		p.By, _ = pa.EvaluateAttrString(attrGrantedBy)
		p.At = unixAttr(pa, attrGrantedAt)
		r.Policies = append(r.Policies, p)
	}
}

// Ad encodes the grant as its TableACLsTable row.
func (r *ImpersonationRecord) Ad() *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(attrKind, kindImpersonate)
	ad.InsertAttrString(attrGrantee, r.Grantee)
	if err := ad.Set(attrUsers, slices.Clone(r.Users)); err != nil {
		ad.InsertAttrString(attrUsers, "") // not a list: the grant reads back unreadable and grants nothing
	}
	ad.InsertAttrString(attrGrantedBy, r.By)
	ad.InsertAttr(attrGrantedAt, r.At.Unix())
	ad.InsertAttr(attrRevision, r.Revision)
	ad.InsertAttrString(attrChangedBy, r.ChangedBy)
	ad.InsertAttrString(attrChangedByActing, r.ChangedByActing)
	ad.InsertAttr(attrChangedAt, r.ChangedAt.Unix())
	return ad
}

// ParseImpersonationRecord decodes an impersonation row of TableACLsTable.
func ParseImpersonationRecord(ad *classad.ClassAd) (*ImpersonationRecord, error) {
	if ad == nil {
		return nil, fmt.Errorf("no record")
	}
	if k, _ := ad.EvaluateAttrString(attrKind); k != kindImpersonate {
		return nil, fmt.Errorf("not an impersonation grant (Kind %q)", k)
	}
	r := &ImpersonationRecord{}
	if r.Grantee, _ = ad.EvaluateAttrString(attrGrantee); r.Grantee == "" {
		return nil, fmt.Errorf("an impersonation grant names no grantee")
	}
	users, err := stringList(ad, attrUsers)
	if err != nil {
		return nil, fmt.Errorf("impersonation grant to %q: %w", r.Grantee, err)
	}
	r.Users = users
	r.By, _ = ad.EvaluateAttrString(attrGrantedBy)
	r.At = unixAttr(ad, attrGrantedAt)
	r.Revision, _ = ad.EvaluateAttrInt(attrRevision)
	r.ChangedBy, _ = ad.EvaluateAttrString(attrChangedBy)
	r.ChangedByActing, _ = ad.EvaluateAttrString(attrChangedByActing)
	r.ChangedAt = unixAttr(ad, attrChangedAt)
	return r, nil
}
