package server

import (
	"fmt"
	"strings"
	"time"

	"github.com/PelicanPlatform/classad/classad"
)

// Row-level security in `.acl`, lint and the catalog tables.

// writeRLS appends r's row-level security to `.acl` output as the statements that recreate it.
// Policies print as their canonical ClassAd text, which re-parses to the same record in the
// classad dialect; the text as written, when it differs, follows as a comment.
func writeRLS(b *strings.Builder, r *ACLRecord) {
	if !r.hasRLS() {
		return
	}
	t := quoteTable(r.Table)
	for i := range r.Policies {
		p := &r.Policies[i]
		fmt.Fprintf(b, "%s;\n", PolicyStatement(r.Table, *p))
		if p.UsingWritten != "" && p.UsingWritten != p.Using {
			fmt.Fprintf(b, "--   USING as written (%s): %s\n", orClassAd(p.Dialect), oneLine(p.UsingWritten))
		}
		if p.CheckWritten != "" && p.CheckWritten != p.WithCheck {
			fmt.Fprintf(b, "--   WITH CHECK as written (%s): %s\n", orClassAd(p.Dialect), oneLine(p.CheckWritten))
		}
	}
	if r.RLSForced {
		fmt.Fprintf(b, "ALTER TABLE %s FORCE ROW LEVEL SECURITY;\n", t)
	}
	if r.RLSEnabled {
		fmt.Fprintf(b, "ALTER TABLE %s ENABLE ROW LEVEL SECURITY;\n", t)
	}
}

func orClassAd(d string) string {
	if d == "" {
		return "classad"
	}
	return d
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// PolicyStatement is the CREATE POLICY statement that recreates p on table.
func PolicyStatement(table string, p Policy) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE POLICY %s ON %s AS %s FOR %s TO %s", p.Name, quoteTable(table),
		strings.ToUpper(p.Kind), p.Command, quotePrincipals(p.Roles))
	if p.Using != "" {
		fmt.Fprintf(&b, " USING (%s)", p.Using)
	}
	if p.WithCheck != "" {
		fmt.Fprintf(&b, " WITH CHECK (%s)", p.WithCheck)
	}
	return b.String()
}

// rlsLint reports row-level security that is likely a mistake: a policy that cannot be applied
// (it admits nothing where it applies), and a command that no permissive policy covers on a table
// with RLS on (that command sees or changes no rows).
func (a *TableACLs) rlsLint() []LintFinding {
	var out []LintFinding
	s := a.stored.Load()
	for _, k := range sortedPrincipals(s.records) {
		sr := s.records[k]
		if sr.rls == nil {
			continue
		}
		table := sr.rec.Table
		for name, why := range sr.rls.invalidPolicies() {
			out = append(out, LintFinding{Table: table, Check: "policy-not-applied",
				Message: fmt.Sprintf("policy %q cannot be applied (%s); the commands it covers admit no row for sessions it applies to", name, why),
				Fix:     "ALTER POLICY " + name + " ON " + quoteTable(table) + " with an expression this build accepts, or DROP POLICY"})
		}
		if !sr.rls.enabled {
			continue
		}
		if m := a.owners.snap.Load().idents[k]; m != nil {
			var patterns []string
			for _, e := range m.entries {
				if !singleIdentity(e) {
					patterns = append(patterns, e)
				}
			}
			if len(patterns) > 0 {
				out = append(out, LintFinding{Table: table, Check: "rls-owner-pattern",
					Message: tableKnob(table, "_OWNER") + " names " + strings.Join(patterns, ", ") +
						", which is not one identity: sessions matching it own the table but are subject to its row-level security",
					Fix: "name each owner as user@domain in " + tableKnob(table, "_OWNER") + ", if they should read every row"})
			}
		}
		for _, cmd := range []string{PolicySelect, PolicyInsert, PolicyUpdate, PolicyDelete} {
			covered := false
			for i := range sr.rls.policies {
				cp := &sr.rls.policies[i]
				if !cp.p.Restrictive() && (cp.p.Command == PolicyAll || cp.p.Command == cmd) {
					covered = true
				}
			}
			if !covered {
				out = append(out, LintFinding{Table: table, Check: "rls-no-permissive-policy",
					Message: "row-level security is on and no permissive policy covers " + cmd + "; sessions subject to it " +
						strings.ToLower(cmd) + " no rows",
					Fix: "CREATE POLICY ... ON " + quoteTable(table) + " FOR " + cmd + " ..., if that is not intended"})
			}
		}
	}
	return out
}

// rlsCatalogRows is htcondordb_policies, htcondordb_rls or htcondordb_impersonation.
func (a *TableACLs) rlsCatalogRows(name string) map[string]*classad.ClassAd {
	rows := map[string]*classad.ClassAd{}
	s := a.stored.Load()
	if !s.applied(a.Enforced()) {
		return rows
	}
	at := func(ad *classad.ClassAd, attr string, t time.Time) {
		if !t.IsZero() {
			ad.InsertAttr(attr, t.Unix())
		}
	}
	if name == CatalogImpersonation {
		for _, k := range sortedPrincipals(s.imps) {
			r := s.imps[k].rec
			if len(r.Users) == 0 {
				continue
			}
			ad := classad.New()
			ad.InsertAttrString("Grantee", r.Grantee)
			if err := ad.Set("Users", append([]string(nil), r.Users...)); err != nil {
				ad.InsertAttrString("Users", strings.Join(r.Users, ", "))
			}
			ad.InsertAttrString("GrantedBy", r.By)
			at(ad, "GrantedAt", r.At)
			rows[k] = ad
		}
		return rows
	}
	for _, k := range sortedPrincipals(s.records) {
		sr := s.records[k]
		r := sr.rec
		if !r.hasRLS() {
			continue
		}
		if name == CatalogRLS {
			ad := classad.New()
			ad.InsertAttrString("Table", r.Table)
			ad.InsertAttrBool("Enabled", r.RLSEnabled)
			ad.InsertAttrBool("Forced", r.RLSForced)
			ad.InsertAttr("Revision", r.Revision)
			ad.InsertAttrString("ChangedBy", r.RLSBy)
			at(ad, "ChangedAt", r.RLSAt)
			rows[k] = ad
			continue
		}
		invalid := sr.rls.invalidPolicies()
		for i := range r.Policies {
			p := &r.Policies[i]
			ad := classad.New()
			ad.InsertAttrString("Table", r.Table)
			ad.InsertAttrString("Name", p.Name)
			ad.InsertAttrString("Kind", p.Kind)
			ad.InsertAttrString("Command", p.Command)
			if err := ad.Set("Roles", append([]string(nil), p.Roles...)); err != nil {
				ad.InsertAttrString("Roles", strings.Join(p.Roles, ", "))
			}
			ad.InsertAttrString("Using", p.Using)
			ad.InsertAttrString("WithCheck", p.WithCheck)
			written := p.UsingWritten
			if p.CheckWritten != "" {
				written = strings.TrimSpace(written + " WITH CHECK " + p.CheckWritten)
			}
			ad.InsertAttrString("Written", written)
			ad.InsertAttrString("Dialect", orClassAd(p.Dialect))
			ad.InsertAttrString("GrantedBy", p.By)
			at(ad, "GrantedAt", p.At)
			ad.InsertAttrBool("Valid", invalid[p.Name] == "")
			rows[k+"\x00"+p.Name] = ad
		}
	}
	return rows
}
