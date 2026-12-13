package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/hashicorp/raft"
	"github.com/htcondor/golang-htcondor/audit"
	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// Row-level security and impersonation over DBTableACL.
//
// Request attributes, beside those of tableacl.go:
//
//	Action = "rls"                       Tables, RLS ("enable" | "disable" | "force" | "noforce")
//	Action = "create_policy"             Tables, PolicyName, PolicyKind, PolicyCommand, Principals (TO),
//	                                     Using, WithCheck, UsingWritten, CheckWritten, Dialect
//	Action = "alter_policy"              as create_policy, and HasRoles, HasUsing, HasCheck say which
//	                                     parts it replaces
//	Action = "drop_policy"               Tables, PolicyName
//	Action = "grant_impersonate" |
//	         "revoke_impersonate"        Users (entries), Principals (the one grantee)
//
// Every one of them is refused with NotFinalized until table ACLs are finalized on the node, as
// every ACL statement is: policies and grants are stored records under the same finalization.

// Audit events of impersonation grants.
const (
	auditImpersonationChanged = "app.htcondordb.acl.impersonation.changed"
)

// rlsFromAd reads the row-level security and impersonation parts of a request into st.
func rlsFromAd(req *classad.ClassAd, st *server.ACLStatement) error {
	st.RLS, _ = req.EvaluateAttrString("RLS")
	st.PolicyName, _ = req.EvaluateAttrString("PolicyName")
	users, err := adStrings(req, "Users")
	if err != nil {
		return err
	}
	st.Users = users
	switch st.Kind {
	case server.ACLCreatePolicy, server.ACLAlterPolicy:
	default:
		return nil
	}
	sp := &server.PolicySpec{}
	sp.Kind, _ = req.EvaluateAttrString("PolicyKind")
	sp.Command, _ = req.EvaluateAttrString("PolicyCommand")
	sp.Using, _ = req.EvaluateAttrString("Using")
	sp.WithCheck, _ = req.EvaluateAttrString("WithCheck")
	sp.UsingWritten, _ = req.EvaluateAttrString("UsingWritten")
	sp.CheckWritten, _ = req.EvaluateAttrString("CheckWritten")
	sp.Dialect, _ = req.EvaluateAttrString("Dialect")
	if st.Kind == server.ACLCreatePolicy {
		sp.HasRoles, sp.HasUsing, sp.HasCheck = true, sp.Using != "", sp.WithCheck != ""
	} else {
		sp.HasRoles, _ = req.EvaluateAttrBool("HasRoles")
		sp.HasUsing, _ = req.EvaluateAttrBool("HasUsing")
		sp.HasCheck, _ = req.EvaluateAttrBool("HasCheck")
	}
	st.Policy = sp
	return nil
}

// handleImpersonation answers GRANT or REVOKE IMPERSONATE.
func (ac *aclController) handleImpersonation(req *classad.ClassAd, peer server.Peer, level server.Level, localRoot bool) *classad.ClassAd {
	resp := classad.New()
	st, err := statementFromAd(req)
	if err != nil {
		return failCode(resp, server.CodeBadRequest, err.Error())
	}
	caller := server.ACLCaller{Level: level, Peer: peer, LocalRoot: localRoot}
	ch, err := ac.executeImpersonation(st, caller)
	if err != nil {
		ae := server.AsACLError(err)
		ac.recordRefused(st, caller, ae)
		return failCode(resp, ae.Code, ae.Error())
	}
	resp.InsertAttrBool("Ok", true)
	if ch.After == nil {
		resp.InsertAttrString("Note", "no change")
		return resp
	}
	e := ac.baseEvent(auditImpersonationChanged, st, caller)
	e.Outcome = audit.OutcomeSuccess
	e.Target = ch.Grantee
	e.Subject = ch.Grantee
	e.Details["Grantee"] = ch.Grantee
	e.Details["Revision"] = ch.After.Revision
	e.Details["After"] = ch.After.Ad().String()
	if ch.Before != nil {
		e.Details["Before"] = ch.Before.Ad().String()
	}
	ac.audit.RecordApp(context.Background(), e)
	ac.log.Info("impersonation grant changed", "grantee", ch.Grantee, "statement", st.Text,
		"session_user", caller.Peer.Session.User, "revision", ch.After.Revision)
	resp.InsertAttrString("Note", fmt.Sprintf("IMPERSONATE changed for %s", ch.Grantee))
	return resp
}

// executeImpersonation decides and writes one impersonation statement, serialized against every
// other ACL statement, as execute does a table's.
func (ac *aclController) executeImpersonation(st server.ACLStatement, caller server.ACLCaller) (*server.ImpersonationChange, error) {
	if ok, leader := ac.store.writes(); !ok {
		msg := "this node does not take ACL statements"
		if leader != "" {
			msg += "; send them to the leader at " + leader
		}
		return nil, &server.ACLError{Code: server.CodeNotLeader, Msg: msg}
	}
	acls := ac.svc.ACLs()
	acls.Lock()
	defer acls.Unlock()
	if coord := ac.store.coord(); coord != nil {
		if err := coord.Barrier(); err != nil {
			addr, _ := coord.LeaderAddr()
			return nil, &server.ACLError{Code: server.CodeNotLeader, Msg: "not the raft leader (" + err.Error() + "); leader: " + addr}
		}
		ac.store.reload()
	}
	ch, err := acls.DecideImpersonation(st, caller, ac.now())
	if err != nil {
		return nil, err
	}
	if ch.After == nil {
		return ch, nil
	}
	if err := ac.store.writeRows(map[string]*classad.ClassAd{server.ImpersonationKey(ch.Grantee): ch.After.Ad()}); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return nil, &server.ACLError{Code: server.CodeNotLeader, Msg: "leadership changed while storing the grant (" +
				err.Error() + "); send the statement to the new leader"}
		}
		return nil, fmt.Errorf("storing the grant: %w", err)
	}
	return ch, nil
}

// writeRows stores rows of table_acls by key in one step, as write does records, and waits for the
// registry to show them.
func (s *aclStore) writeRows(rows map[string]*classad.ClassAd) error {
	if len(rows) == 0 {
		return nil
	}
	d, have := s.cat.Table(server.TableACLsTable)
	if !have {
		return errors.New(server.TableACLsTable + " does not exist; table ACLs are not finalized")
	}
	if coord := s.coord(); coord != nil {
		b := &consistent.Batch{}
		for k, ad := range rows {
			b.Ops = append(b.Ops, consistent.Op{Kind: consistent.OpNewClassAd, Table: server.TableACLsTable,
				Key: k, Value: ad.MarshalOld()})
		}
		if err := coord.Apply(b); err != nil {
			return err
		}
	} else {
		tx := d.Begin()
		for k, ad := range rows {
			tx.NewClassAd(k, ad)
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	s.reload()
	return nil
}

// roleAuditor records acting decisions (server.RoleEvent) in the audit journal and the log.
func roleAuditor(rec audit.AppRecorder, logf func(msg string, args ...any)) func(server.RoleEvent) {
	return func(ev server.RoleEvent) {
		e := audit.NewAppEvent(ev.Event, ev.SessionUser)
		e.Peer = ev.Addr
		e.OnBehalfOf = ev.ActingUser
		e.Target = ev.ActingUser
		e.Details = map[string]any{"SessionUser": ev.SessionUser, "ActingUser": ev.ActingUser, "Level": ev.Level.String()}
		if ev.Event == server.RoleRefused {
			e.Outcome = audit.OutcomeDenied
			e.Reason = ev.Reason
			e.Error = ev.Reason
		} else {
			e.Outcome = audit.OutcomeSuccess
		}
		if rec != nil {
			rec.RecordApp(context.Background(), e)
		}
		if logf != nil {
			logf("htcondordb acting user", "event", ev.Event, "session_user", ev.SessionUser, "acting_user", ev.ActingUser,
				"level", ev.Level.String(), "reason", strings.TrimSpace(ev.Reason))
		}
	}
}
