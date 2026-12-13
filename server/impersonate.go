package server

import (
	"errors"
	"math/bits"
	"sync/atomic"

	"github.com/PelicanPlatform/classad/dbrpc"
	cedarserver "github.com/htcondor/cedar/server"
)

// Impersonation (docs/design/table-acl.md §7): a connection authenticated as a service runs a
// request as one of its users -- SET ROLE, or one request acting for a user (dbrpc's opSetRole
// and opAs). Privileges and policies are then checked against the user (current_user()), and the
// request can do no more than the service could and no more than the user could.

// RoleEvent is one acting decision, for the audit journal: an acting identity taken on a
// connection (Event RoleSet) or refused (RoleRefused).
type RoleEvent struct {
	Event       string
	SessionUser string
	ActingUser  string
	Addr        string
	Level       Level
	Reason      string
}

// Role event names, as the audit journal records them.
const (
	RoleSet     = "app.htcondordb.role.set"
	RoleRefused = "app.htcondordb.role.refused"
)

// SetRoleHook sets the function told of every acting decision (RoleEvent). Set before serving.
func (s *Service) SetRoleHook(f func(RoleEvent)) { s.roleHook.Store(&f) }

func (s *Service) roleEvent(ev RoleEvent) {
	if f := s.roleHook.Load(); f != nil && *f != nil {
		(*f)(ev)
	}
}

// roleHookPtr holds the role hook.
type roleHookPtr = atomic.Pointer[func(RoleEvent)]

// actFor is the dbrpc ServeOptions.Act of a connection from peer at level, authenticated by c.
//
// A user is acted for when table ACLs are enforced and finalized and the service holds an
// IMPERSONATE grant naming the user (TableACLs.MayImpersonate). The request is then served at the
// lower of the service's level and the user's -- the ALLOW_* entries evaluated for the user, from
// the service's host, inside the service credential's bounding set -- with each table's access
// the intersection of what each of them holds (actingAccess).
func (s *Service) actFor(c *cedarserver.Conn, level Level, peer Peer) func(user string) (dbrpc.ServeOptions, error) {
	inBound := func(string) bool { return true }
	if c != nil && c.AuthorizationLimits() != nil {
		inBound = c.InAuthorizationBoundingSet
	}
	return func(user string) (dbrpc.ServeOptions, error) {
		opts, ev, err := s.actingOptions(level, peer, user, inBound)
		s.roleEvent(ev)
		return opts, err
	}
}

// actingOptions decides one acting request, returning the options and the audit event.
func (s *Service) actingOptions(level Level, peer Peer, user string, inBound func(string) bool) (dbrpc.ServeOptions, RoleEvent, error) {
	ev := RoleEvent{Event: RoleRefused, SessionUser: peer.Session.User, ActingUser: user, Addr: peer.Addr, Level: level}
	refuse := func(err error) (dbrpc.ServeOptions, RoleEvent, error) {
		ev.Reason = err.Error()
		return dbrpc.ServeOptions{}, ev, err
	}
	if s.acls == nil {
		return refuse(errors.New("this server has no table ACLs, so no connection acts for a user"))
	}
	if err := s.acls.MayImpersonate(peer.Session, user); err != nil {
		return refuse(err)
	}
	if !s.authorize("READ", peer.Addr, user) {
		return refuse(errors.New(user + " is not authorized to READ (ALLOW_READ) from this host"))
	}
	userLevel := s.levelWithin(peer.Addr, user, inBound)
	act := min(level, userLevel)
	acting := peer
	acting.Acting = Identity{User: user, Authenticated: true}

	opts := s.ServeOptionsFor(act, acting)
	svcAccess := s.acls.AccessFor(level, peer)
	svcDDL := s.acls.DDLGateFor(level, peer)
	userAccess, userDDL := opts.TableAccess, opts.TableWritable
	session := peer.Session
	opts.TableAccess = func(table string) dbrpc.TableAccess {
		return actingAccess(s.acls, session, user, level, userAccess(table), svcAccess(table))
	}
	opts.TableWritable = func(table string) bool {
		return s.acls.MayImpersonate(session, user) == nil && userDDL(table) && svcDDL(table)
	}
	opts.QueryLog = s.queryLogHook(peer.Session.User, user, peer.Addr)
	ev.Event, ev.Level = RoleSet, act
	return opts, ev, nil
}

// actingAccess is the access of a request run by a service as user on one table: what both hold.
//
//   - Select, Insert, Update, Delete: each only when both the user and the service hold it.
//   - Decrypt: only when both hold it; a DAEMON service holds it everywhere.
//   - Rows: the user's policies, and the service's own beneath them.
//   - A revoked IMPERSONATE grant takes effect on the next request: every table refuses, and the
//     Version moves, so a watch opened while it held ends.
func actingAccess(acls *TableACLs, session Identity, user string, svcLevel Level, u, svc dbrpc.TableAccess) dbrpc.TableAccess {
	grantVer := acls.impersonationVersion(session)
	if acls.MayImpersonate(session, user) != nil {
		return dbrpc.TableAccess{Version: u.Version ^ bits.RotateLeft64(svc.Version, 17) ^ grantVer ^ 0xa5}
	}
	out := dbrpc.TableAccess{
		Select:  u.Select && svc.Select,
		Insert:  u.Insert && svc.Insert,
		Update:  u.Update && svc.Update,
		Delete:  u.Delete && svc.Delete,
		Decrypt: u.Decrypt && (svc.Decrypt || svcLevel == LevelDaemon),
		Version: u.Version ^ bits.RotateLeft64(svc.Version, 17) ^ grantVer,
	}
	switch {
	case u.Rows == nil:
		out.Rows = svc.Rows
	case svc.Rows == nil:
		out.Rows = u.Rows
	default:
		out.Rows = &dbrpc.RowSecurity{Policies: u.Rows.Policies, Note: u.Rows.Note, And: svc.Rows}
	}
	return out
}
