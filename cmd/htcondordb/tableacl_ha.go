package main

import (
	"context"
	"fmt"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/htcondordb/command"
	"log/slog"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// Mixed-version HA (docs/design/table-acl.md §14).
//
// A replica that does not enforce table ACLs serves every row it holds to everyone. So a member
// states its ACL support, and the leader:
//
//   - refuses a statement that narrows reads (REVOKE SELECT, GRANT DECRYPT) while a connected
//     member has not stated it, naming the member;
//   - once read-narrowing rules exist, refuses replication to a follower that has not stated it.
//
// A leader-follower follower states it explicitly: it announces on DBTableACL before it opens
// each replication session, and the leader keys the announcement by the follower's identity and
// host. A replication session is a DAEMON DBSession that watches or snapshots table_acls -- what
// every follower, of any version, does, and what listing tables does not. A consistent member
// announces over DBControl (OpRegister and OpAnnounce).

// announceTTL is how long a follower's announcement covers sessions it opens.
const announceTTL = 10 * time.Minute

// maxMembers bounds the announcements and the replication sessions the leader tracks. Past it,
// an announcement is not recorded and a replication session counts as one that did not announce.
const maxMembers = 4096

// aclMembers tracks the replication members a leader-follower leader serves.
type aclMembers struct {
	acls *server.TableACLs
	log  *slog.Logger
	now  func() time.Time

	mu        sync.Mutex
	announced map[string]time.Time // memberKey -> when it announced; entries past announceTTL are pruned
	active    map[*replConn]struct{}
	// untracked counts replication sessions open now that active had no room for.
	untracked int
	// limit is maxMembers, smaller in tests.
	limit int
}

// replConn is one DAEMON DBSession connection.
type replConn struct {
	peer server.Peer
	// replicating is set once the connection reads table_acls as a replica does.
	replicating atomic.Bool
	announced   atomic.Bool
	refused     atomic.Bool
	// tracked says the connection is in active, counted that it is counted in untracked, and
	// closed that it has closed. All under aclMembers.mu.
	tracked, counted, closed bool
}

func newACLMembers(acls *server.TableACLs, log *slog.Logger) *aclMembers {
	return &aclMembers{acls: acls, log: log, now: time.Now, limit: maxMembers,
		announced: map[string]time.Time{}, active: map[*replConn]struct{}{}}
}

// memberKey names a member by its authenticated identity and host.
func memberKey(p server.Peer) string {
	host, _, err := net.SplitHostPort(p.Addr)
	if err != nil {
		host = p.Addr
	}
	return p.Session.User + "@" + host
}

func (m *aclMembers) announce(p server.Peer, version int) {
	if version < server.ACLProtocolVersion {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	for k, at := range m.announced {
		if now.Sub(at) >= announceTTL {
			delete(m.announced, k)
		}
	}
	key := memberKey(p)
	if _, ok := m.announced[key]; !ok && len(m.announced) >= m.limit {
		m.log.Error("table ACLs: too many replication members announced; this one is not recorded",
			"member", key, "limit", m.limit)
		return
	}
	m.announced[key] = now
}

func (m *aclMembers) isAnnounced(p server.Peer) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	at, ok := m.announced[memberKey(p)]
	return ok && m.now().Sub(at) < announceTTL
}

// replicationRead reports whether a request reading tables with op is a replica copying
// table_acls: a watch, its head, or a snapshot of it.
func replicationRead(op string, tables []string) bool {
	switch op {
	case "Watch", "WatchWire", "WatchHead", "Snapshot":
	default:
		return false
	}
	return slices.ContainsFunc(tables, func(t string) bool { return strings.EqualFold(t, server.TableACLsTable) })
}

// sessionHook gives each DBSession connection its hooks (server.Service.SetSessionHook): a DAEMON
// connection is watched for replication reads, refused reads once it is a replica that must be,
// and forgotten when it closes.
func (m *aclMembers) sessionHook(peer server.Peer, level server.Level) server.ConnHooks {
	if level != server.LevelDaemon {
		return server.ConnHooks{}
	}
	rc := &replConn{peer: peer}
	return server.ConnHooks{
		Access: func(inner func(string) dbrpc.TableAccess) func(string) dbrpc.TableAccess {
			return func(table string) dbrpc.TableAccess {
				acc := inner(table)
				if rc.refused.Load() {
					acc.Select = false
					acc.Version ^= 0x5eed // ends the session's open watches
				}
				return acc
			}
		},
		OnRead: func(op string, tables []string) string {
			if replicationRead(op, tables) {
				m.register(rc)
			}
			return ""
		},
		Close: func() { m.unregister(rc) },
	}
}

// register records rc as a replication session, the first time it reads as one, refusing it
// when it did not announce and read-narrowing rules exist.
func (m *aclMembers) register(rc *replConn) {
	if rc.replicating.Swap(true) {
		return
	}
	rc.announced.Store(m.isAnnounced(rc.peer))
	if !rc.announced.Load() && m.acls.ReadNarrowed() {
		rc.refused.Store(true)
		m.log.Error("table ACLs: refusing replication to a follower that does not enforce table ACLs, because "+
			"read-narrowing rules exist; upgrade it", "member", memberKey(rc.peer))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case rc.closed:
	case len(m.active) >= m.limit:
		m.untracked++
		rc.counted = true
		m.log.Error("table ACLs: too many replication sessions to track; statements that narrow reads are "+
			"refused until some close", "member", memberKey(rc.peer), "limit", m.limit)
	default:
		rc.tracked = true
		m.active[rc] = struct{}{}
	}
}

// unregister forgets rc once its connection has closed.
func (m *aclMembers) unregister(rc *replConn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rc.closed {
		return
	}
	rc.closed = true
	switch {
	case rc.tracked:
		delete(m.active, rc)
	case rc.counted:
		m.untracked--
	}
}

// narrowGate refuses a read-narrowing statement while a connected replication member has not
// announced ACL support.
func (m *aclMembers) narrowGate() error {
	m.mu.Lock()
	var missing []string
	for rc := range m.active {
		if !rc.announced.Load() {
			missing = append(missing, memberKey(rc.peer))
		}
	}
	untracked := m.untracked
	m.mu.Unlock()
	if untracked > 0 {
		missing = append(missing, fmt.Sprintf("%d replication session(s) past the tracking limit", untracked))
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return &server.ACLError{Code: server.CodeMemberNotReady, Msg: fmt.Sprintf(
		"a replication member does not enforce table ACLs, so a statement that narrows reads is refused: %s; "+
			"upgrade it first", strings.Join(missing, ", "))}
}

// consistentNarrowGate refuses a read-narrowing statement while a raft voter has not announced
// ACL support to this (leader) node.
func consistentNarrowGate(coord *consistent.Coordinator, keyID func() string) func() error {
	return func() error {
		var missing []string
		for _, id := range coord.Voters() {
			if id == coord.NodeID() {
				continue
			}
			// A member must enforce table ACLs and hold this leader's key: without it the rows
			// the statement writes do not apply there. A leader with no key yet makes one when a
			// member first announces, and hands it over in the reply.
			if m, ok := coord.AnnouncedTableACL(id); !ok || m.Version < server.ACLProtocolVersion || m.KeyID == "" || m.KeyID != keyID() {
				missing = append(missing, id)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		sort.Strings(missing)
		return &server.ACLError{Code: server.CodeMemberNotReady, Msg: fmt.Sprintf(
			"a cluster member has not announced table-ACL support with this leader's key, so a statement "+
				"that narrows reads is refused: %s; upgrade it, or wait for its next announcement",
			strings.Join(missing, ", "))}
	}
}

// aclKeyID names the table-ACL key this node holds ("" for none).
func (h *haRuntime) aclKeyID() string {
	if h.aclStore == nil {
		return ""
	}
	return server.ACLKeyID(h.aclStore.key())
}

// announceInterval is how often a consistent member re-announces its table-ACL support.
const announceInterval = 30 * time.Second

// announceLoop announces this node's table-ACL support to the raft leader until ctx ends.
func (h *haRuntime) announceLoop(ctx context.Context, cfg *config.Config, coord *consistent.Coordinator) {
	t := time.NewTicker(announceInterval)
	defer t.Stop()
	for {
		req := consistent.BuildAnnounceRequest(coord.NodeID(), consistent.TableACLVersion, h.aclKeyID())
		if coord.IsLeader() {
			coord.HandleControl(req)
		} else if addr, _ := coord.LeaderAddr(); addr != "" {
			actx, cancel := context.WithTimeout(ctx, 10*time.Second)
			if resp, err := exchangeAd(actx, cfg, addr, command.DBControl, req); err != nil {
				slog.Debug("table ACLs: announcing to the raft leader failed", "leader", addr, "err", err.Error())
			} else {
				h.takeACLKey(resp)
			}
			cancel()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// batchPrivilegeGate decides a DBControl write batch by the table privileges, as dbrpc decides a
// session's row writes: a new key needs INSERT, a changed one UPDATE, a destroyed one DELETE.
//
// Whether a key exists is read from this node's store, which on the leader holds every committed
// entry; a key created by another writer between this check and the batch's apply is written
// without UPDATE having been checked.
func batchPrivilegeGate(svc *server.Service, level server.Level, peer server.Peer) func(*consistent.Batch) error {
	access := svc.ACLs().AccessFor(level, peer)
	return func(b *consistent.Batch) error {
		for _, op := range b.Ops {
			table := op.Table
			if table == "" {
				table = dbrpc.DefaultTable
			}
			acc := access(table)
			exists := false
			if d, ok := svc.Catalog().Table(table); ok {
				_, exists = d.LookupClassAd(op.Key)
			}
			var need, have bool
			var what string
			switch op.Kind {
			case consistent.OpDestroyClassAd:
				need, have, what = true, acc.Delete, "delete"
			default:
				if exists {
					need, have, what = true, acc.Update, "update"
				} else {
					need, have, what = true, acc.Insert, "insert"
				}
			}
			if need && !have {
				return fmt.Errorf("read-only table %q: %s of key %q not permitted", table, what, op.Key)
			}
		}
		return nil
	}
}
