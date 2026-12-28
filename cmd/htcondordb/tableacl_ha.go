package main

import (
	"context"
	"fmt"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/htcondordb/command"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// Mixed-version HA (docs/design/table-acl.md §14).
//
// A replica that does not enforce table ACLs serves every row it holds to everyone. So:
//
//   - A leader-follower follower identifies itself: it opens its replication session on
//     DBReplicate with a hello stating the table-ACL version it enforces, and the leader answers
//     with its own finalization, which the follower then follows. The leader knows each such
//     session as an identified replica.
//   - Any other DAEMON session that copies tables (watch, watch head, snapshot) -- an older
//     follower on DBSession -- is unidentified: it is refused every table whose reads are narrowed,
//     and while one is connected the leader refuses the statements that narrow reads.
//   - A consistent cluster finalizes only when every voter supports table ACLs (raftACLRound), and
//     refuses to register one that does not after that.

// maxMembers bounds the copying sessions the leader tracks. Past it a session is counted, not
// tracked, and still blocks read-narrowing statements.
const maxMembers = 4096

// aclMembers tracks a leader-follower leader's copying DAEMON sessions.
type aclMembers struct {
	acls *server.TableACLs
	log  *slog.Logger

	mu sync.Mutex
	// copiers are the unidentified DAEMON sessions that have copied a table.
	copiers map[*replConn]struct{}
	// untracked counts copiers open now that copiers had no room for.
	untracked int
	// limit is maxMembers, smaller in tests.
	limit int
	// helloGen counts the times the leader's finalization changed under its identified replicas
	// (dropReplicas); a replica session opened under an earlier one is ended so it re-hellos.
	helloGen atomic.Uint64
	// oldReplicas are the identified replicas whose hello stated a table-ACL version below
	// server.RLSProtocolVersion (under mu): row-level security statements are refused while one
	// is connected (rlsGate).
	oldReplicas map[*replConn]struct{}
}

// replConn is one DAEMON connection.
type replConn struct {
	peer server.Peer
	// tracked says the connection is in copiers, counted that it is counted in untracked, and
	// closed that it has closed. All under aclMembers.mu.
	tracked, counted, closed bool
}

func newACLMembers(acls *server.TableACLs, log *slog.Logger) *aclMembers {
	return &aclMembers{acls: acls, log: log, limit: maxMembers, copiers: map[*replConn]struct{}{}}
}

// memberName names a session in a refusal.
func memberName(p server.Peer) string { return p.Session.User + " from " + p.Addr }

// copyOp reports whether op copies a table, as a replica does.
func copyOp(op string) bool {
	switch op {
	case "Watch", "WatchWire", "WatchHead", "Snapshot":
		return true
	}
	return false
}

// sessionHook gives each DAEMON DBSession or DBReplicate connection its hooks
// (server.Service.SetSessionHook). An identified replica needs none: it enforces table ACLs. An
// unidentified one that copies a table is tracked, is refused the copy of a table whose reads are
// narrowed, and has its watches end when a table it watches becomes narrowed.
func (m *aclMembers) sessionHook(info server.SessionInfo) server.ConnHooks {
	if info.Replica {
		return m.replicaHooks(info)
	}
	if info.Level != server.LevelDaemon || inProcessChild(info.Peer) {
		return server.ConnHooks{}
	}
	rc := &replConn{peer: info.Peer}
	return server.ConnHooks{
		Access: func(inner func(string) dbrpc.TableAccess) func(string) dbrpc.TableAccess {
			return func(table string) dbrpc.TableAccess {
				acc := inner(table)
				if m.acls.TableNarrowed(table) {
					acc.Version ^= 0x5eed // a watch opened before the table was narrowed ends
				}
				return acc
			}
		},
		OnRead: func(op string, tables []string) string {
			if !copyOp(op) {
				return ""
			}
			m.register(rc)
			for _, t := range tables {
				if m.acls.TableNarrowed(t) {
					m.log.Error("table ACLs: refusing to copy a table whose reads are narrowed to a DAEMON session "+
						"that did not identify as a replica; upgrade the follower", "member", memberName(rc.peer), "table", t, "op", op)
					return t
				}
			}
			return ""
		},
		Close: func() { m.unregister(rc) },
	}
}

// replicaHooks end an identified replica's session once the leader's finalization changes under it
// (dropReplicas): its watches end and its reads are refused, so the follower reconnects and its
// new hello carries the new finalization.
func (m *aclMembers) replicaHooks(info server.SessionInfo) server.ConnHooks {
	gen := m.helloGen.Load()
	old := info.ReplicaACLVersion < server.RLSProtocolVersion
	var rc *replConn
	if old {
		rc = m.addOldReplica(info.Peer)
	}
	return server.ConnHooks{
		Access: func(inner func(string) dbrpc.TableAccess) func(string) dbrpc.TableAccess {
			return func(table string) dbrpc.TableAccess {
				acc := inner(table)
				if m.helloGen.Load() != gen {
					return dbrpc.TableAccess{Version: acc.Version ^ 0x4e110}
				}
				if old && m.acls.RLSEnabled(table) {
					// It would serve the table's rows without its policies: not copied to it, and a
					// watch opened before row-level security was enabled ends.
					return dbrpc.TableAccess{Version: acc.Version ^ 0x2715}
				}
				return acc
			}
		},
		Close: func() {
			if rc != nil {
				m.removeOldReplica(rc)
			}
		},
	}
}

// dropReplicas ends every identified replica session, so each follower says hello again.
func (m *aclMembers) dropReplicas() { m.helloGen.Add(1) }

// inProcessChild reports whether peer is this daemon's own supervised child (an exporter), which
// authenticates with the family or parent session it was handed: it is not a replica of any
// version.
func inProcessChild(peer server.Peer) bool {
	switch peer.Session.User {
	case "condor@parent", "condor@family":
		return peer.Session.Authenticated
	}
	return false
}

// register records rc as a copying session.
func (m *aclMembers) register(rc *replConn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case rc.closed, rc.tracked, rc.counted:
	case len(m.copiers) >= m.limit:
		m.untracked++
		rc.counted = true
		m.log.Error("table ACLs: too many copying sessions to track; statements that narrow reads are "+
			"refused until some close", "member", memberName(rc.peer), "limit", m.limit)
	default:
		rc.tracked = true
		m.copiers[rc] = struct{}{}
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
		delete(m.copiers, rc)
	case rc.counted:
		m.untracked--
	}
}

// narrowGate refuses a read-narrowing statement while an unidentified DAEMON session that copies
// tables is connected.
func (m *aclMembers) narrowGate() error {
	m.mu.Lock()
	var missing []string
	for rc := range m.copiers {
		missing = append(missing, memberName(rc.peer))
	}
	untracked := m.untracked
	m.mu.Unlock()
	if untracked > 0 {
		missing = append(missing, fmt.Sprintf("%d session(s) past the tracking limit", untracked))
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return &server.ACLError{Code: server.CodeMemberNotReady, Msg: fmt.Sprintf(
		"a DAEMON session copies tables without identifying as a replica that enforces table ACLs, so a "+
			"statement that narrows reads is refused: %s; upgrade it first", strings.Join(missing, ", "))}
}

// The replication hello (DBReplicate). The follower sends attrHelloVersion; the leader answers
// Ok, its own version, its finalization (attrHelloState) and, when finalized, the nonce.
const (
	attrHelloVersion = "TableACL"
	attrHelloState   = "Finalization"
	attrHelloNonce   = "Nonce"
)

// replicateHello answers a follower's hello on DBReplicate: refused unless the connection is a
// member, otherwise the leader's finalization. ok says the session may go on.
func (h *haRuntime) replicateHello(req *classad.ClassAd, level server.Level, peer server.Peer) (resp *classad.ClassAd, ok bool) {
	resp = classad.New()
	if !h.isMember(level, peer) {
		return fail(resp, "DBReplicate is for this cluster's HTCondorDB followers ("+knobHAMembers+")"), false
	}
	if v, _ := req.EvaluateAttrInt(attrHelloVersion); v < minHelloACLVersion {
		return fail(resp, "the hello states no table-ACL support"), false
	}
	mode, nonce := server.StoredUnfinalized, ""
	if h.aclStore != nil {
		mode, nonce = h.aclStore.state()
	}
	resp.InsertAttrBool("Ok", true)
	resp.InsertAttr(attrHelloVersion, server.ACLProtocolVersion)
	resp.InsertAttrString(attrHelloState, mode.String())
	resp.InsertAttrString(attrHelloNonce, nonce)
	return resp, true
}

// takeHelloReply records what the leader's hello reply says about its finalization.
func (h *haRuntime) takeHelloReply(resp *classad.ClassAd) {
	if h.aclStore == nil {
		return
	}
	w := leaderWord{known: true, mode: server.StoredUnverified}
	state, _ := resp.EvaluateAttrString(attrHelloState)
	switch state {
	case server.StoredFinalized.String():
		w.mode = server.StoredFinalized
		w.nonce, _ = resp.EvaluateAttrString(attrHelloNonce)
	case server.StoredUnfinalized.String():
		w.mode = server.StoredUnfinalized
	}
	h.aclStore.setLeaderWord(w)
}

// raftACLInterval is how often a raft leader asks its voters their table-ACL state.
const raftACLInterval = 15 * time.Second

// raftACLLoop runs on every consistent member; while it leads, it finalizes table ACLs once every
// voter, asked at its registered raft address (OpACLState), supports them.
func (h *haRuntime) raftACLLoop(ctx context.Context, cfg *config.Config, coord *consistent.Coordinator) {
	t := time.NewTicker(raftACLInterval)
	defer t.Stop()
	ask := func(addr string) (consistent.VoterACL, error) {
		actx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		resp, err := exchangeAd(actx, cfg, addr, command.DBControl, consistent.BuildACLStateRequest())
		if err != nil {
			return consistent.VoterACL{}, err
		}
		return consistent.ParseACLState(resp)
	}
	if h.askVoter != nil {
		h.askVoter.p.Store(&ask)
	}
	for {
		h.raftACLRound(coord, ask)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// raftACLRound is one pass of raftACLLoop, with ask reaching a voter at its registered address.
//
// It reads the FSM's finalization record only after a Barrier, so a Finalize entry an earlier
// leader committed is seen. Before asking, it marks the cluster as finalizing, so a member without
// table-ACL support is refused registration from then on and none can join between the answers
// and the entry. Whatever table_acls holds without the record -- rows, or a meta row claiming
// finalization -- was not written by a statement, and the Finalize entry empties it.
func (h *haRuntime) raftACLRound(coord *consistent.Coordinator, ask func(addr string) (consistent.VoterACL, error)) {
	store := h.aclStore
	if store == nil || !coord.IsLeader() {
		return
	}
	if h.members.Load().Empty() {
		store.log.Error("table ACLs: a consistent cluster finalizes them only once " + knobHAMembers +
			" names its HTCondorDB daemons; statements are refused until then")
		return
	}
	if err := coord.Barrier(); err != nil {
		return
	}
	if _, done := coord.FinalRecord(); done {
		return
	}
	ready := true
	for id, addr := range coord.StartFinalizing() {
		if id == coord.NodeID() {
			continue
		}
		v, err := ask(addr)
		if err != nil {
			store.log.Debug("table ACLs: asking a voter its state", "voter", id, "addr", addr, "err", err.Error())
			ready = false
			continue
		}
		if v.Version < consistent.TableACLVersion {
			ready = false
		}
	}
	if !ready {
		coord.SetFinalizing(false)
		return
	}
	fresh, err := newNonce()
	if err == nil {
		err = coord.Finalize(fresh)
	}
	if err != nil {
		coord.SetFinalizing(false)
		store.log.Warn("table ACLs: proposing finalization", "err", fmt.Sprint(err))
		return
	}
	store.log.Info("table ACLs: finalized on every voter")
	store.reload()
}

// batchPrivilegeGate decides a DBControl write batch by the table privileges, as dbrpc decides a
// session's row writes: a new key needs INSERT, a changed one UPDATE, a destroyed one DELETE.
//
// A system key (db.SystemKey) is refused at every level, as over dbrpc: those records are the
// store's own.
//
// Whether a key exists is read from this node's store. The coordinator asks only on a leader that
// has applied every entry earlier leaders committed; a key created by another writer between this check and the batch's apply is written
// without UPDATE having been checked.
//
// A table that holds the client to row-level security is then judged by its policies too
// (checkBatchRows).
func batchPrivilegeGate(svc *server.Service, level server.Level, peer server.Peer) func(*consistent.Batch) error {
	access := svc.ACLs().AccessFor(level, peer)
	return func(b *consistent.Batch) error {
		for _, op := range b.Ops {
			table := op.Table
			if table == "" {
				table = dbrpc.DefaultTable
			}
			if db.IsSystemKey(op.Key) {
				return fmt.Errorf("table %q: key %q: clients may not write system keys", table, op.Key)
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
		return checkBatchRows(svc, level, peer, b, func(table string) bool { return access(table).Rows != nil })
	}
}
