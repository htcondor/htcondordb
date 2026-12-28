package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/cedar/stream"
	htcondor "github.com/htcondor/golang-htcondor"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/dbpeer"
	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/ha/leaderfollower"
	"github.com/htcondor/htcondordb/schedule"
	"github.com/htcondor/htcondordb/server"
)

// HA modes (HTCONDORDB_HA_MODE).
const (
	modeStandalone     = "standalone"
	modeLeaderFollower = "leader-follower"
	modeConsistent     = "consistent"
)

// haRuntime captures the daemon's resolved HA configuration.
type haRuntime struct {
	mode       string
	role       string // "leader" or "follower" in leader-follower mode
	leaderAddr string
	// forceReadOnly is true for a follower (writes go to the leader) and for a
	// non-leader raft node (writes are redirected/proxied to the raft leader).
	forceReadOnly bool

	coord *consistent.Coordinator // set in consistent mode

	// scheduleTrust learns, on a follower, the schedule_meta record that arrived from the
	// leader, so this node adopts the replicated schedules if it is promoted.
	scheduleTrust *schedule.TrustStore
	// aclStore is the table-ACL store: it follows the leader's finalization on a follower, takes
	// the raft leader's confirmation on a member, and in consistent mode proposes ACL writes
	// through raft.
	aclStore *aclStore
	// members is HTCONDORDB_HA_MEMBERS: the identities of this cluster's HTCondorDB daemons. Empty,
	// the HA control operations admit any DAEMON peer, and table ACLs are not finalized in HA.
	// A reconfigure replaces it (reloadMembers).
	members atomic.Pointer[server.Identities]
	// raftRefusals limits how often refused raft connections are logged.
	raftRefusals refusalLog
	// askVoter asks a raft voter, at its registered address, its table-ACL state; set by
	// raftACLLoop.
	askVoter *voterAsker
}

// knobHAMembers names the cluster's HTCondorDB daemons.
const knobHAMembers = "HTCONDORDB_HA_MEMBERS"

// isMember reports whether a connection at level from peer is one of this cluster's HTCondorDB
// daemons: DAEMON, and named by HTCONDORDB_HA_MEMBERS. With the knob unset, any DAEMON peer
// (as before table ACLs), which is also why table ACLs then stay unfinalized in HA.
func (h *haRuntime) isMember(level server.Level, peer server.Peer) bool {
	if level != server.LevelDaemon {
		return false
	}
	members := h.members.Load()
	return members.Empty() || members.Admits(peer)
}

// reloadMembers reads HTCONDORDB_HA_MEMBERS from cfg; on an error the list in force stays. It
// decides connections opened from then on, not those already open.
func (h *haRuntime) reloadMembers(cfg *config.Config) error {
	members, err := server.ParseIdentities(splitEntries(getStr(cfg, knobHAMembers)))
	if err != nil {
		return fmt.Errorf("%s: %w", knobHAMembers, err)
	}
	h.members.Store(members)
	return nil
}

// warnOpenMembership warns, on a consistent node, that HTCONDORDB_HA_MEMBERS is unset.
func (h *haRuntime) warnOpenMembership(log *logging.Logger) {
	if h.mode == modeConsistent && h.members.Load().Empty() {
		log.Warn(logging.DestinationGeneral, "consistent HA: "+knobHAMembers+" is not set, so any peer with "+
			"DAEMON authorization may join the raft cluster and speak its protocol, which no table privilege or "+
			"row policy applies to; set it to the identities of this cluster's HTCondorDB daemons")
	}
}

// refusalLog lets each peer's refusal be logged once a minute. Raft redials several times a second
// for as long as its peer refuses it.
type refusalLog struct {
	mu     sync.Mutex
	since  time.Time
	logged map[string]bool
}

// maxRefusalsLogged bounds the peers logged, and remembered, in one minute.
const maxRefusalsLogged = 32

// due reports whether peer's refusal at now should be logged.
func (r *refusalLog) due(peer string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.logged == nil || now.Sub(r.since) >= time.Minute {
		r.since, r.logged = now, map[string]bool{}
	}
	if r.logged[peer] || len(r.logged) >= maxRefusalsLogged {
		return false
	}
	r.logged[peer] = true
	return true
}

// admitRaftPeer decides whether a connection may speak raft to this node: a member's may.
func (h *haRuntime) admitRaftPeer(level server.Level, peer server.Peer) error {
	if h.isMember(level, peer) {
		return nil
	}
	return fmt.Errorf("%q is not one of this cluster's HTCondorDB daemons (%s)", peer.Session.User, knobHAMembers)
}

// writesLocally reports whether this node writes its own store: standalone, or a leader-follower
// leader. A follower and a consistent member do not.
func (h *haRuntime) writesLocally() bool {
	switch h.mode {
	case modeStandalone:
		return true
	case modeLeaderFollower:
		return h.role == "leader"
	}
	return false
}

// aclNarrowGate is the mixed-version gate for statements that narrow reads: the connected
// replication members (standalone, leader-follower leader) or the raft voters (consistent).
func (h *haRuntime) aclNarrowGate(members *aclMembers) func() error {
	return func() error {
		if !h.olderFollowersConnect() {
			// Standalone serves no followers; a consistent cluster runs statements only once it
			// has finalized, which every voter supported, and refuses older members from then on.
			return nil
		}
		return members.narrowGate()
	}
}

// olderFollowersConnect reports whether a follower that predates table ACLs can replicate from this
// node: a leader-follower leader.
func (h *haRuntime) olderFollowersConnect() bool {
	return h.mode == modeLeaderFollower && h.role != "follower"
}

// installSessionHook gives svc's DBSession and DBReplicate connections the replication hooks, on a
// node that older followers can connect to.
func (h *haRuntime) installSessionHook(svc *server.Service, members *aclMembers) {
	if h.olderFollowersConnect() {
		svc.SetSessionHook(members.sessionHook)
	}
}

// detectHA reads the HA knobs and validates them.
func detectHA(cfg *config.Config) (*haRuntime, error) {
	mode := strings.ToLower(strings.TrimSpace(getStr(cfg, "HTCONDORDB_HA_MODE")))
	if mode == "" {
		mode = modeStandalone
	}
	h := &haRuntime{mode: mode, askVoter: &voterAsker{}}
	if err := h.reloadMembers(cfg); err != nil {
		return nil, err
	}
	switch mode {
	case modeStandalone:
		return h, nil
	case modeLeaderFollower:
		h.role = strings.ToLower(strings.TrimSpace(getStr(cfg, "HTCONDORDB_ROLE")))
		if h.role == "" {
			h.role = "leader"
		}
		switch h.role {
		case "leader":
			return h, nil
		case "follower":
			h.leaderAddr = strings.TrimSpace(getStr(cfg, "HTCONDORDB_LEADER"))
			if h.leaderAddr == "" {
				return nil, fmt.Errorf("HTCONDORDB_ROLE=follower requires HTCONDORDB_LEADER (the leader's address)")
			}
			h.forceReadOnly = true
			return h, nil
		default:
			return nil, fmt.Errorf("invalid HTCONDORDB_ROLE %q (want leader or follower)", h.role)
		}
	case modeConsistent:
		// The raft-backed consistent mode is coordinated in ha/consistent. Writes are NOT
		// server-side read-only here: they reach the store's commit path, where a propose
		// hook (set in startConsistent) routes them through raft instead of committing
		// locally -- the leader applies them by quorum; a non-leader's proposal returns a
		// not-leader error the client sees. Reads are served locally on every node.
		return h, nil
	default:
		return nil, fmt.Errorf("invalid HTCONDORDB_HA_MODE %q (want standalone, leader-follower, or consistent)", mode)
	}
}

// start launches any background HA machinery: a follower's replicator, or (in
// consistent mode) the raft coordinator and its CEDAR command handlers. srv is
// the command server the raft/control handlers are registered on (before Serve);
// advertise is this daemon's externally reachable command address, and nodeAddr the
// stable identity that names this node to raft (see nodeIdentity). It returns
// immediately; background work runs until ctx is cancelled.
func (h *haRuntime) start(ctx context.Context, d *daemon.Daemon, cfg *config.Config, svc *server.Service, srv *cedarserver.Server, advertise, nodeAddr string) error {
	switch {
	case h.mode == modeLeaderFollower && h.role == "follower":
		return h.startFollower(ctx, d, cfg, svc)
	case h.mode == modeConsistent:
		return h.startConsistent(ctx, d, cfg, svc, srv, advertise, nodeAddr)
	case h.mode == modeLeaderFollower:
		h.registerReplicate(srv, svc)
		return nil
	default:
		return nil
	}
}

// close releases HA resources (the raft coordinator). Safe to call always.
func (h *haRuntime) close() {
	if h.coord != nil {
		_ = h.coord.Close()
	}
}

// startFollower starts the leader-follower replicator against the configured
// leader, feeding the local database.
func (h *haRuntime) startFollower(ctx context.Context, d *daemon.Daemon, cfg *config.Config, svc *server.Service) error {
	connect := func(dctx context.Context, cmd int) (*cedarclient.HTCondorClient, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, cmd, "CLIENT")
		if err != nil {
			return nil, err
		}
		sec.Command = cmd
		sec.WantSessionAttrs = dbrpc.ClientSessionAttrNames()
		return cedarclient.ConnectAndAuthenticate(dctx, h.leaderAddr, sec)
	}
	dial := func(dctx context.Context) (*dbrpc.Client, error) {
		// An identified replication session first: the hello states this follower's table-ACL
		// support, and the reply carries the leader's finalization, which this follower follows.
		// A leader that predates table ACLs, or that refuses the hello, gets a plain session, and
		// this follower then applies no stored rule it cannot establish.
		cl, err := connect(dctx, command.DBReplicate)
		if err == nil {
			var resp *classad.ClassAd
			if resp, err = replicationHello(dctx, cl); err == nil {
				h.takeHelloReply(resp)
				return dbrpc.NewClient(dbrpc.NewCedarConn(ctx, cl.GetStream()),
					dbrpc.WithPeerSessionAttrs(dbpeer.Attrs(cl))), nil
			}
			_ = cl.Close()
		}
		d.Logger().Warn(logging.DestinationGeneral, "replication hello not answered; replicating over a plain session, "+
			"and stored table ACLs replicated from the leader are not applied", "leader", h.leaderAddr, "err", err.Error())
		if h.aclStore != nil {
			h.aclStore.setLeaderWord(helloFailed(err))
		}
		if cl, err = connect(dctx, command.DBSession); err != nil {
			return nil, err
		}
		// Closing the dbrpc client closes the underlying CEDAR stream, releasing
		// the connection; a reconnect dials afresh.
		return dbrpc.NewClient(dbrpc.NewCedarConn(ctx, cl.GetStream()),
			dbrpc.WithPeerSessionAttrs(dbpeer.Attrs(cl))), nil
	}

	repl, err := leaderfollower.NewReplicator(leaderfollower.ReplicatorConfig{
		Catalog:   svc.Catalog(),
		Dial:      dial,
		CursorDir: followerCursorFile(cfg),
		Logger:    d.Slog(),
		// schedule_meta before schedules, so a promoted follower never holds schedule rows
		// without the record that the scheduler created their table.
		Order: schedule.ReplicationOrder(),
		// table_acls ahead of every other table, so this follower never serves a table's rows
		// before it holds the table's ACL.
		First: []string{server.TableACLsTable},
		// The catalog tables are computed per node; a leader does not list them, and one that
		// did would not let them be watched.
		Skip: server.IsCatalogTable,
		// Trust the schedule_meta record the leader sent: only its daemon writes it there. It is
		// re-read in every session, so a follower upgraded after the record arrived sees it too.
		OnUpsert: h.observeReplicated,
		// The table ACLs follow a change to table_acls before the replicator applies anything
		// else: table_acls is First, so no row of a narrowed table lands before its rule does.
		OnChange: h.aclTableChanged,
		Replay:   append(schedule.ReplicationReplay(), server.TableACLsTable),
	})
	if err != nil {
		return err
	}
	d.Logger().Info(logging.DestinationGeneral, "starting leader-follower replication", "leader", h.leaderAddr)
	go func() {
		if err := repl.Run(ctx); err != nil && ctx.Err() == nil {
			d.Logger().Error(logging.DestinationGeneral, "replicator stopped", "err", err.Error())
		}
	}()
	return nil
}

// aclTableChanged re-reads table_acls, synchronously, when replication changed it.
func (h *haRuntime) aclTableChanged(table string) {
	if h.aclStore != nil && strings.EqualFold(table, server.TableACLsTable) {
		h.aclStore.reload()
	}
}

// observeReplicated hands a replicated row to the schedule trust store.
func (h *haRuntime) observeReplicated(table, key string, ad *classad.ClassAd) error {
	if h.scheduleTrust == nil {
		return nil
	}
	return h.scheduleTrust.ObserveReplicated(table, key, ad)
}

// helloFailed is what a follower knows of its leader when the replication hello failed with err. A
// leader that does not know DBReplicate predates table ACLs: no stored rule of its is legitimate,
// and the follower ignores them as the leader does. Any other failure says nothing, and the
// follower refuses, below DAEMON, the tables replicated rules name until a hello succeeds.
func helloFailed(err error) leaderWord {
	var ae *security.AuthorizationError
	if errors.As(err, &ae) && ae.ReturnCode == "CMD_NOT_FOUND" {
		return leaderWord{known: true, mode: server.StoredUnfinalized}
	}
	return leaderWord{}
}

// replicationHello sends this follower's hello on a DBReplicate connection and returns the
// leader's accepting reply.
func replicationHello(ctx context.Context, cl *cedarclient.HTCondorClient) (*classad.ClassAd, error) {
	req := classad.New()
	req.InsertAttr(attrHelloVersion, server.ACLProtocolVersion)
	s := cl.GetStream()
	out := message.NewMessageForStream(s)
	if err := out.PutClassAd(ctx, req); err != nil {
		return nil, err
	}
	if err := out.FinishMessage(ctx); err != nil {
		return nil, err
	}
	resp, err := message.NewMessageFromStream(s).GetClassAd(ctx)
	if err != nil {
		return nil, err
	}
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		msg, _ := resp.EvaluateAttrString("Error")
		return nil, fmt.Errorf("the leader refused the replication hello: %s", msg)
	}
	return resp, nil
}

// registerReplicate serves DBReplicate on a leader-follower leader: the follower's hello, then a
// dbrpc session the HA layer knows as an identified replica.
func (h *haRuntime) registerReplicate(srv *cedarserver.Server, svc *server.Service) {
	srv.Handle(command.DBReplicate, func(hctx context.Context, c *cedarserver.Conn) error {
		req, err := message.NewMessageFromStream(c.Stream).GetClassAd(hctx)
		if err != nil {
			return err
		}
		level, peer := svc.LevelAndPeer(c)
		resp, ok := h.replicateHello(req, level, peer)
		out := message.NewMessageForStream(c.Stream)
		if err := out.PutClassAd(hctx, resp); err != nil {
			return err
		}
		if err := out.FinishMessage(hctx); err != nil {
			return err
		}
		if !ok {
			return nil
		}
		v, _ := req.EvaluateAttrInt(attrHelloVersion)
		return svc.ServeReplicaVersion(hctx, c, int(v))
	}, "DAEMON")
}

// aclRole is how this node holds table_acls (aclStore.role).
func (h *haRuntime) aclRole() aclRole {
	switch {
	case h.mode == modeConsistent:
		return roleMember
	case h.mode == modeLeaderFollower && h.role == "follower":
		return roleFollower
	}
	return roleWriter
}

// exchangeAd sends one ClassAd request on cmd to addr and returns the response.
func exchangeAd(ctx context.Context, cfg *config.Config, addr string, cmd int, req *classad.ClassAd) (*classad.ClassAd, error) {
	sec, err := htcondor.GetSecurityConfig(cfg, cmd, "CLIENT")
	if err != nil {
		return nil, err
	}
	sec.Command = cmd
	cl, err := cedarclient.ConnectAndAuthenticate(ctx, addr, sec)
	if err != nil {
		return nil, err
	}
	defer func() { _ = cl.Close() }()
	s := cl.GetStream()
	out := message.NewMessageForStream(s)
	if err := out.PutClassAd(ctx, req); err != nil {
		return nil, err
	}
	if err := out.FinishMessage(ctx); err != nil {
		return nil, err
	}
	return message.NewMessageFromStream(s).GetClassAd(ctx)
}

// followerCursorFile is the directory where the follower persists its per-table stream
// cursors (HTCONDORDB_CURSOR_DIR, default $(SPOOL)/htcondordb/replica_cursors).
func followerCursorFile(cfg *config.Config) string {
	if v := strings.TrimSpace(getStr(cfg, "HTCONDORDB_CURSOR_DIR")); v != "" {
		return v
	}
	if v := strings.TrimSpace(getStr(cfg, "HTCONDORDB_CURSOR_FILE")); v != "" {
		return v // legacy name; treated as a directory now
	}
	if spool := strings.TrimSpace(getStr(cfg, "SPOOL")); spool != "" {
		return filepath.Join(spool, "htcondordb", "replica_cursors")
	}
	return ""
}

// startConsistent builds the raft coordinator, registers the CEDAR raft
// transport and control command handlers, and starts consensus. Reads are served
// locally on every node (read-only); writes are proposed to raft and committed by
// quorum, with non-leaders redirecting clients to the leader.
func (h *haRuntime) startConsistent(ctx context.Context, d *daemon.Daemon, cfg *config.Config, svc *server.Service, srv *cedarserver.Server, advertise, nodeAddr string) error {
	wireWrites, err := raftWireWrites(cfg)
	if err != nil {
		return err
	}
	nodeID := strings.TrimSpace(getStr(cfg, "HTCONDORDB_NODE_ID"))
	if nodeID == "" {
		// nodeAddr, not advertise: a node's raft identity must not move when something
		// about how it is *reached* changes. Every parameter the advertised address
		// carries -- the certificate alias, the IPv6 address, a CCB contact -- is one
		// such thing, and each would rename every self-joined node on upgrade, leaving
		// the old names in the configuration as unreachable voters.
		nodeID = nodeAddr
	}
	peers, err := parsePeers(getStr(cfg, "HTCONDORDB_RAFT_PEERS"))
	if err != nil {
		return err
	}

	// CEDAR dial to a peer's raft command: raft's byte stream tunnels over the
	// authenticated, encrypted CEDAR session.
	dial := func(dctx context.Context, addr string, timeout time.Duration) (*stream.Stream, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBRaft, "CLIENT")
		if err != nil {
			return nil, err
		}
		sec.Command = command.DBRaft
		cl, err := cedarclient.ConnectAndAuthenticate(dctx, addr, sec)
		if err != nil {
			return nil, err
		}
		return cl.GetStream(), nil
	}

	coordCfg := consistent.CoordinatorConfig{
		NodeID:      nodeID,
		Advertise:   advertise,
		Catalog:     svc.Catalog(),
		Dial:        dial,
		DataDir:     filepath.Join(databaseDir(d, cfg), "raft"),
		Bootstrap:   configBool(cfg, "HTCONDORDB_RAFT_BOOTSTRAP"),
		Peers:       peers,
		ClusterSize: configInt(cfg, "HTCONDORDB_RAFT_SIZE"),
		Logger:      d.Slog(),
	}
	h.coordinatorHooks(svc, &coordCfg)
	coordCfg.ConfirmPeer = func(id, addr string) error {
		actx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		resp, err := exchangeAd(actx, cfg, addr, command.DBControl, consistent.BuildACLStateRequest())
		if err != nil {
			return fmt.Errorf("asking %s at %s whether it takes this node as a member: %w", id, addr, err)
		}
		if err := consistent.TakenAsMember(resp); err != nil {
			return fmt.Errorf("%s does not take this node as a member; its %s must name this node: %w", id, knobHAMembers, err)
		}
		return nil
	}
	coord, err := consistent.NewCoordinator(coordCfg)
	if err != nil {
		return err
	}
	h.attachCoordinator(coord)

	// Route client writes through raft: every committing transaction's ops become a
	// table-qualified raft batch, applied by the FSM (the store's sole writer) once a
	// quorum commits. A proposal on a non-leader returns a not-leader error to the client.
	// Set before serving begins (start runs before d.Serve).
	//
	// A member whose build predates wire records in the raft log would apply a wire-form write as
	// old-ClassAd text, which cannot hold every value. HTCONDORDB_RAFT_WIRE_WRITES = false keeps
	// proposals to text during a rolling upgrade; so does a snapshot format pinned to version 1,
	// which says a build older still may be reading.
	consistent.InstallProposeHook(svc.RPC(), coord, !wireWrites || svc.SnapshotWriteVersion() == db.SnapshotFormatV1)

	h.warnOpenMembership(d.Logger())

	// DBRaft carries the raft transport: hand each accepted CEDAR stream to raft
	// and block until raft is done with it (so the server keeps the socket open).
	//
	// Only from a member. Raft believes what its peers say -- who leads, what is committed -- and
	// what it commits is applied below every table privilege, so DAEMON alone, which every HTCondor
	// daemon in a pool may hold, is not enough.
	srv.Handle(command.DBRaft, func(hctx context.Context, c *cedarserver.Conn) error {
		peer := server.PeerOf(c)
		if err := h.admitRaftPeer(svc.LevelOf(c), peer); err != nil {
			host, _, _ := net.SplitHostPort(c.RemoteAddr)
			if h.raftRefusals.due(peer.Session.User+" "+host, time.Now()) {
				d.Logger().Warn(logging.DestinationGeneral, "refused a raft connection (logged once a minute for each peer)",
					"peer", c.RemoteAddr, "err", err.Error())
			}
			return err
		}
		done, err := coord.Layer().DeliverWait(c.Stream)
		if err != nil {
			return err
		}
		select {
		case <-done:
		case <-hctx.Done():
		}
		return nil
	}, "DAEMON")

	// DBControl carries the ClassAd request/response control protocol
	// (leader-discovery, peer registration, write-batch submission).
	srv.Handle(command.DBControl, func(hctx context.Context, c *cedarserver.Conn) error {
		req := message.NewMessageFromStream(c.Stream)
		reqAd, err := req.GetClassAd(hctx)
		if err != nil {
			return err
		}
		// A write batch is gated as this client's dbrpc writes are (server.Service.ServeOptionsFor):
		// an identity-owned table admits it only when the client authenticated as an owner.
		// Row writes are decided by the table privileges and row-level security, as over dbrpc
		// (server.TableACLs).
		peer := server.PeerOf(c)
		level := svc.LevelOf(c)
		caller := consistent.ControlCaller{Member: h.isMember(level, peer), Addr: c.RemoteAddr}
		respAd := coord.HandleControlGated(reqAd, caller, nil, batchPrivilegeGate(svc, level, peer))
		resp := message.NewMessageForStream(c.Stream)
		if err := resp.PutClassAd(hctx, respAd); err != nil {
			return err
		}
		return resp.FinishMessage(hctx) // flush the frame (EOM); PutClassAd only buffers
	}, "WRITE")

	// Self-join: a non-bootstrap node that is given a seed member address registers
	// itself with the cluster instead of requiring the admin to register each peer by
	// hand. It contacts the seed (any existing member; the ControlClient follows a
	// redirect to the current leader) and asks to be admitted as a voter, retrying
	// until it succeeds (the seed may not be up or elected yet). The leader admits the
	// first HTCONDORDB_RAFT_SIZE-1 peers that register and refuses the rest, so the
	// admin configures only the quorum size on the leader and a seed address on each
	// joiner. Explicit out-of-band registration (DBControl "register") still works and
	// is complementary. Skipped on the bootstrap node and when no seed is configured
	// (e.g. an explicit-Peers cluster, where membership is fixed at bootstrap).
	// As leader, ask every voter its table-ACL support and finalize once all have it; confirm the
	// finalization to voters that have not recorded it.
	go h.raftACLLoop(ctx, cfg, coord)

	if !configBool(cfg, "HTCONDORDB_RAFT_BOOTSTRAP") {
		if seed := strings.TrimSpace(getStr(cfg, "HTCONDORDB_RAFT_SEED")); seed != "" {
			h.startSelfJoin(ctx, d, cfg, nodeID, advertise, seed)
		}
	}

	d.Logger().Info(logging.DestinationGeneral, "consistent HA (raft over CEDAR) started",
		"node_id", nodeID, "advertise", advertise, "bootstrap", configBool(cfg, "HTCONDORDB_RAFT_BOOTSTRAP"),
		"cluster_size", configInt(cfg, "HTCONDORDB_RAFT_SIZE"), "peers", len(peers))
	return nil
}

// coordinatorHooks sets the parts of cc that tie the raft coordinator to this daemon's tables.
func (h *haRuntime) coordinatorHooks(svc *server.Service, cc *consistent.CoordinatorConfig) {
	// A write batch over DBControl must not reach a table an in-process writer owns, any
	// more than a dbrpc write may (server.Service.ServeOptions).
	cc.TableWritable = func(table string) bool { return svc.ACLs().Writable(table, "") }
	if h.aclStore == nil {
		return
	}
	store := h.aclStore
	// Finalization is a raft entry: the FSM empties table_acls -- no rule written before it is
	// legitimate -- writes its meta row, and records the finalization in its own state. Only ACL
	// statement batches change table_acls after that. table_acls is re-read as soon as a batch or a
	// snapshot restore changes it, and nothing below DAEMON is served while a restore runs.
	cc.FinalizeTable, cc.FinalizeKey = server.TableACLsTable, server.ACLMetaKey
	cc.FinalizeMeta = func(nonce string) *classad.ClassAd { return finalMetaAd(nonce, time.Time{}) }
	cc.OnFinalize = func(string) { store.reload() }
	cc.OnTableApplied = h.aclTableChanged
	cc.BeforeRestore = func() {
		store.loading.Store(true)
		store.reload()
	}
	cc.AfterRestore = func() {
		store.loading.Store(false)
		store.reload()
	}
	cc.OnCaughtUp = store.reload
	cc.ACLState = func() int { return consistent.TableACLVersion }
}

// attachCoordinator ties the ACL store to the raft coordinator: statements are proposed through
// it on the leader, and the FSM's finalization record says whether table_acls applies.
func (h *haRuntime) attachCoordinator(coord *consistent.Coordinator) {
	h.coord = coord
	if h.aclStore == nil {
		return
	}
	s := h.aclStore
	// Set under reloadMu: the FSM may already be reloading the store (OnCaughtUp, OnTableApplied).
	s.reloadMu.Lock()
	s.coord = func() *consistent.Coordinator { return coord }
	s.writes = func() (bool, string) {
		if coord.IsLeader() {
			return true, ""
		}
		addr, _ := coord.LeaderAddr()
		return false, addr
	}
	s.fsmRecord = func() (string, bool) {
		r, ok := coord.FinalRecord()
		return r.Nonce, ok
	}
	s.caughtUp = coord.CaughtUp
	s.reloadMu.Unlock()
	s.reload()
}

// startSelfJoin launches a background goroutine that registers this node as a raft
// voter by contacting the configured seed member over the DBControl protocol. It
// retries with a fixed backoff until admitted (RegisterPeer is idempotent, so a
// repeat after a leader change or restart is harmless) or ctx is cancelled.
func (h *haRuntime) startSelfJoin(ctx context.Context, d *daemon.Daemon, cfg *config.Config, nodeID, advertise, seed string) {
	exchange := func(ectx context.Context, target string, req *classad.ClassAd) (*classad.ClassAd, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBControl, "CLIENT")
		if err != nil {
			return nil, err
		}
		sec.Command = command.DBControl
		cl, err := cedarclient.ConnectAndAuthenticate(ectx, target, sec)
		if err != nil {
			return nil, err
		}
		defer func() { _ = cl.Close() }()
		s := cl.GetStream()
		out := message.NewMessageForStream(s)
		if err := out.PutClassAd(ectx, req); err != nil {
			return nil, err
		}
		if err := out.FinishMessage(ectx); err != nil { // flush the frame (EOM)
			return nil, err
		}
		return message.NewMessageFromStream(s).GetClassAd(ectx)
	}
	cc := consistent.NewControlClient(seed, exchange)
	d.Logger().Info(logging.DestinationGeneral, "consistent HA: self-joining cluster",
		"seed", seed, "node_id", nodeID, "advertise", advertise)
	go func() {
		for {
			if err := cc.Register(ctx, nodeID, advertise); err == nil {
				d.Logger().Info(logging.DestinationGeneral, "consistent HA: joined cluster",
					"seed", seed, "node_id", nodeID)
				return
			} else if ctx.Err() == nil {
				d.Logger().Info(logging.DestinationGeneral, "consistent HA: waiting to join cluster",
					"seed", seed, "err", err.Error())
			}
			select {
			case <-time.After(time.Second):
			case <-ctx.Done():
				return
			}
		}
	}()
}

// parsePeers parses "id1@addr1 id2@addr2 ..." into raft servers.
func parsePeers(s string) ([]raft.Server, error) {
	var out []raft.Server
	for _, tok := range strings.Fields(s) {
		id, addr, ok := strings.Cut(tok, "@")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("invalid HTCONDORDB_RAFT_PEERS entry %q (want id@address)", tok)
		}
		out = append(out, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)})
	}
	return out, nil
}

func configBool(cfg *config.Config, key string) bool {
	v := strings.ToLower(strings.TrimSpace(getStr(cfg, key)))
	return v == "true" || v == "1" || v == "yes" || v == "t"
}

func configInt(cfg *config.Config, key string) int {
	var n int
	if _, err := fmt.Sscanf(strings.TrimSpace(getStr(cfg, key)), "%d", &n); err != nil {
		return 0
	}
	return n
}

// binOverride reads a binary-path override, preferring the current setting name and falling back
// to the one it replaced. A config file is not rewritten by a package upgrade, so a deployment
// that set the old name keeps working until someone edits it; the binaries themselves are replaced
// by the upgrade, so they need no such grace.
func binOverride(cfg *config.Config, name, legacy string) string {
	if v := getStr(cfg, name); v != "" {
		return v
	}
	return getStr(cfg, legacy)
}

func getStr(cfg *config.Config, key string) string {
	v, _ := cfg.Get(key)
	return v
}
