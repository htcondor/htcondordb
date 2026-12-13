package main

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"time"

	"github.com/hashicorp/raft"
	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/message"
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
	// aclStore is the table-ACL store: it learns the replicated table_acls adoption token, and in
	// consistent mode proposes ACL writes through raft.
	aclStore *aclStore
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
		if h.coord != nil {
			return consistentNarrowGate(h.coord, h.aclKeyID)()
		}
		return members.narrowGate()
	}
}

// detectHA reads the HA knobs and validates them.
func detectHA(cfg *config.Config) (*haRuntime, error) {
	mode := strings.ToLower(strings.TrimSpace(getStr(cfg, "HTCONDORDB_HA_MODE")))
	if mode == "" {
		mode = modeStandalone
	}
	h := &haRuntime{mode: mode}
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
	dial := func(dctx context.Context) (*dbrpc.Client, error) {
		sec, err := htcondor.GetSecurityConfig(cfg, command.DBSession, "CLIENT")
		if err != nil {
			return nil, err
		}
		sec.Command = command.DBSession
		sec.WantSessionAttrs = dbrpc.ClientSessionAttrNames()
		// State this follower's table-ACL support before the session, so the leader serves it
		// once read-narrowing rules exist. A leader that predates DBTableACL refuses the
		// command, which changes nothing here.
		h.announceToLeader(dctx, cfg)
		cl, err := cedarclient.ConnectAndAuthenticate(dctx, h.leaderAddr, sec)
		if err != nil {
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

// observeReplicated hands a replicated row to the schedule trust store. A table_acls row is not
// handed to anything: its seal, checked against the key the leader gave this follower, is what
// says who wrote it (aclStore.read).
func (h *haRuntime) observeReplicated(table, key string, ad *classad.ClassAd) error {
	if h.scheduleTrust == nil {
		return nil
	}
	return h.scheduleTrust.ObserveReplicated(table, key, ad)
}

// announceToLeader tells the leader, over DBTableACL, which table-ACL version this follower
// enforces, and takes the table-ACL key from its reply. Failures are logged at debug level: an
// older leader has no such command, and then this follower holds no key and applies no stored
// ACL it replicates.
func (h *haRuntime) announceToLeader(ctx context.Context, cfg *config.Config) {
	req := classad.New()
	req.InsertAttrString("Action", "announce")
	req.InsertAttr("TableACL", server.ACLProtocolVersion)
	resp, err := exchangeAd(ctx, cfg, h.leaderAddr, command.DBTableACL, req)
	if err != nil {
		slog.Debug("table ACLs: announcing to the leader failed", "leader", h.leaderAddr, "err", err.Error())
		return
	}
	h.takeACLKey(resp)
}

// takeACLKey adopts the table-ACL key a leader's reply to an announcement carries.
func (h *haRuntime) takeACLKey(resp *classad.ClassAd) {
	key, _ := resp.EvaluateAttrString(attrACLKey)
	if key == "" || h.aclStore == nil {
		return
	}
	if err := h.aclStore.setKey(key); err != nil {
		slog.Error("table ACLs: the leader's key was not stored", "err", err.Error())
	}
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
	coord, err := consistent.NewCoordinator(coordCfg)
	if err != nil {
		return err
	}
	h.coord = coord
	if h.aclStore != nil {
		h.aclStore.coord = func() *consistent.Coordinator { return coord }
		h.aclStore.writes = func() (bool, string) {
			if coord.IsLeader() {
				return true, ""
			}
			addr, _ := coord.LeaderAddr()
			return false, addr
		}
	}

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

	// DBRaft carries the raft transport: hand each accepted CEDAR stream to raft
	// and block until raft is done with it (so the server keeps the socket open).
	srv.Handle(command.DBRaft, func(hctx context.Context, c *cedarserver.Conn) error {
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
		// Row writes are decided by the table privileges, as over dbrpc (server.TableACLs).
		peer := server.PeerOf(c)
		level := svc.LevelOf(c)
		caller := consistent.ControlCaller{Daemon: level == server.LevelDaemon, Addr: c.RemoteAddr}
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
	// Announce this node's table-ACL support to the leader, again and again, so a new leader learns
	// it too (see consistentNarrowGate).
	go h.announceLoop(ctx, cfg, coord)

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
	// The leader hands its table-ACL key to each member that announces (DAEMON only), making one
	// if it has none and table_acls is empty; rows the log carries apply only under it.
	cc.AnnounceReply = func(resp *classad.ClassAd) {
		if h.aclStore != nil {
			h.aclStore.addKeyTo(resp)
		}
	}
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
