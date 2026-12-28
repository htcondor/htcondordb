package consistent

import (
	"errors"
	"fmt"
	"github.com/PelicanPlatform/classad/classad"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// CoordinatorConfig configures a consistent-mode raft node.
type CoordinatorConfig struct {
	// NodeID is this node's stable raft identity (e.g. "htcondordb@host").
	NodeID string
	// Advertise is this node's raft address other nodes dial (a CEDAR sinful).
	Advertise string
	// Catalog is the table catalog the FSM applies to (its sole writer). Replication
	// covers every table, not just the default one.
	Catalog *db.Catalog
	// DefaultTable is where a table-unqualified op applies (default "ads").
	DefaultTable string
	// Dial opens a CEDAR raft connection to a peer. Required.
	Dial DialFunc
	// DataDir holds persistent raft snapshots. Required.
	DataDir string

	// Bootstrap marks this node as the initial leader that initializes a brand
	// new cluster. Only one node should set it, once.
	Bootstrap bool
	// Peers, if set on the bootstrap node, is the explicit initial member set
	// (including self). If empty, the cluster starts single-node and grows as
	// peers register (see ClusterSize / RegisterPeer).
	Peers []raft.Server
	// ClusterSize is N: when the bootstrap node is not given an explicit Peers
	// list, it adopts the first N members (itself plus the first N-1 peers that
	// register at DAEMON level) and then stops growing. 0 means "only those in
	// Peers" (or single-node if Peers is empty).
	ClusterSize int

	// TableWritable, if set, is consulted for every table a client write batch (the DBControl
	// "apply" request) touches; a false answer refuses the whole batch. It is the consistent-mode
	// counterpart of dbrpc.ServeOptions.TableWritable: a table a writer inside the daemon owns
	// must not change through this path either. Must be safe for concurrent use.
	TableWritable func(table string) bool

	// ConfirmPeer, if set, is asked before the leader adds a new voter whether the peer at addr
	// takes this node as a member. A voter that refuses its leader still counts towards the
	// quorum, so adding one can stop every write, and it cannot be removed without a quorum either.
	ConfirmPeer func(id, addr string) error

	// ACLState, if set, answers the leader's table-ACL state request (OpACLState) with this
	// member's table-ACL version.
	ACLState func() (version int)
	// FinalizeTable is the table-ACL table: only a Finalize entry and ACL batches (Batch.ACL)
	// change it. A Finalize entry empties it and writes FinalizeMeta(nonce) under FinalizeKey,
	// then the FSM records the finalization (FinalRecord) and calls OnFinalize(nonce).
	FinalizeTable string
	FinalizeKey   string
	FinalizeMeta  func(nonce string) *classad.ClassAd
	OnFinalize    func(nonce string)
	// OnTableApplied is called after a batch changed a table; BeforeRestore and AfterRestore
	// around an FSM snapshot restore.
	OnTableApplied func(table string)
	BeforeRestore  func()
	AfterRestore   func()
	// OnCaughtUp is called once this node's FSM has applied every command its raft log held when
	// the coordinator started (CaughtUp).
	OnCaughtUp func()

	// Timeout bounds raft Apply / membership operations (default 10s).
	Timeout time.Duration
	// Logger receives coordinator diagnostics (raft's own logs go to hclog).
	Logger *slog.Logger
}

// Coordinator owns a raft node and exposes the write-proposal and
// leader-discovery surface the daemon needs.
type Coordinator struct {
	cfg     CoordinatorConfig
	log     *slog.Logger
	timeout time.Duration

	fsm   *FSM
	layer *StreamLayer
	trans *raft.NetworkTransport
	raft  *raft.Raft
	store *raftboltdb.BoltStore // durable log + stable store
	snaps raft.SnapshotStore

	// finalizing is set while the leader prepares to finalize table ACLs (StartFinalizing).
	finalizing atomic.Bool
	// membership orders a registration -- its table-ACL check and the voter it adds -- against
	// StartFinalizing, so the voter set a finalization round asks holds every voter added while
	// finalization was not yet marked.
	membership sync.Mutex
	// registerChecked, when set (tests), runs after a registration's table-ACL check.
	registerChecked func()

	// judgedTerm is the raft term in which readyToJudge last passed a Barrier.
	judgedTerm atomic.Uint64

	mu      sync.Mutex
	members map[raft.ServerID]raft.ServerAddress // registered members (bootstrap tracking)
}

// NewCoordinator constructs the raft node, its CEDAR transport, and (on the
// bootstrap node of a fresh cluster) the initial configuration.
func NewCoordinator(cfg CoordinatorConfig) (*Coordinator, error) {
	if cfg.Catalog == nil {
		return nil, fmt.Errorf("consistent: Catalog is required")
	}
	if cfg.DefaultTable == "" {
		cfg.DefaultTable = "ads"
	}
	if cfg.Dial == nil {
		return nil, fmt.Errorf("consistent: Dial is required")
	}
	if cfg.NodeID == "" || cfg.Advertise == "" {
		return nil, fmt.Errorf("consistent: NodeID and Advertise are required")
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("consistent: DataDir is required")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	if err := os.MkdirAll(cfg.DataDir, 0o750); err != nil {
		return nil, fmt.Errorf("consistent: creating data dir: %w", err)
	}

	hlog := hclog.New(&hclog.LoggerOptions{Name: "raft", Level: hclog.Warn, Output: os.Stderr})

	snaps, err := raft.NewFileSnapshotStore(cfg.DataDir, 2, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("consistent: snapshot store: %w", err)
	}
	// Durable log + stable store: membership and the log survive restarts, so a
	// node rejoins with its state intact rather than re-bootstrapping.
	store, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("consistent: bolt store: %w", err)
	}
	fsm, err := newFSMFor(cfg, log)
	if err == nil {
		err = fsm.checkRecord(store, snaps)
	}
	var replayTo uint64
	if err == nil {
		replayTo, err = lastCommandIndex(store)
	}
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	fsm.awaitReplay(replayTo, cfg.OnCaughtUp)
	layer := NewStreamLayer(cfg.Advertise, cfg.Dial)
	trans := raft.NewNetworkTransportWithConfig(&raft.NetworkTransportConfig{
		Stream:  layer,
		MaxPool: 3,
		Timeout: timeout,
		Logger:  hlog,
	})

	rcfg := raft.DefaultConfig()
	rcfg.LocalID = raft.ServerID(cfg.NodeID)
	rcfg.Logger = hlog

	r, err := raft.NewRaft(rcfg, fsm, store, store, snaps, trans)
	if err != nil {
		_ = store.Close()
		trans.Close()
		return nil, fmt.Errorf("consistent: creating raft: %w", err)
	}
	// raft restored its latest snapshot, if any, before returning: the FSM holds every command up
	// to that snapshot's index.
	if idx, perr := strconv.ParseUint(r.Stats()["last_snapshot_index"], 10, 64); perr == nil {
		fsm.noteApplied(idx)
	}

	c := &Coordinator{
		cfg:     cfg,
		log:     log,
		timeout: timeout,
		fsm:     fsm,
		layer:   layer,
		trans:   trans,
		raft:    r,
		store:   store,
		snaps:   snaps,
		members: map[raft.ServerID]raft.ServerAddress{},
	}

	if err := c.maybeBootstrap(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// maybeBootstrap initializes a fresh cluster from the bootstrap node.
func (c *Coordinator) maybeBootstrap() error {
	if !c.cfg.Bootstrap {
		return nil
	}
	// A restart with durable state must not re-bootstrap: the existing
	// configuration (including any peers added since) is authoritative.
	if has, err := raft.HasExistingState(c.store, c.store, c.snaps); err == nil && has {
		c.log.Info("consistent: existing raft state found; skipping bootstrap")
		if cfg := c.raft.GetConfiguration(); cfg.Error() == nil {
			for _, s := range cfg.Configuration().Servers {
				c.members[s.ID] = s.Address
			}
		}
		return nil
	}
	servers := c.cfg.Peers
	if len(servers) == 0 {
		// Start single-node; grow via RegisterPeer as members register.
		servers = []raft.Server{{
			ID:      raft.ServerID(c.cfg.NodeID),
			Address: raft.ServerAddress(c.cfg.Advertise),
		}}
	}
	fut := c.raft.BootstrapCluster(raft.Configuration{Servers: servers})
	if err := fut.Error(); err != nil && err != raft.ErrCantBootstrap {
		return fmt.Errorf("consistent: bootstrap: %w", err)
	}
	for _, s := range servers {
		c.members[s.ID] = s.Address
	}
	c.log.Info("consistent: bootstrapped raft cluster", "servers", len(servers), "cluster_size", c.cfg.ClusterSize)
	return nil
}

// Log/stable state is stored durably in boltdb (raft.db) and the FSM state in
// FileSnapshotStore snapshots, so a node's membership and log survive restarts.

// Layer returns the CEDAR stream layer, so the daemon's DBRaft command handler
// can Deliver accepted peer streams into the transport.
func (c *Coordinator) Layer() *StreamLayer { return c.layer }

// Apply proposes a write batch to the cluster. It returns raft.ErrNotLeader if
// this node is not the leader (the caller then redirects the client to
// LeaderAddr), an FSM error if the batch could not be applied, or nil on a
// quorum-committed success.
func (c *Coordinator) Apply(b *Batch) error {
	if b.Empty() {
		return nil
	}
	data, err := b.Encode()
	if err != nil {
		return err
	}
	fut := c.raft.Apply(data, c.timeout)
	if err := fut.Error(); err != nil {
		return err // includes raft.ErrNotLeader
	}
	if resp := fut.Response(); resp != nil {
		if e, ok := resp.(error); ok {
			return e
		}
	}
	return nil
}

// Barrier waits until every entry committed before it is applied to this node's FSM. Only the
// leader can issue one (raft.ErrNotLeader otherwise). A check made after it sees every write the
// cluster has committed.
func (c *Coordinator) Barrier() error {
	return c.raft.Barrier(c.timeout).Error()
}

// readyToJudge returns nil when this node leads and its FSM has applied every entry an earlier
// leader committed, so a write may be judged against its store; raft.ErrNotLeader when it does not
// lead. A new leader can still be applying those entries, so the first call in a term waits for a
// Barrier.
func (c *Coordinator) readyToJudge() error {
	if !c.IsLeader() {
		return raft.ErrNotLeader
	}
	term := c.raft.CurrentTerm()
	if c.judgedTerm.Load() == term {
		return nil
	}
	if err := c.Barrier(); err != nil {
		return err
	}
	c.judgedTerm.Store(term)
	return nil
}

// TransferLeadership asks the leader to hand leadership to another voter.
func (c *Coordinator) TransferLeadership() error {
	return c.raft.LeadershipTransfer().Error()
}

// NodeID is this node's raft id.
func (c *Coordinator) NodeID() string { return c.cfg.NodeID }

// Voters returns the ids of the voting members in the current raft configuration.
func (c *Coordinator) Voters() []string {
	f := c.raft.GetConfiguration()
	if f.Error() != nil {
		return nil
	}
	var out []string
	for _, s := range f.Configuration().Servers {
		if s.Suffrage == raft.Voter {
			out = append(out, string(s.ID))
		}
	}
	return out
}

// VoterAddrs returns each voter's id and registered raft address.
func (c *Coordinator) VoterAddrs() map[string]string {
	f := c.raft.GetConfiguration()
	if f.Error() != nil {
		return nil
	}
	out := map[string]string{}
	for _, s := range f.Configuration().Servers {
		if s.Suffrage == raft.Voter {
			out[string(s.ID)] = string(s.Address)
		}
	}
	return out
}

// serverAddr is the raft address of server id, of any suffrage.
func (c *Coordinator) serverAddr(id string) (string, bool) {
	f := c.raft.GetConfiguration()
	if f.Error() != nil {
		return "", false
	}
	for _, s := range f.Configuration().Servers {
		if string(s.ID) == id {
			return string(s.Address), true
		}
	}
	return "", false
}

// Finalize proposes the entry that finalizes table ACLs with nonce (Batch.Finalize). The FSM
// applies only the first one.
func (c *Coordinator) Finalize(nonce string) error {
	if nonce == "" {
		return errors.New("consistent: finalizing needs a nonce")
	}
	return c.Apply(&Batch{Finalize: nonce})
}

// FinalRecord is the cluster's table-ACL finalization, as this node's FSM applied it.
func (c *Coordinator) FinalRecord() (FinalRecord, bool) { return c.fsm.FinalRecord() }

// StartFinalizing marks that the leader is about to propose finalization -- from then on a member
// without table-ACL support is refused registration, as it is after finalization -- and returns
// the voters (id to raft address) to ask. A registration already past its check is finished
// first, so its voter is among them.
func (c *Coordinator) StartFinalizing() map[string]string {
	c.membership.Lock()
	defer c.membership.Unlock()
	c.finalizing.Store(true)
	return c.VoterAddrs()
}

// SetFinalizing sets or clears the mark StartFinalizing sets.
func (c *Coordinator) SetFinalizing(on bool) { c.finalizing.Store(on) }

// CaughtUp reports whether this node's FSM has applied every command its raft log held when the
// coordinator started. Until then the catalog can mix the snapshot raft restored at start-up with
// what was applied after it: a table the snapshot lacks keeps the rows it had at shutdown, while
// the snapshot's tables go back to the snapshot until the log replays.
func (c *Coordinator) CaughtUp() bool { return c.fsm.CaughtUp() }

// Snapshot has raft take a snapshot of the FSM now.
func (c *Coordinator) Snapshot() error { return c.raft.Snapshot().Error() }

// FSM is this node's state machine.
func (c *Coordinator) FSM() *FSM { return c.fsm }

// IsLeader reports whether this node is the current raft leader.
func (c *Coordinator) IsLeader() bool { return c.raft.State() == raft.Leader }

// LeaderAddr returns the current leader's raft address and id ("","" if unknown).
func (c *Coordinator) LeaderAddr() (addr string, id string) {
	a, i := c.raft.LeaderWithID()
	return string(a), string(i)
}

// RegisterPeer adds a peer as a voting member. Only the leader can do this; on a
// follower it returns raft.ErrNotLeader. It is idempotent and enforces the
// configured ClusterSize (peers beyond N are refused), implementing the
// "first N hosts to register" bootstrap.
func (c *Coordinator) RegisterPeer(id, addr string) error {
	if !c.IsLeader() {
		return raft.ErrNotLeader
	}
	// The raft configuration, not this leader's memory, says who is a member: it survives a
	// leader change. A known id keeps its address.
	if have, known := c.serverAddr(id); known {
		if have != addr {
			return fmt.Errorf("consistent: member %s is registered at %s; refusing to move it to %s", id, have, addr)
		}
		return nil
	}
	c.mu.Lock()
	if _, known := c.members[raft.ServerID(id)]; known {
		c.mu.Unlock()
		return nil // already a member
	}
	if c.cfg.ClusterSize > 0 && len(c.members) >= c.cfg.ClusterSize {
		c.mu.Unlock()
		return fmt.Errorf("consistent: cluster is full (%d members); refusing %s", c.cfg.ClusterSize, id)
	}
	c.mu.Unlock()

	fut := c.raft.AddVoter(raft.ServerID(id), raft.ServerAddress(addr), 0, c.timeout)
	if err := fut.Error(); err != nil {
		return fmt.Errorf("consistent: adding voter %s: %w", id, err)
	}
	c.mu.Lock()
	c.members[raft.ServerID(id)] = raft.ServerAddress(addr)
	n := len(c.members)
	c.mu.Unlock()
	c.log.Info("consistent: added raft voter", "id", id, "addr", addr, "members", n, "cluster_size", c.cfg.ClusterSize)
	return nil
}

// confirmPeer asks ConfirmPeer about a registration that would add a voter. One that RegisterPeer
// answers without adding -- not the leader, a known id, a full cluster -- is left to it.
func (c *Coordinator) confirmPeer(id, addr string) error {
	if c.cfg.ConfirmPeer == nil || id == "" || addr == "" || !c.IsLeader() {
		return nil
	}
	if _, known := c.serverAddr(id); known {
		return nil
	}
	c.mu.Lock()
	full := c.cfg.ClusterSize > 0 && len(c.members) >= c.cfg.ClusterSize
	c.mu.Unlock()
	if full {
		return nil
	}
	return c.cfg.ConfirmPeer(id, addr)
}

// Members returns the currently registered member ids (for status/queries).
func (c *Coordinator) Members() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.members))
	for id := range c.members {
		out = append(out, string(id))
	}
	return out
}

// WaitForLeader blocks until a leader is elected or timeout elapses.
func (c *Coordinator) WaitForLeader(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if addr, _ := c.LeaderAddr(); addr != "" {
			return addr, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return "", fmt.Errorf("consistent: no leader elected within %s", timeout)
}

// Close shuts the raft node and transport down.
func (c *Coordinator) Close() error {
	fut := c.raft.Shutdown()
	err := fut.Error()
	if cerr := c.trans.Close(); cerr != nil && err == nil {
		err = cerr
	}
	if lerr := c.layer.Close(); lerr != nil && err == nil {
		err = lerr
	}
	if c.store != nil {
		if serr := c.store.Close(); serr != nil && err == nil {
			err = serr
		}
	}
	return err
}
