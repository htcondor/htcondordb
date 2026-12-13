package consistent

import (
	"errors"
	"fmt"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/hashicorp/raft"
)

// The consistent-mode control protocol is a single ClassAd request/response
// exchange (matching the daemon convention of ClassAd-in/ClassAd-out commands).
// It carries three operations, selected by the ControlOp attribute:
//
//   - "leader":   discover the current leader (for client redirect).
//   - "register": a DAEMON peer asks the leader to admit it as a raft voter
//     (the "first N hosts" bootstrap).
//   - "apply":    submit an encoded write Batch for quorum commit.
//
// Every response carries Result (bool). A write/register sent to a non-leader
// sets Redirect=true and LeaderAddress so the client retries against the leader.
const (
	AttrControlOp   = "ControlOp"
	AttrResult      = "Result"
	AttrErrorString = "ErrorString"
	AttrRedirect    = "Redirect"
	AttrLeaderAddr  = "LeaderAddress"
	AttrLeaderID    = "LeaderID"
	AttrPeerID      = "PeerID"
	AttrPeerAddress = "PeerAddress"
	AttrBatch       = "Batch" // JSON-encoded Batch, as a string
	// AttrTableACL, on a register or announce request, is the version of the table-ACL protocol
	// the member enforces (absent: none, an older build).
	AttrTableACL = "TableACL"
	// AttrTableACLKeyID, on an announce request, names the table-ACL key the member holds.
	AttrTableACLKeyID = "TableACLKeyID"

	OpLeader   = "leader"
	OpRegister = "register"
	OpApply    = "apply"
	// OpAnnounce: a member tells the leader what it supports (AttrTableACL). Members repeat it,
	// so a new leader learns it again.
	OpAnnounce = "announce"
)

// BuildAnnounceRequest builds a member's announcement of the table-ACL version it enforces and
// the id of the table-ACL key it holds.
func BuildAnnounceRequest(id string, tableACL int, keyID string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(AttrControlOp, OpAnnounce)
	ad.InsertAttrString(AttrPeerID, id)
	ad.InsertAttr(AttrTableACL, int64(tableACL))
	ad.InsertAttrString(AttrTableACLKeyID, keyID)
	return ad
}

// BuildLeaderRequest builds a leader-discovery request.
func BuildLeaderRequest() *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(AttrControlOp, OpLeader)
	return ad
}

// BuildRegisterRequest builds a peer-registration request.
func BuildRegisterRequest(id, addr string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(AttrControlOp, OpRegister)
	ad.InsertAttrString(AttrPeerID, id)
	ad.InsertAttrString(AttrPeerAddress, addr)
	ad.InsertAttr(AttrTableACL, int64(TableACLVersion))
	return ad
}

// TableACLVersion is the table-ACL version this build enforces, as members announce it.
const TableACLVersion = 1

// BuildApplyRequest builds a write-batch submission request.
func BuildApplyRequest(b *Batch) (*classad.ClassAd, error) {
	data, err := b.Encode()
	if err != nil {
		return nil, err
	}
	ad := classad.New()
	ad.InsertAttrString(AttrControlOp, OpApply)
	ad.InsertAttrString(AttrBatch, string(data))
	return ad, nil
}

// ControlCaller is who sent a control request.
type ControlCaller struct {
	// Local is a request this node makes of itself, over no connection.
	Local bool
	// Daemon is a connection authenticated at DAEMON level.
	Daemon bool
	// Addr is the connection's remote "host:port".
	Addr string
}

// LocalCaller is this node asking itself.
var LocalCaller = ControlCaller{Local: true}

// trusted reports whether the caller may change the cluster: this node, or a DAEMON peer.
func (cc ControlCaller) trusted() bool { return cc.Local || cc.Daemon }

// HandleControl processes one control request this node makes of itself and returns the
// response ad. It never returns an error to the transport layer: failures are encoded in the
// response (Result=false, ErrorString, or Redirect).
func (c *Coordinator) HandleControl(req *classad.ClassAd) *classad.ClassAd {
	return c.HandleControlAs(req, c.cfg.TableWritable)
}

// HandleControlAs is HandleControl with tableWritable, in place of
// CoordinatorConfig.TableWritable, deciding which tables an "apply" batch may write. Nil admits
// every table.
func (c *Coordinator) HandleControlAs(req *classad.ClassAd, tableWritable func(table string) bool) *classad.ClassAd {
	return c.HandleControlGated(req, LocalCaller, tableWritable, nil)
}

// HandleControlGated handles a request from caller. tableWritable decides which tables an
// "apply" batch may write (the connection's dbrpc ServeOptions.TableWritable; nil admits every
// table), and batchGate, when non-nil, is asked about the batch after it: an error refuses the
// whole batch with its text. It is how the table privileges (INSERT, UPDATE, DELETE) reach this
// path. Registering a voter takes a DAEMON caller.
func (c *Coordinator) HandleControlGated(req *classad.ClassAd, caller ControlCaller, tableWritable func(table string) bool, batchGate func(*Batch) error) *classad.ClassAd {
	resp := classad.New()
	op := attrString(req, AttrControlOp)
	switch op {
	case OpLeader:
		addr, id := c.LeaderAddr()
		resp.InsertAttrBool(AttrResult, addr != "")
		resp.InsertAttrString(AttrLeaderAddr, addr)
		resp.InsertAttrString(AttrLeaderID, id)
	case OpRegister:
		if !caller.trusted() {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, "register needs DAEMON: only a daemon of the pool joins the cluster")
			return resp
		}
		c.noteTableACL(req)
		c.handleRegister(req, resp)
	case OpAnnounce:
		c.noteTableACL(req)
		if c.cfg.AnnounceReply != nil && c.IsLeader() {
			c.cfg.AnnounceReply(resp)
		}
		resp.InsertAttrBool(AttrResult, true)
	case OpApply:
		c.handleApply(req, resp, tableWritable, batchGate)
	default:
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, "unknown ControlOp: "+op)
	}
	return resp
}

func (c *Coordinator) handleRegister(req, resp *classad.ClassAd) {
	id := attrString(req, AttrPeerID)
	addr := attrString(req, AttrPeerAddress)
	if id == "" || addr == "" {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, "register requires PeerID and PeerAddress")
		return
	}
	err := c.RegisterPeer(id, addr)
	if c.encodeRedirect(err, resp) {
		return
	}
	if err != nil {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, err.Error())
		return
	}
	resp.InsertAttrBool(AttrResult, true)
}

// noteTableACL records the table-ACL version a register or announce request states.
func (c *Coordinator) noteTableACL(req *classad.ClassAd) {
	id := attrString(req, AttrPeerID)
	if id == "" {
		return
	}
	v, ok := req.EvaluateAttrInt(AttrTableACL)
	if !ok {
		return
	}
	keyID, _ := req.EvaluateAttrString(AttrTableACLKeyID)
	c.mu.Lock()
	c.aclMembers[id] = MemberACL{Version: int(v), KeyID: keyID}
	c.mu.Unlock()
}

func (c *Coordinator) handleApply(req, resp *classad.ClassAd, tableWritable func(string) bool, batchGate func(*Batch) error) {
	batchStr := attrString(req, AttrBatch)
	b, err := DecodeBatch([]byte(batchStr))
	if err != nil {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, err.Error())
		return
	}
	// A wire record reaches the log only through the daemon's propose hook, after the dbrpc server
	// has decoded and checked it. One sent here would be applied unchecked, and by a member that
	// predates Op.Wire not at all.
	for _, op := range b.Ops {
		if len(op.Wire) > 0 {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, fmt.Sprintf("op on key %q carries a wire record; a DBControl batch carries ads as old-ClassAd text only; batch not applied", op.Key))
			return
		}
	}
	if t, ok := c.firstReadOnlyTable(b, tableWritable); ok {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, fmt.Sprintf("read-only table %q: it has an owner (a writer inside the daemon, "+
			"or the identities HTCONDORDB_TABLE_<NAME>_OWNER names) and this client may not modify it; batch not applied", t))
		return
	}
	if batchGate != nil {
		if gerr := batchGate(b); gerr != nil {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, gerr.Error()+"; batch not applied")
			return
		}
	}
	err = c.Apply(b)
	if c.encodeRedirect(err, resp) {
		return
	}
	if err != nil {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, err.Error())
		return
	}
	resp.InsertAttrBool(AttrResult, true)
}

// firstReadOnlyTable returns the first table b writes that tableWritable refuses.
func (c *Coordinator) firstReadOnlyTable(b *Batch, tableWritable func(string) bool) (string, bool) {
	if tableWritable == nil {
		return "", false
	}
	for _, op := range b.Ops {
		t := op.Table
		if t == "" {
			t = c.cfg.DefaultTable
		}
		if !tableWritable(t) {
			return t, true
		}
	}
	return "", false
}

// encodeRedirect, when err is ErrNotLeader, fills the response with a redirect to
// the current leader and returns true (the caller then returns).
func (c *Coordinator) encodeRedirect(err error, resp *classad.ClassAd) bool {
	if !errors.Is(err, raft.ErrNotLeader) {
		return false
	}
	addr, id := c.LeaderAddr()
	resp.InsertAttrBool(AttrResult, false)
	resp.InsertAttrBool(AttrRedirect, true)
	resp.InsertAttrString(AttrLeaderAddr, addr)
	resp.InsertAttrString(AttrLeaderID, id)
	return true
}

func attrString(ad *classad.ClassAd, name string) string {
	v := ad.EvaluateAttr(name)
	if v.IsString() {
		s, _ := v.StringValue()
		return s
	}
	return ""
}
