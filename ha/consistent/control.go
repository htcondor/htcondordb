package consistent

import (
	"errors"
	"fmt"
	"strings"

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
	// AttrTableACL is the version of the table-ACL protocol a member supports: on a register
	// request (absent: an older build), and in a member's answer to OpACLState.
	AttrTableACL = "TableACL"

	OpLeader   = "leader"
	OpRegister = "register"
	OpApply    = "apply"
	// OpACLState: the raft leader asks a member, at the member's registered address, which
	// table-ACL version it supports. Only from an HA member. It changes nothing on the member.
	OpACLState = "aclstate"
)

// unknownControlOp opens the refusal of an operation this build, or an older one, does not know.
const unknownControlOp = "unknown ControlOp: "

// BuildACLStateRequest builds the leader's table-ACL state request to a member.
func BuildACLStateRequest() *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString(AttrControlOp, OpACLState)
	return ad
}

// finalizedOrFinalizing reports whether the cluster has finalized table ACLs, or this leader is
// about to propose it. Every committed entry is applied first (a Barrier), so a Finalize entry an
// earlier leader proposed counts as soon as this one leads.
func (c *Coordinator) finalizedOrFinalizing() bool {
	if c.finalizing.Load() {
		return true
	}
	if _, ok := c.FinalRecord(); ok {
		return true
	}
	if err := c.Barrier(); err != nil {
		return true // cannot tell: refuse
	}
	_, ok := c.FinalRecord()
	return ok
}

// VoterACL is a member's answer to OpACLState.
type VoterACL struct {
	Version int
}

// ParseACLState reads a member's answer to OpACLState.
func ParseACLState(resp *classad.ClassAd) (VoterACL, error) {
	if ok, _ := resp.EvaluateAttrBool(AttrResult); !ok {
		return VoterACL{}, errors.New(attrString(resp, AttrErrorString))
	}
	v, _ := resp.EvaluateAttrInt(AttrTableACL)
	return VoterACL{Version: int(v)}, nil
}

// TakenAsMember reads the answer to an OpACLState request as whether the node that gave it takes the
// asker as a member of its cluster. A build that does not know the request holds nobody to a list.
func TakenAsMember(resp *classad.ClassAd) error {
	if ok, _ := resp.EvaluateAttrBool(AttrResult); ok {
		return nil
	}
	msg := attrString(resp, AttrErrorString)
	if strings.HasPrefix(msg, unknownControlOp) {
		return nil
	}
	return errors.New(msg)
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
//
// 2 adds row-level security: a member below it does not apply policies to the reads it serves.
const TableACLVersion = 2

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
	// Member is a connection authenticated as one of the cluster's HTCondorDB daemons (the
	// daemon decides: HTCONDORDB_HA_MEMBERS).
	Member bool
	// Addr is the connection's remote "host:port".
	Addr string
}

// LocalCaller is this node asking itself.
var LocalCaller = ControlCaller{Local: true}

// trusted reports whether the caller may change the cluster: this node, or a member.
func (cc ControlCaller) trusted() bool { return cc.Local || cc.Member }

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
// path. Registering a voter, and the table-ACL state request, take a member.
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
			resp.InsertAttrString(AttrErrorString, "register is refused: only an HTCondorDB member of this cluster joins it")
			return resp
		}
		// Before taking membership: it asks the peer over the network.
		if err := c.confirmPeer(attrString(req, AttrPeerID), attrString(req, AttrPeerAddress)); err != nil {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, "register is refused: "+err.Error())
			return resp
		}
		c.membership.Lock()
		defer c.membership.Unlock()
		if v, _ := req.EvaluateAttrInt(AttrTableACL); v < TableACLVersion && c.finalizedOrFinalizing() {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, "register is refused: this cluster has finalized table ACLs, or "+
				"is finalizing them, and a member must support them; upgrade it first")
			return resp
		}
		if c.registerChecked != nil {
			c.registerChecked()
		}
		c.handleRegister(req, resp)
	case OpACLState:
		if !caller.trusted() || c.cfg.ACLState == nil {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, "aclstate is refused: only an HTCondorDB member of this cluster asks")
			return resp
		}
		resp.InsertAttrBool(AttrResult, true)
		resp.InsertAttr(AttrTableACL, int64(c.cfg.ACLState()))
	case OpApply:
		c.handleApply(req, resp, tableWritable, batchGate)
	default:
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, unknownControlOp+op)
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

func (c *Coordinator) handleApply(req, resp *classad.ClassAd, tableWritable func(string) bool, batchGate func(*Batch) error) {
	batchStr := attrString(req, AttrBatch)
	b, err := DecodeBatch([]byte(batchStr))
	if err != nil {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, err.Error())
		return
	}
	if b.Finalize != "" || b.ACL {
		resp.InsertAttrBool(AttrResult, false)
		resp.InsertAttrString(AttrErrorString, "a DBControl batch can neither finalize table ACLs nor write them; batch not applied")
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
		// The gate reads this node's store, so only a leader whose store is current may ask it:
		// a follower's can be behind, and would refuse what the leader admits.
		rerr := c.readyToJudge()
		if c.encodeRedirect(rerr, resp) {
			return
		}
		if rerr != nil {
			resp.InsertAttrBool(AttrResult, false)
			resp.InsertAttrString(AttrErrorString, rerr.Error())
			return
		}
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
