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

	OpLeader   = "leader"
	OpRegister = "register"
	OpApply    = "apply"
)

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
	return ad
}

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

// HandleControl processes one control request and returns the response ad. It
// never returns an error to the transport layer: failures are encoded in the
// response (Result=false, ErrorString, or Redirect).
func (c *Coordinator) HandleControl(req *classad.ClassAd) *classad.ClassAd {
	return c.HandleControlAs(req, c.cfg.TableWritable)
}

// HandleControlAs is HandleControl for one client connection: tableWritable, in place of
// CoordinatorConfig.TableWritable, decides which tables an "apply" batch from that client may
// write (the connection's dbrpc ServeOptions.TableWritable). Nil admits every table.
func (c *Coordinator) HandleControlAs(req *classad.ClassAd, tableWritable func(table string) bool) *classad.ClassAd {
	resp := classad.New()
	op := attrString(req, AttrControlOp)
	switch op {
	case OpLeader:
		addr, id := c.LeaderAddr()
		resp.InsertAttrBool(AttrResult, addr != "")
		resp.InsertAttrString(AttrLeaderAddr, addr)
		resp.InsertAttrString(AttrLeaderID, id)
	case OpRegister:
		c.handleRegister(req, resp)
	case OpApply:
		c.handleApply(req, resp, tableWritable)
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

func (c *Coordinator) handleApply(req, resp *classad.ClassAd, tableWritable func(string) bool) {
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
