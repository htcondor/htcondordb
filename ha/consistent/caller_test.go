package consistent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/hashicorp/raft"
	"github.com/htcondor/cedar/stream"
)

func noPeers(context.Context, string, time.Duration) (*stream.Stream, error) {
	return nil, errors.New("no peers")
}

// oneNode is a bootstrapped single-voter cluster that leads.
func oneNode(t *testing.T) *Coordinator {
	t.Helper()
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	c, err := NewCoordinator(CoordinatorConfig{
		NodeID: "n1", Advertise: "127.0.0.1:1", Catalog: cat, Dial: noPeers,
		DataDir: t.TempDir(), Bootstrap: true, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	return c
}

func hasVoter(c *Coordinator, id string) bool {
	for _, v := range c.Voters() {
		if v == id {
			return true
		}
	}
	return false
}

// TestRegisterNeedsMember: a register request from a connection that is not one of the
// cluster's HTCondorDB daemons adds no voter.
func TestRegisterNeedsMember(t *testing.T) {
	c := oneNode(t)
	other := ControlCaller{Addr: "192.0.2.5:4000"}
	resp := c.HandleControlGated(BuildRegisterRequest("intruder", "192.0.2.5:9618"), other, nil, nil)
	if resultOK(resp) {
		t.Fatal("a connection that is not a member registered a voter")
	}
	if hasVoter(c, "intruder") {
		t.Fatal("the voter was added")
	}
	member := ControlCaller{Member: true, Addr: "192.0.2.6:4000"}
	resp = c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), member, nil, nil)
	if !resultOK(resp) {
		t.Fatalf("a member was refused: %s", attrString(resp, AttrErrorString))
	}
	if !hasVoter(c, "n2") {
		t.Fatal("the member's registration added no voter")
	}
}

// TestRegisterKeepsAddress: registering an existing voter at another address is refused, and its
// address is unchanged; registering it at its own address is a no-op.
func TestRegisterKeepsAddress(t *testing.T) {
	c := oneNode(t)
	member := ControlCaller{Member: true, Addr: "192.0.2.6:4000"}
	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), member, nil, nil); !resultOK(resp) {
		t.Fatalf("register: %s", attrString(resp, AttrErrorString))
	}
	c.mu.Lock()
	c.members = map[raft.ServerID]raft.ServerAddress{} // as after a leader change
	c.mu.Unlock()
	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "203.0.113.9:9618"), member, nil, nil); resultOK(resp) {
		t.Error("a voter was moved to another address")
	}
	if addr := c.VoterAddrs()["n2"]; addr != "192.0.2.6:9618" {
		t.Errorf("n2 is at %q", addr)
	}
	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), member, nil, nil); !resultOK(resp) {
		t.Errorf("re-registering at the same address: %s", attrString(resp, AttrErrorString))
	}
}

// TestRegisterAfterFinalizationNeedsSupport: once the cluster has finalized table ACLs, a member
// that does not state support for them is refused.
func TestRegisterAfterFinalizationNeedsSupport(t *testing.T) {
	c := oneNode(t)
	c.cfg.Finalized = func() bool { return true }
	member := ControlCaller{Member: true, Addr: "192.0.2.6:4000"}
	old := BuildRegisterRequest("n2", "192.0.2.6:9618")
	old.Delete(AttrTableACL)
	if resp := c.HandleControlGated(old, member, nil, nil); resultOK(resp) || hasVoter(c, "n2") {
		t.Fatal("a member without table-ACL support joined a finalized cluster")
	}
	if resp := c.HandleControlGated(BuildRegisterRequest("n3", "192.0.2.7:9618"), member, nil, nil); !resultOK(resp) {
		t.Fatalf("a member with support was refused: %s", attrString(resp, AttrErrorString))
	}
}

// TestACLStateNeedsMember: the table-ACL state request is answered only for a member, and
// passes on the leader's confirmation.
func TestACLStateNeedsMember(t *testing.T) {
	c := oneNode(t)
	var confirmed string
	c.cfg.ACLState = func(confirm string) (int, string) { confirmed = confirm; return TableACLVersion, "n0" }
	if resp := c.HandleControlGated(BuildACLStateRequest("abc"), ControlCaller{Addr: "192.0.2.5:1"}, nil, nil); resultOK(resp) || confirmed != "" {
		t.Fatal("a connection that is not a member was answered")
	}
	resp := c.HandleControlGated(BuildACLStateRequest("abc"), ControlCaller{Member: true, Addr: "192.0.2.5:1"}, nil, nil)
	v, err := ParseACLState(resp)
	if err != nil || v.Version != TableACLVersion || v.Finalized != "n0" || confirmed != "abc" {
		t.Fatalf("answer %+v, %v; confirmed %q", v, err, confirmed)
	}
}

// TestFinalizeEntry: the Finalize entry empties the finalize table, writes its meta row and tells
// this node; a DBControl batch cannot carry one.
func TestFinalizeEntry(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	var told string
	c, err := NewCoordinator(CoordinatorConfig{
		NodeID: "n1", Advertise: "127.0.0.1:1", Catalog: cat, Dial: noPeers,
		DataDir: t.TempDir(), Bootstrap: true, Timeout: 5 * time.Second,
		FinalizeTable: "acls", FinalizeKey: "meta",
		FinalizeMeta: func(n string) *classad.ClassAd {
			ad := classad.New()
			ad.InsertAttrString("Nonce", n)
			return ad
		},
		OnFinalize: func(n string) { told = n },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(NewBatch().NewClassAdIn("acls", "t:x", "A = 1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Finalize("n1nonce"); err != nil {
		t.Fatal(err)
	}
	d, _ := cat.Table("acls")
	keys := d.Keys()
	if len(keys) != 1 || keys[0] != "meta" || told != "n1nonce" {
		t.Fatalf("after finalize: keys %v, told %q", keys, told)
	}
	req, err := BuildApplyRequest(&Batch{Finalize: "forged"})
	if err != nil {
		t.Fatal(err)
	}
	if resp := c.HandleControlGated(req, ControlCaller{Member: true}, nil, nil); resultOK(resp) {
		t.Fatal("a DBControl batch finalized")
	}
}

func resultOK(resp interface {
	EvaluateAttrBool(string) (bool, bool)
}) bool {
	ok, _ := resp.EvaluateAttrBool(AttrResult)
	return ok
}
