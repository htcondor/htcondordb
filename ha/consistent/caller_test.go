package consistent

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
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

// TestRegisterAfterFinalizationNeedsSupport: while the leader is finalizing, and once the cluster
// has finalized table ACLs, a member that does not state support for them is refused.
func TestRegisterAfterFinalizationNeedsSupport(t *testing.T) {
	c := finalizingNode(t)
	member := ControlCaller{Member: true, Addr: "192.0.2.6:4000"}
	old := func(id, addr string) *classad.ClassAd {
		req := BuildRegisterRequest(id, addr)
		req.Delete(AttrTableACL)
		return req
	}
	c.StartFinalizing()
	if resp := c.HandleControlGated(old("n2", "192.0.2.6:9618"), member, nil, nil); resultOK(resp) || hasVoter(c, "n2") {
		t.Fatal("a member without table-ACL support joined a finalizing cluster")
	}
	c.SetFinalizing(false)
	if err := c.Finalize("cafecafecafecafecafecafecafecafe"); err != nil {
		t.Fatal(err)
	}
	if resp := c.HandleControlGated(old("n2", "192.0.2.6:9618"), member, nil, nil); resultOK(resp) || hasVoter(c, "n2") {
		t.Fatal("a member without table-ACL support joined a finalized cluster")
	}
	if resp := c.HandleControlGated(BuildRegisterRequest("n3", "192.0.2.7:9618"), member, nil, nil); !resultOK(resp) {
		t.Fatalf("a member with support was refused: %s", attrString(resp, AttrErrorString))
	}
}

// TestACLStateNeedsMember: the table-ACL state request is answered only for a member, and only
// with its version.
func TestACLStateNeedsMember(t *testing.T) {
	c := oneNode(t)
	asked := 0
	c.cfg.ACLState = func() int { asked++; return TableACLVersion }
	if resp := c.HandleControlGated(BuildACLStateRequest(), ControlCaller{Addr: "192.0.2.5:1"}, nil, nil); resultOK(resp) || asked != 0 {
		t.Fatal("a connection that is not a member was answered")
	}
	resp := c.HandleControlGated(BuildACLStateRequest(), ControlCaller{Member: true, Addr: "192.0.2.5:1"}, nil, nil)
	v, err := ParseACLState(resp)
	if err != nil || v.Version != TableACLVersion || asked != 1 {
		t.Fatalf("answer %+v, %v", v, err)
	}
}

// finalizingNode is oneNode with a table-ACL table to finalize.
func finalizingNode(t *testing.T) *Coordinator {
	t.Helper()
	c, _ := finalizeNodeAt(t, t.TempDir(), nil)
	return c
}

// finalizeNodeAt starts a one-node cluster in dataDir whose ACL table is "acls", telling told of
// a finalization.
func finalizeNodeAt(t *testing.T, dataDir string, told *string) (*Coordinator, *db.Catalog) {
	t.Helper()
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	c, err := NewCoordinator(CoordinatorConfig{
		NodeID: "n1", Advertise: "127.0.0.1:1", Catalog: cat, Dial: noPeers,
		DataDir: dataDir, Bootstrap: true, Timeout: 5 * time.Second,
		FinalizeTable: "acls", FinalizeKey: "meta",
		FinalizeMeta: func(n string) *classad.ClassAd {
			ad := classad.New()
			ad.InsertAttrString("Nonce", n)
			return ad
		},
		OnFinalize: func(n string) {
			if told != nil {
				*told = n
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	return c, cat
}

// TestFinalizeEntry: the Finalize entry empties the ACL table, writes its meta row, records the
// finalization in the FSM -- once: a second entry changes nothing -- and tells this node. Only an
// ACL batch writes the ACL table afterwards; a DBControl batch can carry neither.
func TestFinalizeEntry(t *testing.T) {
	var told string
	c, cat := finalizeNodeAt(t, t.TempDir(), &told)
	if err := c.Apply(NewBatch().NewClassAdIn("acls", "t:x", "A = 1")); err != nil {
		t.Fatal(err)
	}
	if err := c.Finalize("n1nonce"); err != nil {
		t.Fatal(err)
	}
	d, _ := cat.Table("acls")
	if keys := d.Keys(); len(keys) != 1 || keys[0] != "meta" || told != "n1nonce" {
		t.Fatalf("after finalize: keys %v, told %q", keys, told)
	}
	if r, ok := c.FinalRecord(); !ok || r.Nonce != "n1nonce" || r.Index == 0 {
		t.Fatalf("FSM record %+v, %v", r, ok)
	}
	acl := NewBatch().NewClassAdIn("acls", "t:y", "A = 2")
	acl.ACL = true
	if err := c.Apply(acl); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(NewBatch().NewClassAdIn("acls", "t:z", "A = 3")); err != nil {
		t.Fatal(err)
	}
	if err := c.Finalize("secondnonce"); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.LookupClassAd("t:y"); !ok {
		t.Error("a second Finalize entry emptied the table")
	}
	if _, ok := d.LookupClassAd("t:z"); ok {
		t.Error("a batch that is not an ACL batch wrote the ACL table")
	}
	if r, _ := c.FinalRecord(); r.Nonce != "n1nonce" || told != "n1nonce" {
		t.Errorf("a second Finalize entry replaced the record: %+v, told %q", r, told)
	}
	for _, b := range []*Batch{{Finalize: "forged"}, acl} {
		req, err := BuildApplyRequest(b)
		if err != nil {
			t.Fatal(err)
		}
		if resp := c.HandleControlGated(req, ControlCaller{Member: true}, nil, nil); resultOK(resp) {
			t.Fatalf("a DBControl batch %+v was applied", b)
		}
	}
}

// TestFinalRecordInSnapshotAndFile: the FSM's finalization record travels in its snapshots and is
// read back from its file when the node restarts; a snapshot without one clears it.
func TestFinalRecordInSnapshotAndFile(t *testing.T) {
	dir := t.TempDir()
	c, _ := finalizeNodeAt(t, dir, nil)
	if err := c.Finalize("snapnonce"); err != nil {
		t.Fatal(err)
	}
	snap, err := c.FSM().Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &bufSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()

	// A restarted node reads its record from its file.
	cat2, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat2.Close() }()
	f, err := newFSMFor(CoordinatorConfig{Catalog: cat2, DataDir: dir}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if r, ok := f.FinalRecord(); !ok || r.Nonce != "snapnonce" {
		t.Fatalf("restarted FSM record %+v, %v", r, ok)
	}
	// Another node restores the snapshot and takes the record with it.
	f2, err := newFSMFor(CoordinatorConfig{Catalog: cat2, DataDir: t.TempDir()}, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	if err := f2.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if r, ok := f2.FinalRecord(); !ok || r.Nonce != "snapnonce" {
		t.Fatalf("restored FSM record %+v, %v", r, ok)
	}
	// A snapshot without one (taken before finalization) clears it.
	var plain bytes.Buffer
	if err := cat2.Snapshot(&plain); err != nil {
		t.Fatal(err)
	}
	if err := f2.Restore(io.NopCloser(&plain)); err != nil {
		t.Fatal(err)
	}
	if _, ok := f2.FinalRecord(); ok {
		t.Error("a snapshot without a record left one")
	}
}

// bufSink is a raft.SnapshotSink over a buffer.
type bufSink struct{ bytes.Buffer }

func (b *bufSink) ID() string    { return "test" }
func (b *bufSink) Cancel() error { return nil }
func (b *bufSink) Close() error  { return nil }

func resultOK(resp interface {
	EvaluateAttrBool(string) (bool, bool)
}) bool {
	ok, _ := resp.EvaluateAttrBool(AttrResult)
	return ok
}

// TestRegisterOrderedWithStartFinalizing: a registration that passed its table-ACL check before the
// leader marked itself finalizing is finished before the leader takes the voter set it asks, so a
// member without table-ACL support cannot join between the two unasked.
func TestRegisterOrderedWithStartFinalizing(t *testing.T) {
	c := finalizingNode(t)
	checked, release := make(chan struct{}), make(chan struct{})
	c.registerChecked = func() {
		close(checked)
		<-release
	}
	req := BuildRegisterRequest("n2", "192.0.2.6:9618")
	req.Delete(AttrTableACL)
	registered := make(chan *classad.ClassAd, 1)
	go func() {
		registered <- c.HandleControlGated(req, ControlCaller{Member: true, Addr: "192.0.2.6:4000"}, nil, nil)
	}()
	<-checked
	voters := make(chan map[string]string, 1)
	go func() { voters <- c.StartFinalizing() }()
	var asked map[string]string
	select {
	case asked = <-voters:
		// Taken while the registration was between its check and adding the voter.
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if resp := <-registered; !resultOK(resp) {
		t.Fatalf("registration: %s", attrString(resp, AttrErrorString))
	}
	if asked == nil {
		asked = <-voters
	}
	if _, ok := asked["n2"]; !ok {
		t.Errorf("finalization would ask %v, without the voter a registration was adding", asked)
	}
}
