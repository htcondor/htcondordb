package consistent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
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

// TestRegisterNeedsDaemon: a register request from a connection below DAEMON adds no voter.
func TestRegisterNeedsDaemon(t *testing.T) {
	c := oneNode(t)
	writer := ControlCaller{Addr: "192.0.2.5:4000"}
	resp := c.HandleControlGated(BuildRegisterRequest("intruder", "192.0.2.5:9618"), writer, nil, nil)
	if ok, _ := resp.EvaluateAttrBool(AttrResult); ok {
		t.Fatal("a WRITE connection registered a voter")
	}
	if hasVoter(c, "intruder") {
		t.Fatal("the voter was added")
	}
	daemon := ControlCaller{Daemon: true, Addr: "192.0.2.6:4000"}
	resp = c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), daemon, nil, nil)
	if ok, _ := resp.EvaluateAttrBool(AttrResult); !ok {
		t.Fatalf("a DAEMON connection was refused: %s", attrString(resp, AttrErrorString))
	}
	if !hasVoter(c, "n2") {
		t.Fatal("the DAEMON registration added no voter")
	}
}

// TestAnnounceBoundToPeer: an announcement is recorded only from this node itself or from a
// DAEMON connection on the host of the voter it names; a WRITE connection, another host, and an
// id that is no voter are refused and change nothing.
func TestAnnounceBoundToPeer(t *testing.T) {
	c := oneNode(t)
	daemon := func(addr string) ControlCaller { return ControlCaller{Daemon: true, Addr: addr} }
	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "<192.0.2.6:9618?alias=n2.example>"), daemon("192.0.2.6:4000"), nil, nil); !resultOK(resp) {
		t.Fatalf("register: %s", attrString(resp, AttrErrorString))
	}
	refused := []struct {
		name   string
		id     string
		caller ControlCaller
	}{
		{"a WRITE connection", "n2", ControlCaller{Addr: "192.0.2.6:4000"}},
		{"another host", "n2", daemon("192.0.2.99:4000")},
		{"an id that is no voter", "n9", daemon("192.0.2.6:4000")},
	}
	for _, r := range refused {
		resp := c.HandleControlGated(BuildAnnounceRequest(r.id, TableACLVersion, "k1"), r.caller, nil, nil)
		if resultOK(resp) {
			t.Errorf("announcement from %s accepted", r.name)
		}
		if m, ok := c.AnnouncedTableACL(r.id); ok && m.KeyID == "k1" {
			t.Errorf("announcement from %s recorded: %+v", r.name, m)
		}
	}
	resp := c.HandleControlGated(BuildAnnounceRequest("n2", TableACLVersion, "k1"), daemon("192.0.2.6:5555"), nil, nil)
	if !resultOK(resp) {
		t.Fatalf("announcement from the member's own host refused: %s", attrString(resp, AttrErrorString))
	}
	if m, ok := c.AnnouncedTableACL("n2"); !ok || m.KeyID != "k1" || m.Version != TableACLVersion {
		t.Errorf("recorded %+v, %v", m, ok)
	}
	if !resultOK(c.HandleControl(BuildAnnounceRequest("n1", TableACLVersion, "k1"))) {
		t.Error("this node's own announcement refused")
	}
}

func resultOK(resp interface {
	EvaluateAttrBool(string) (bool, bool)
}) bool {
	ok, _ := resp.EvaluateAttrBool(AttrResult)
	return ok
}
