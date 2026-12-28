package consistent

import (
	"errors"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
)

// TestFollowerRedirectsBeforeJudging: a batch gate reads the node's own store, so a node that does
// not lead redirects the batch without asking it; the leader does ask.
func TestFollowerRedirectsBeforeJudging(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	follower, err := NewCoordinator(CoordinatorConfig{ // never bootstrapped, so it cannot lead
		NodeID: "n2", Advertise: "127.0.0.1:2", Catalog: cat, Dial: noPeers, DataDir: t.TempDir(), Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = follower.Close() })
	req, err := BuildApplyRequest(NewBatch().NewClassAd("1", "A = 1"))
	if err != nil {
		t.Fatal(err)
	}
	asked := 0
	refuse := func(*Batch) error { asked++; return errors.New("refused") }

	resp := follower.HandleControlGated(req, ControlCaller{}, nil, refuse)
	if redirect, _ := resp.EvaluateAttrBool(AttrRedirect); !redirect || asked != 0 {
		t.Errorf("follower: redirect = %v, gate asked %d times; want a redirect and no question", redirect, asked)
	}
	leader := oneNode(t)
	for range 2 {
		resp = leader.HandleControlGated(req, ControlCaller{}, nil, refuse)
		if redirect, _ := resp.EvaluateAttrBool(AttrRedirect); redirect || resultOK(resp) {
			t.Errorf("leader: redirect = %v, ok = %v; want the gate's refusal", redirect, resultOK(resp))
		}
	}
	if asked != 2 {
		t.Errorf("leader: gate asked %d times, want 2", asked)
	}
	if got, want := leader.judgedTerm.Load(), leader.raft.CurrentTerm(); got != want {
		t.Errorf("the leader judged without a Barrier in its term: %d, want %d", got, want)
	}
}
