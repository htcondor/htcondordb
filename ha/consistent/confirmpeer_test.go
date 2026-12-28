package consistent

import (
	"errors"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
)

// TestRegisterConfirmsPeer: a peer that does not take the leader as a member would, as a voter,
// refuse its connections and still count towards the quorum, so it is not added.
func TestRegisterConfirmsPeer(t *testing.T) {
	c := oneNode(t)
	member := ControlCaller{Member: true}
	var asked []string
	answer := errors.New("not a member here")
	c.cfg.ConfirmPeer = func(id, addr string) error { asked = append(asked, id+"@"+addr); return answer }

	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), member, nil, nil); resultOK(resp) || hasVoter(c, "n2") {
		t.Fatal("a peer that refuses the leader was added")
	}
	if err := c.Apply(NewBatch().NewClassAd("1", "A = 1")); err != nil {
		t.Errorf("a write after the refused registration: %v", err)
	}
	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), ControlCaller{}, nil, nil); resultOK(resp) || len(asked) != 1 {
		t.Errorf("a caller that is no member had a peer asked: %v", asked)
	}
	answer = nil
	if resp := c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), member, nil, nil); !resultOK(resp) || !hasVoter(c, "n2") {
		t.Fatalf("a peer that takes the leader was refused: %s", attrString(resp, AttrErrorString))
	}
	// Registered already: nothing to ask.
	_ = c.HandleControlGated(BuildRegisterRequest("n2", "192.0.2.6:9618"), member, nil, nil)
	if len(asked) != 2 || asked[1] != "n2@192.0.2.6:9618" {
		t.Errorf("asked %v", asked)
	}
}

func TestTakenAsMember(t *testing.T) {
	c := &Coordinator{cfg: CoordinatorConfig{ACLState: func() int { return TableACLVersion }}}
	ask := func(caller ControlCaller) *classad.ClassAd {
		return c.HandleControlGated(BuildACLStateRequest(), caller, nil, nil)
	}
	if err := TakenAsMember(ask(ControlCaller{Member: true})); err != nil {
		t.Errorf("member: %v", err)
	}
	if err := TakenAsMember(ask(ControlCaller{})); err == nil {
		t.Error("a refusal was read as acceptance")
	}
	old := classad.New()
	old.InsertAttrString(AttrControlOp, "no such request")
	if err := TakenAsMember(c.HandleControlGated(old, ControlCaller{}, nil, nil)); err != nil {
		t.Errorf("a build without the request: %v", err)
	}
}
