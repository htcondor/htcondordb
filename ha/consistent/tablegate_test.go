package consistent

import (
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"

	"github.com/htcondor/htcondordb/server"
)

// TestApplyRefusesReadOnlyTable: a DBControl write batch touching a table TableWritable refuses
// is rejected whole, before it is proposed, naming the table; a table-unqualified op is checked
// against the default table.
func TestApplyRefusesReadOnlyTable(t *testing.T) {
	c := &Coordinator{cfg: CoordinatorConfig{
		DefaultTable:  "ads",
		TableWritable: func(table string) bool { return table != "jobs" && table != "ads" },
	}}
	for name, b := range map[string]*Batch{
		"qualified":   NewBatch().NewClassAdIn("scratch", "1", "A = 1").SetAttributeIn("jobs", "1.0", "X", "1"),
		"unqualified": NewBatch().NewClassAd("1", "A = 1"),
	} {
		req, err := BuildApplyRequest(b)
		if err != nil {
			t.Fatal(err)
		}
		resp := classad.New()
		c.handleApply(req, resp, c.cfg.TableWritable) // a nil raft would panic if the batch got as far as Apply
		if ok, _ := resp.EvaluateAttrBool(AttrResult); ok {
			t.Fatalf("%s: batch applied, want refused", name)
		}
		if e, _ := resp.EvaluateAttrString(AttrErrorString); !strings.Contains(e, "read-only table") {
			t.Errorf("%s: error = %q", name, e)
		}
	}
}

// TestApplyPerConnectionGate: HandleControlAs gates a batch with the connection's own gate, so a
// table owned by identities refuses a batch from any other identity and admits one from an owner.
func TestApplyPerConnectionGate(t *testing.T) {
	owners := server.NewTableOwners()
	if err := owners.ClaimIdentities("identity", map[string][]string{"audit": {"auditd@pool.example"}}); err != nil {
		t.Fatal(err)
	}
	c := &Coordinator{cfg: CoordinatorConfig{DefaultTable: "ads"}}
	b := NewBatch().NewClassAdIn("audit", "1", "A = 1")
	req, err := BuildApplyRequest(b)
	if err != nil {
		t.Fatal(err)
	}
	other := owners.WriteGate(server.Peer{User: "alice@pool.example", Authenticated: true})
	resp := c.HandleControlAs(req, other) // a nil raft would panic if the batch got as far as Apply
	if ok, _ := resp.EvaluateAttrBool(AttrResult); ok {
		t.Fatal("batch from another identity applied, want refused")
	}
	if e, _ := resp.EvaluateAttrString(AttrErrorString); !strings.Contains(e, `read-only table "audit"`) {
		t.Errorf("error = %q", e)
	}
	unauth := owners.WriteGate(server.Peer{User: "auditd@pool.example"})
	if _, refused := c.firstReadOnlyTable(b, unauth); !refused {
		t.Error("batch from an unauthenticated peer naming the owner admitted")
	}
	owner := owners.WriteGate(server.Peer{User: "auditd@pool.example", Authenticated: true})
	if tbl, refused := c.firstReadOnlyTable(b, owner); refused {
		t.Errorf("batch from the owner refused on %q", tbl)
	}
}
