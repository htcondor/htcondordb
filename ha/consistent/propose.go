package consistent

import "github.com/PelicanPlatform/classad/dbrpc"

// ProposeHook is the dbrpc propose hook of a consistent-mode server: it turns a committing
// transaction's ops into one table-qualified Batch and applies it through c, so the FSM -- the
// store's sole writer -- lands it on every replica once a quorum commits. On a node that is not
// the leader the proposal fails with a not-leader error the client sees.
//
// A NewClassAd the client wrote in wire form carries its wire record (Op.Wire), which the FSM
// applies exactly.
func ProposeHook(c *Coordinator) dbrpc.ProposeFunc {
	return func(table string, ops []dbrpc.WriteOp) error {
		b := NewBatch()
		for _, op := range ops {
			switch op.Kind {
			case dbrpc.WriteNewClassAd:
				if op.Wire != nil {
					b.NewClassAdWireIn(table, op.Key, op.Value, op.Wire)
				} else {
					b.NewClassAdIn(table, op.Key, op.Value)
				}
			case dbrpc.WriteDestroyClassAd:
				b.DestroyClassAdIn(table, op.Key)
			case dbrpc.WriteSetAttribute:
				b.SetAttributeIn(table, op.Key, op.Name, op.Value)
			case dbrpc.WriteDeleteAttribute:
				b.DeleteAttributeIn(table, op.Key, op.Name)
			}
		}
		if b.Empty() {
			return nil
		}
		return c.Apply(b)
	}
}

// InstallProposeHook routes srv's committing writes through c (ProposeHook). Call it before srv
// serves.
//
// With textOnly the hook is installed as one that replicates old-ClassAd text alone: srv then
// neither advertises nor accepts the wire-form NewClassAd writes, and no wire record enters the
// raft log. Set it while any member runs a build that predates Op.Wire: such a build ignores the
// record and applies the text, which cannot hold every value (a string holding a newline, for one),
// so its replica would differ from the rest.
func InstallProposeHook(srv *dbrpc.Server, c *Coordinator, textOnly bool) {
	if textOnly {
		srv.SetProposeHook(ProposeHook(c))
		return
	}
	srv.SetProposeHookWire(ProposeHook(c))
}
