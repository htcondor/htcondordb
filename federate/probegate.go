package federate

import "context"

// probeGate bounds how many dedup probes the archive sinks of one hub run AT ONCE.
//
// A probe is a query over a whole archive. One costs little when the archive's indexes, zone
// maps and dictionaries are in the page cache; on a hub whose archives no longer fit, each one
// faults in index and column pages from every segment it cannot rule out, and a dozen APs catching
// up at once kept eight probes running continuously, the page cache thrashing even with no user
// query in flight. Queries from users then waited behind them. Probes are recovery work and can
// wait their turn; a user's query should not.
type probeGate struct{ slots chan struct{} }

// defaultProbeConcurrency is how many probes a hub runs at once, and defaultLoadConcurrency how
// many identity-set loads -- each a scan of one AP's whole archive -- on a gate of their own.
const (
	defaultProbeConcurrency = 2
	defaultLoadConcurrency  = 1
)

func newProbeGate(n int) *probeGate {
	if n < 1 {
		n = 1
	}
	return &probeGate{slots: make(chan struct{}, n)}
}

// acquire takes a slot, or returns ctx's error if the hub stops first. A nil gate admits
// everything.
func (g *probeGate) acquire(ctx context.Context) error {
	if g == nil {
		return nil
	}
	select {
	case g.slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *probeGate) release() {
	if g != nil {
		<-g.slots
	}
}
