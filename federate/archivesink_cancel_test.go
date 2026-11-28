package federate

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/PelicanPlatform/classad/db/replicate"
)

// stopsAfter is a context whose Err turns to context.Canceled after it has said nil n times:
// a runner stopped partway through a dedup query.
type stopsAfter struct {
	context.Context
	n atomic.Int64
}

func newStopsAfter(n int64) *stopsAfter {
	c := &stopsAfter{Context: context.Background()}
	c.n.Store(n)
	return c
}

func (c *stopsAfter) Err() error {
	if c.n.Add(-1) < 0 {
		return context.Canceled
	}
	return nil
}

// TestIdentityLoadStopsWithTheRunner: the identity-set load of a full replay reads one row per
// record the hub holds for the AP -- millions on a real hub, a minute or more -- and the hub's
// wind-down waits for it. Stopped partway, it returns the cancellation, keeps none of the set,
// and gives its budget back.
func TestIdentityLoadStopsWithTheRunner(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	hist := hubArchive(t, cat, TableHistory)
	s := newHistSink(t, hist, "ap1", &replicate.MemCursorStore{}, NewMetrics())
	n := probeBudget + 50
	replay := func(count int) {
		apply(t, s, reset())
		for i := 1; i <= count; i++ {
			apply(t, s, upsert("r", histRecord(t, "ap1", i)))
		}
	}
	s.BeginSession()
	replay(n)
	apply(t, s, synced("c1"))
	s.EndSession()

	// The next replay spends its probes, so the record after them loads the set.
	s.BeginSession()
	replay(probeBudget)
	met := len(s.remaining)
	s.cancelEvery = 1
	s.ctx = newStopsAfter(3) // the check before the query, then two rows
	err := s.Apply(upsert("r", histRecord(t, "ap1", probeBudget+1)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply during a stopped identity load: %v, want context.Canceled", err)
	}
	if s.setLoaded || s.setLoads != 1 {
		t.Errorf("setLoaded=%v setLoads=%d after a stopped load, want false and 1 (the first replay's)", s.setLoaded, s.setLoads)
	}
	if len(s.remaining) != met {
		t.Errorf("remaining has %d identities after a stopped load, want the %d the probes met", len(s.remaining), met)
	}
	if s.identityHeld != 0 || s.budget.used != 0 {
		t.Errorf("budget still held after a stopped load: sink %d, pool %d", s.identityHeld, s.budget.used)
	}
	if got := countArchive(t, hist, `true`); got != n {
		t.Errorf("hub holds %d records, want %d: a stopped replay appends nothing more", got, n)
	}
}

// TestDedupProbeStopsWithTheRunner: a per-record probe is a query planned across every segment,
// and a replay makes one per record until the probe budget is spent. A stopped runner's probe
// returns the cancellation instead of a count.
func TestDedupProbeStopsWithTheRunner(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	hist := hubArchive(t, cat, TableHistory)
	s := newHistSink(t, hist, "ap1", &replicate.MemCursorStore{}, NewMetrics())
	s.BeginSession()
	apply(t, s, reset())
	ctx, cancel := context.WithCancel(context.Background())
	s.ctx = ctx
	apply(t, s, upsert("r", histRecord(t, "ap1", 1)))
	cancel()
	err := s.Apply(upsert("r", histRecord(t, "ap1", 2)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Apply on a stopped runner: %v, want context.Canceled", err)
	}
	if got := countArchive(t, hist, `true`); got != 1 {
		t.Errorf("hub holds %d records, want 1", got)
	}
}
