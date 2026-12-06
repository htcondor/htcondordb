package federate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/db/replicate"
)

// Regression tests for dedup holes found in review: a frontier left stale by a failed session,
// twins split by a batch boundary or by the committed cursor of an earlier session, and failures
// in the middle of a drain.

// commonAt is a COMMON epoch record of run 0 of job 5.0 written at at: two with the same at are
// twins (two common-file groups finishing in one second).
func commonAt(t *testing.T, at int64, cur string) replicate.Change {
	t.Helper()
	return rec2(upsert("k", parseAd(t, fmt.Sprintf(`GlobalJobId = "ap1#5.0#1700000000"; ClusterId = 5; ProcId = 0; RunInstanceID = 0; EpochAdType = "COMMON"; EpochWriteDate = %d`, at))), cur)
}

// epochAt is the EPOCH record of job cluster.0.
func epochAt(t *testing.T, cluster int, cur string) replicate.Change {
	t.Helper()
	return rec2(upsert("k", parseAd(t, fmt.Sprintf(`GlobalJobId = "ap1#%d.0#1700000000"; ClusterId = %d; ProcId = 0; RunInstanceID = 0; EpochAdType = "EPOCH"; EpochWriteDate = %d`, cluster, cluster, 1_700_000_000+cluster))), cur)
}

// twinStream is ten epoch records with a pair of twins at positions 4 and 5.
func twinStream(t *testing.T) []replicate.Change {
	return []replicate.Change{
		epochAt(t, 1, "c1"), epochAt(t, 2, "c2"), epochAt(t, 3, "c3"), epochAt(t, 4, "c4"),
		commonAt(t, 1_700_000_100, "c5"), commonAt(t, 1_700_000_100, "c6"),
		epochAt(t, 7, "c7"), epochAt(t, 8, "c8"), epochAt(t, 9, "c9"), epochAt(t, 10, "c10"),
	}
}

// batchFor sizes s's batch to the first n changes of stream.
func batchFor(s *archiveSink, stream []replicate.Change, n int) {
	s.batchLimit = 0
	for _, c := range stream[:n] {
		s.batchLimit += changeOverheadBytes + len(c.Key) + len(c.Cursor) + approxAdBytes(c.Ad)
	}
}

// TestStaleFrontierAfterAFailedSession: a session fails with appends past its committed cursor; the
// next probes, drops part of the overlap as held and ends cleanly short of it. The session after
// that must still deduplicate -- the frontier the process saw before the failure no longer holds.
func TestStaleFrontierAfterAFailedSession(t *testing.T) {
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		t.Run(table, func(t *testing.T) {
			a := exactArchive(t, table)
			m, k, j := exactN/3, exactN-2, exactN/3+7
			d := &exactDriver{t: t, a: a, table: table, schedd: "ap-stale.example.org",
				store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
				flushEvery: 1000, m: NewMetrics()}
			s := d.sink()
			s.BeginSession()
			if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
				t.Fatal(err)
			}
			if err := d.deliver(s, 0, m); err != nil {
				t.Fatal(err)
			}
			d.synced(s, m)
			d.endSession(s)

			// A live session appends m..k and cannot sync.
			s.BeginSession()
			if err := d.deliver(s, m, k); err != nil {
				t.Fatal(err)
			}
			sync := s.syncData
			s.syncData = func() error { return errors.New("disk full") }
			if err := d.flush(s); err == nil {
				t.Fatal("flush with a failing sync succeeded")
			}
			s.EndSession()
			s.syncData = sync

			// The next re-delivers m..j, all held, and ends cleanly.
			s.BeginSession()
			if err := d.deliver(s, resumeFrom(t, s.Cursor()), j); err != nil {
				t.Fatal(err)
			}
			d.endSession(s)

			d.recover(s)
			d.check("stale frontier")
		})
	}
}

// TestTwinAcrossABatchBoundary: twins split by a skip-ahead batch boundary. A crashed process
// appended up to and including the first; the restarted hub's first batch ends at it and is
// dropped as held, and the second twin opens the next batch.
func TestTwinAcrossABatchBoundary(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	ep := hubArchive(t, cat, TableEpochHistory)
	store := &replicate.MemCursorStore{}
	stream := twinStream(t)
	s := newEpochSink(t, ep, store)
	apply(t, s, reset(), synced("c0"))
	apply(t, s, stream[:5]...) // crash: nothing committed past c0

	s = newEpochSink(t, ep, store)
	batchFor(s, stream, 5)
	s.BeginSession()
	apply(t, s, stream...)
	apply(t, s, synced("c10"))
	s.EndSession()
	checkTwinStream(t, ep, len(stream))
}

// TestTwinAcrossAnAgeDrain: the same, with the batch boundary placed by catchupDrainAge.
func TestTwinAcrossAnAgeDrain(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	ep := hubArchive(t, cat, TableEpochHistory)
	store := &replicate.MemCursorStore{}
	stream := twinStream(t)[:6]
	clock := time.Unix(1_700_000_000, 0)
	s := newEpochSink(t, ep, store)
	apply(t, s, reset(), synced("c0"))
	apply(t, s, stream[:5]...)

	s = newEpochSink(t, ep, store)
	s.now = func() time.Time { return clock }
	s.BeginSession()
	for i, c := range stream {
		apply(t, s, c)
		if i == 4 { // a flush tick catchupDrainAge after the batch began: it drains after the first twin
			clock = clock.Add(catchupDrainAge)
			if err := s.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	apply(t, s, synced("c6"))
	s.EndSession()
	checkTwinStream(t, ep, len(stream))
}

// TestLostTwinLaterDuplicates: two restarts with different batch alignment over the same twins. A
// twin dropped by the first would be the boundary for the second, which would re-append it and
// everything after it.
func TestLostTwinLaterDuplicates(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	ep := hubArchive(t, cat, TableEpochHistory)
	store := &replicate.MemCursorStore{}
	stream := twinStream(t)
	s := newEpochSink(t, ep, store)
	apply(t, s, reset(), synced("c0"))
	apply(t, s, stream[:5]...)
	// A second process, batches of 5, crashes before committing anything.
	s = newEpochSink(t, ep, store)
	batchFor(s, stream, 5)
	s.BeginSession()
	apply(t, s, stream...)
	if c, _ := store.Load(); string(c) != "c0" {
		t.Fatalf("cursor %q, want c0", c)
	}
	// A third, batches of 6.
	s = newEpochSink(t, ep, store)
	batchFor(s, stream, 6)
	s.BeginSession()
	apply(t, s, stream...)
	apply(t, s, synced("c10"))
	s.EndSession()
	checkTwinStream(t, ep, len(stream))
}

// TestTwinAtTheCursorAfterAFailedAppend: the first twin is appended and committed, the second's
// append fails. The next session of the process resumes at the cursor between them and has to count
// the twin before the cursor, which it handled itself.
func TestTwinAtTheCursorAfterAFailedAppend(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	ep := hubArchive(t, cat, TableEpochHistory)
	store := &replicate.MemCursorStore{}
	stream := twinStream(t)
	s := newEpochSink(t, ep, store)
	apply(t, s, reset(), synced("c0"))
	apply(t, s, stream[:5]...)
	if err := s.Flush(); err != nil { // commits c5, after the first twin
		t.Fatal(err)
	}
	s.EndSession()
	s.BeginSession()
	s.appendAd = func(*classad.ClassAd) error { return errors.New("disk full") }
	if err := s.Apply(stream[5]); err == nil {
		t.Fatal("append succeeded")
	}
	s.EndSession()
	s.appendAd = ep.AppendDeferred

	s.BeginSession()
	apply(t, s, stream[5:]...)
	apply(t, s, synced("c10"))
	s.EndSession()
	checkTwinStream(t, ep, len(stream))
}

func newEpochSink(t *testing.T, ep *db.ArchiveTable, store replicate.CursorStore) *archiveSink {
	t.Helper()
	s, err := newArchiveSink(context.Background(), ep, TableEpochHistory, "ap1", store, NewMetrics(), discard, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkTwinStream(t *testing.T, ep *db.ArchiveTable, n int) {
	t.Helper()
	if got := countArchive(t, ep, `EpochAdType == "COMMON"`); got != 2 {
		t.Errorf("hub holds %d COMMON records of a stream holding 2, want 2", got)
	}
	if got := countArchive(t, ep, `true`); got != n {
		t.Errorf("hub holds %d records, want %d", got, n)
	}
}

// TestInterruptedResetThenResume: a Reset replay into a hub that already holds the stream is cut
// short after a flush commits a cursor in the middle of it; the next session of the process resumes
// there. The Reset must have cleared the frontier: the rest of the replay is held.
func TestInterruptedResetThenResume(t *testing.T) {
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		t.Run(table, func(t *testing.T) {
			a := exactArchive(t, table)
			d := &exactDriver{t: t, a: a, table: table, schedd: "ap-reset.example.org",
				store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
				flushEvery: 5, m: NewMetrics()}
			s := d.sink()
			s.BeginSession()
			if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
				t.Fatal(err)
			}
			if err := d.deliver(s, 0, len(d.recs)); err != nil {
				t.Fatal(err)
			}
			d.synced(s, len(d.recs))
			d.endSession(s)
			s.BeginSession()
			if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
				t.Fatal(err)
			}
			if err := d.deliver(s, 0, 10); err != nil {
				t.Fatal(err)
			}
			d.endSession(s)
			d.recover(s)
			d.check("interrupted reset")
		})
	}
}

// TestEndSessionDrainFails: a resume's flush commits only the cursor before a young batch, then
// the end-of-session drain appends it and cannot sync. The committed cursor covers none of that
// drain, and the next session of the process must deduplicate it.
func TestEndSessionDrainFails(t *testing.T) {
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		t.Run(table, func(t *testing.T) {
			a := exactArchive(t, table)
			m := 10
			d := &exactDriver{t: t, a: a, table: table, schedd: "ap-endfail.example.org",
				store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
				flushEvery: 3, batch: 8, m: NewMetrics()}
			s := d.sink()
			s.BeginSession()
			if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
				t.Fatal(err)
			}
			if err := d.deliver(s, 0, m); err != nil {
				t.Fatal(err)
			}
			d.synced(s, m)
			d.endSession(s)
			s.BeginSession() // live m..m+10 appended, never committed; crash
			for _, c := range d.recs[m : m+10] {
				c.Cursor = nil
				if err := s.Apply(c); err != nil {
					t.Fatal(err)
				}
			}
			s = d.sink()
			s.BeginSession()
			d.flushEvery = 1000
			if err := d.deliver(s, m, m+13); err != nil {
				t.Fatal(err)
			}
			if err := d.flush(s); err != nil {
				t.Fatal(err)
			}
			sync := s.syncData
			s.syncData = func() error { return errors.New("disk full") }
			s.EndSession()
			s.syncData = sync
			d.recover(s)
			d.check("end-session drain failed")
		})
	}
}

// failingCtx is a context whose Err starts failing after ok calls: a probe checks it first thing,
// so the probe after the first ok ones fails.
type failingCtx struct {
	context.Context
	mu sync.Mutex
	ok int
}

func (c *failingCtx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ok <= 0 {
		return errors.New("injected probe failure")
	}
	c.ok--
	return nil
}

// TestDedupExactAfterAFailureMidDrain: a probe, or an append, fails partway through draining a
// resume's batch; then two more sessions of the same process, the first cut short, and a recovery.
func TestDedupExactAfterAFailureMidDrain(t *testing.T) {
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		for _, what := range []string{"probe", "append"} {
			t.Run(table+"/"+what, func(t *testing.T) {
				a := exactArchive(t, table)
				injected := 0
				for after := 0; after < 6; after++ {
					d := &exactDriver{t: t, a: a, table: table, schedd: fmt.Sprintf("ap-%s-%d.example.org", what, after),
						store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
						flushEvery: 1000, batch: 8, m: NewMetrics()}
					m := exactN / 3
					// An earlier process committed m, appended on to 2m, and crashed.
					s := d.sink()
					s.BeginSession()
					if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
						t.Fatal(err)
					}
					if err := d.deliver(s, 0, m); err != nil {
						t.Fatal(err)
					}
					if err := s.flushDrained(true); err != nil {
						t.Fatal(err)
					}
					for _, c := range d.recs[m : 2*m] {
						c.Cursor = nil
						if err := s.Apply(c); err != nil {
							t.Fatal(err)
						}
					}
					// This process resumes at m and fails partway through a drain.
					s = d.sink()
					s.BeginSession()
					switch what {
					case "probe":
						s.ctx = &failingCtx{Context: context.Background(), ok: after}
					case "append":
						n := after
						s.appendAd = func(ad *classad.ClassAd) error {
							if n <= 0 {
								return errors.New("injected append failure")
							}
							n--
							return a.AppendDeferred(ad)
						}
					}
					failed := d.deliver(s, m, exactN) != nil
					if !failed {
						failed = s.flushDrained(true) != nil
					}
					s.EndSession()
					s.ctx, s.appendAd = context.Background(), a.AppendDeferred
					if !failed {
						continue // the failure point was past this stream's probes or appends
					}
					injected++
					// A session cut short, then one to the end.
					s.BeginSession()
					if err := d.deliver(s, resumeFrom(t, s.Cursor()), 2*m+3); err != nil {
						t.Fatal(err)
					}
					d.endSession(s)
					d.recover(s)
					d.check(fmt.Sprintf("%s failure after %d", what, after))
				}
				if injected < 3 {
					t.Fatalf("only %d of 6 runs failed mid-drain", injected)
				}
			})
		}
	}
}

// TestIdentityLoadDoesNotBlockProbes: a load holds its gate for a whole scan of an AP's archive,
// minutes on a big one. It must not take a probe slot, and a probe -- an EndSession drain's among
// them -- must not wait for it.
func TestIdentityLoadDoesNotBlockProbes(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	hist := hubArchive(t, cat, TableHistory)
	s := newHistSink(t, hist, "ap1", &replicate.MemCursorStore{}, NewMetrics())
	s.gate, s.loadGate = newProbeGate(1), newProbeGate(1)
	within := func(what string, f func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- f() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s: %v", what, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s waited for the other kind's slot", what)
		}
	}
	// Every probe slot taken: a load still runs.
	if err := s.gate.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	within("an identity-set load", s.loadIdentities)
	s.gate.release()
	// A load in progress: a probe still runs.
	if err := s.loadGate.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	within("a probe", func() error {
		_, err := s.probe(probeTail, `ScheddName == "ap1"`, 1)
		return err
	})
	s.loadGate.release()
}
