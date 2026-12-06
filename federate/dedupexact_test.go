package federate

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/db/replicate"
)

// The dedup-exactness matrix: whatever the hub's catch-up does to save probes -- batch skips,
// strided boundary search, clean resumes, batches held across flushes -- a spoke's archive stream
// must land in the hub exactly once. Each case delivers a stream into a hub, crashes or fails at
// every record (so at every batch boundary and every point between), and resumes from the cursor
// the hub committed, the way a restarted hub or a reconnecting stream does. The hub then has to hold
// every record of the stream as many times as the stream holds it: no duplicate appended twice, no
// new record dropped.

const exactN = 30 // records per stream; batches of exactBatch

const exactBatch = 5

// exactStream is a spoke's archive stream for table: record i carries the cursor just past it,
// "c<i+1>". Identities are deliberately not scoped to the AP (another AP's records collide with
// them) and repeat with different timestamps: three CHECKPOINT epochs per run instance, four
// samples per job.
//
// No two records are indistinguishable (same identity AND timestamp). Such twins can exist -- a run
// instance writing two CHECKPOINT records within one second -- and within a batch the probe counts
// them (TestDedupTwinAtTheProbePoint), but with the committed cursor between them no probe can tell
// which of the two the hub holds.
func exactStream(t *testing.T, table string) []replicate.Change {
	t.Helper()
	recs := make([]replicate.Change, exactN)
	for i := range recs {
		n := i
		var text string
		switch table {
		case TableHistory:
			text = fmt.Sprintf(`GlobalJobId = "shared#%d.0#1700000000"; ClusterId = %d; ProcId = 0; Owner = "alice"; EnteredHistoryTime = %d`,
				n, n, 1_700_000_000+n)
		case TableEpochHistory:
			text = fmt.Sprintf(`GlobalJobId = "shared#%d.0#1700000000"; ClusterId = %d; ProcId = 0; RunInstanceID = 0; EpochAdType = "CHECKPOINT"; EpochWriteDate = %d`,
				n/3, n/3, 1_700_000_000+n)
		case TableJobMetrics:
			text = fmt.Sprintf(`Key = "%d.0"; ClusterId = %d; ProcId = 0; RunInstanceID = 0; SampleTime = %d; SampleTrigger = "update"; LogSeq = 3; LogOffset = %d`,
				n/4, n/4, 1_700_000_000+n, 100*n)
		}
		recs[i] = replicate.Change{Kind: replicate.KindUpsert, Ad: parseAd(t, text), Cursor: []byte("c" + strconv.Itoa(i+1))}
	}
	return recs
}

// cloneChange is c as a new delivery of the same record. The ad is shared: the sink stamps its own
// AP's name into it on every delivery, and the archive encodes it when it is appended.
func cloneChange(c replicate.Change) replicate.Change { return c }

// resumeFrom is the stream position a committed cursor resumes at.
func resumeFrom(t *testing.T, cur []byte) int {
	t.Helper()
	if len(cur) == 0 {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimPrefix(string(cur), "c"))
	if err != nil {
		t.Fatalf("cursor %q", cur)
	}
	return n
}

// exactDriver plays a stream into sinks the way cedarsync's runner does.
type exactDriver struct {
	t          *testing.T
	a          *db.ArchiveTable
	table      string
	schedd     string
	store      *replicate.MemCursorStore
	recs       []replicate.Change
	clock      time.Time
	flushEvery int  // records between flushes
	aged       bool // each flush finds the batch old enough to drain
	batch      int  // records per skip-ahead batch; exactBatch when 0
	m          *Metrics
}

// sink is a new process's sink: what a hub restart, or a crash, starts over with.
func (d *exactDriver) sink() *archiveSink {
	d.t.Helper()
	s, err := newArchiveSink(context.Background(), d.a, d.table, d.schedd, d.store, d.m, discard, nil, nil)
	if err != nil {
		d.t.Fatal(err)
	}
	s.now = func() time.Time { return d.clock }
	n := d.batch
	if n == 0 {
		n = exactBatch
	}
	s.batchLimit = n * (changeOverheadBytes + 8 + approxAdBytes(d.recs[0].Ad))
	return s
}

func (d *exactDriver) flush(s *archiveSink) error {
	if d.aged {
		d.clock = d.clock.Add(catchupDrainAge)
	} else {
		d.clock = d.clock.Add(time.Second)
	}
	return s.Flush()
}

// deliver applies recs[from:to], flushing every flushEvery records.
func (d *exactDriver) deliver(s *archiveSink, from, to int) error {
	for i := from; i < to; i++ {
		if err := s.Apply(cloneChange(d.recs[i])); err != nil {
			return err
		}
		if (i-from+1)%d.flushEvery == 0 {
			if err := d.flush(s); err != nil {
				return err
			}
		}
	}
	return nil
}

// synced ends a catch-up at stream position at.
func (d *exactDriver) synced(s *archiveSink, at int) {
	d.t.Helper()
	if err := s.Apply(replicate.Change{Kind: replicate.KindSynced, Cursor: []byte("c" + strconv.Itoa(at))}); err != nil {
		d.t.Fatal(err)
	}
}

// endSession is the runner's end of a session: a final flush, then EndSession.
func (d *exactDriver) endSession(s *archiveSink) {
	_ = d.flush(s)
	s.EndSession()
}

// recover resumes s's stream from the committed cursor -- from a Reset when nothing is committed,
// as a spoke does for a watch with no cursor -- delivers the rest, reaches Synced, and ends.
func (d *exactDriver) recover(s *archiveSink) {
	d.t.Helper()
	s.BeginSession()
	from := resumeFrom(d.t, s.Cursor())
	if from == 0 {
		if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
			d.t.Fatal(err)
		}
	}
	if err := d.deliver(s, from, len(d.recs)); err != nil {
		d.t.Fatal(err)
	}
	d.synced(s, len(d.recs))
	d.endSession(s)
}

// check asserts the hub holds each record of the stream exactly as often as the stream does.
func (d *exactDriver) check(what string) {
	d.t.Helper()
	if n := countArchive(d.t, d.a, scheddConstraint(d.schedd)); n != len(d.recs) {
		d.t.Errorf("%s: hub holds %d of %s's records, want %d", what, n, d.schedd, len(d.recs))
	}
	want := map[string]int{}
	for _, c := range d.recs {
		id, _ := archiveIdentity(d.table, c.Ad)
		term, _ := retentionTerm(d.table, c.Ad)
		want[id.probeConstraint(d.schedd, term)]++
	}
	for q, w := range want {
		if n := countArchive(d.t, d.a, q); n != w {
			d.t.Errorf("%s: hub holds %d of %s, want %d", what, n, q, w)
		}
	}
}

// exactArchive is a hub archive that already holds another AP's copy of every record the tests
// stream, under identities that collide with them: a probe that forgot ScheddName would find them.
func exactArchive(t *testing.T, table string) *db.ArchiveTable {
	t.Helper()
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	a := hubArchive(t, cat, table)
	for _, c := range exactStream(t, table) {
		ad := c.Ad
		ad.InsertAttrString(ScheddNameAttr, "other.example.org")
		if err := a.Append(ad); err != nil {
			t.Fatal(err)
		}
	}
	return a
}

// TestDedupExactAcrossCrashes crashes the hub at every record of a stream -- while replaying it
// after a Reset, while tailing it live, during a clean resume, and during a resume that is itself
// skipping an overlap an earlier crash left (batches buffered, tails probed) -- and recovers in a
// new process from the committed cursor.
func TestDedupExactAcrossCrashes(t *testing.T) {
	flushes := []int{3, 7}
	if testing.Short() {
		flushes = flushes[:1]
	}
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		for _, phase := range []string{"replay", "live", "resume", "overlap"} {
			for _, flushEvery := range flushes {
				for _, aged := range []bool{false, true} {
					name := fmt.Sprintf("%s/%s/flush%d/aged=%v", table, phase, flushEvery, aged)
					t.Run(name, func(t *testing.T) {
						a := exactArchive(t, table)
						for k := 0; k <= exactN; k++ {
							d := &exactDriver{t: t, a: a, table: table, schedd: fmt.Sprintf("ap-%s-%d.example.org", phase, k),
								store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
								flushEvery: flushEvery, aged: aged, m: NewMetrics()}
							crashAt(t, d, phase, k)
							d.recover(d.sink()) // the restarted hub
							d.check(fmt.Sprintf("crash at %d", k))
						}
					})
				}
			}
		}
	}
}

// crashAt plays phase into a first process up to stream position k, then abandons it with no
// final flush and no EndSession: what a crash leaves is the archive's appends and the last
// committed cursor.
func crashAt(t *testing.T, d *exactDriver, phase string, k int) {
	t.Helper()
	m := exactN / 3
	s := d.sink()
	s.BeginSession()
	if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
		t.Fatal(err)
	}
	switch phase {
	case "replay":
		if err := d.deliver(s, 0, k); err != nil {
			t.Fatal(err)
		}
	case "live":
		if err := d.deliver(s, 0, min(k, m)); err != nil {
			t.Fatal(err)
		}
		if k > m {
			d.synced(s, m)
			if err := d.deliver(s, m, k); err != nil {
				t.Fatal(err)
			}
		}
	case "overlap":
		// An earlier process committed the cursor at m, appended on to 2m, and crashed.
		if err := d.deliver(s, 0, m); err != nil {
			t.Fatal(err)
		}
		if err := s.flushDrained(true); err != nil {
			t.Fatal(err)
		}
		for i := m; i < 2*m; i++ {
			c := cloneChange(d.recs[i])
			c.Cursor = nil // appended, never covered by a committed cursor
			if err := s.Apply(c); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.flushDrained(true); err != nil {
			t.Fatal(err)
		}
		// This process resumes at m, skips the overlap by batch, and crashes at k. Its batches
		// outlast several flushes, so flushes find new records buffered.
		d.batch = 8
		s = d.sink()
		s.BeginSession()
		if err := d.deliver(s, resumeFrom(t, s.Cursor()), max(k, m)); err != nil {
			t.Fatal(err)
		}
	case "resume":
		if err := d.deliver(s, 0, min(k, m)); err != nil {
			t.Fatal(err)
		}
		if k > m {
			d.synced(s, m)
			d.endSession(s)
			s.BeginSession() // resumes at m: nothing past the cursor is held
			if err := d.deliver(s, resumeFrom(t, s.Cursor()), k); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestDedupExactAfterAFailedSession: a session that fails -- here its archive sync -- leaves appends
// its cursor does not cover, and the next session of the SAME process resumes from that cursor. It
// must deduplicate them: a clean resume is only for a session whose committed cursor covers
// everything it handled.
func TestDedupExactAfterAFailedSession(t *testing.T) {
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		for _, flushEvery := range []int{3, 7} {
			for _, aged := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/flush%d/aged=%v", table, flushEvery, aged), func(t *testing.T) {
					a := exactArchive(t, table)
					m := exactN / 3
					for k := m + 1; k <= exactN; k++ {
						d := &exactDriver{t: t, a: a, table: table, schedd: fmt.Sprintf("ap-fail-%d.example.org", k),
							store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
							flushEvery: flushEvery, aged: aged, m: NewMetrics()}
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

						// A live session that appends up to k, then cannot sync: it fails, and its
						// cursor is not committed.
						s.BeginSession()
						if err := d.deliver(s, m, k); err != nil {
							t.Fatal(err)
						}
						sync := s.syncData
						s.syncData = func() error { return errors.New("disk full") }
						if err := d.flush(s); err == nil && s.appended {
							t.Fatal("flush with a failing sync succeeded")
						}
						s.EndSession()
						s.syncData = sync

						d.recover(s) // the same process, the next session
						d.check(fmt.Sprintf("failed at %d", k))
					}
				})
			}
		}
	}
}

// TestDedupExactRepeatedResumes: the same overlap re-delivered by several sessions in a row, each
// ending before it reaches the boundary, then once more to the end. Every session's batch tails
// are tails an earlier one already saw.
func TestDedupExactRepeatedResumes(t *testing.T) {
	for _, table := range []string{TableHistory, TableEpochHistory, TableJobMetrics} {
		t.Run(table, func(t *testing.T) {
			a := exactArchive(t, table)
			d := &exactDriver{t: t, a: a, table: table, schedd: "ap-repeat.example.org",
				store: &replicate.MemCursorStore{}, recs: exactStream(t, table), clock: time.Unix(1_700_000_000, 0),
				flushEvery: 1000, m: NewMetrics()}
			// A first process commits the cursor past the first record, then appends the rest with
			// no cursor to commit (a spoke too old to put cursors on catch-up records), and crashes.
			s := d.sink()
			s.BeginSession()
			if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
				t.Fatal(err)
			}
			if err := d.deliver(s, 0, 1); err != nil {
				t.Fatal(err)
			}
			if err := s.flushDrained(true); err != nil {
				t.Fatal(err)
			}
			for _, c := range d.recs[1:] {
				c = cloneChange(c)
				c.Cursor = nil
				if err := s.Apply(c); err != nil {
					t.Fatal(err)
				}
			}
			if err := d.flush(s); err != nil {
				t.Fatal(err)
			}
			// Later processes re-deliver ever longer stretches of the held stream from that cursor,
			// each crashing without committing anything.
			for stop := 1 + exactBatch; stop < exactN; stop += exactBatch + 2 {
				s := d.sink()
				s.BeginSession()
				if got := resumeFrom(t, s.Cursor()); got != 1 {
					t.Fatalf("resuming at %d, want 1", got)
				}
				for _, c := range d.recs[1:stop] {
					c = cloneChange(c)
					c.Cursor = nil
					if err := s.Apply(c); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.flushDrained(true); err != nil {
					t.Fatal(err)
				}
			}
			d.recover(d.sink())
			d.check("repeated resumes")
		})
	}
}

// TestDedupTwinAtTheProbePoint: a stream holding two indistinguishable records, the hub holding
// only the first, and the second at the tail of the batch a resume probes. One held twin does not
// make the probe point held.
func TestDedupTwinAtTheProbePoint(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	hist := hubArchive(t, cat, TableHistory)
	store := &replicate.MemCursorStore{}
	rec := func(n int) *classad.ClassAd { return histAt(t, "ap1", n, 1_700_000_000+int64(n)) }

	// A first process commits c0, appends 1 and 2, and crashes.
	s := newHistSink(t, hist, "ap1", store, NewMetrics())
	apply(t, s, reset(), synced("c0"), rec2(upsert("r", rec(1)), "c1"), rec2(upsert("r", rec(2)), "c2"))

	// The stream is 1, 2, 2', 3. The restarted hub resumes at c0; the batch tail is the twin 2'.
	s = newHistSink(t, hist, "ap1", store, NewMetrics())
	s.BeginSession()
	batchOf(s, rec(1), 3)
	apply(t, s, rec2(upsert("r", rec(1)), "c1"), rec2(upsert("r", rec(2)), "c2"), rec2(upsert("r", rec(2)), "c3"),
		rec2(upsert("r", rec(3)), "c4"), synced("c4"))
	s.EndSession()

	if n := countArchive(t, hist, `ClusterId == 2`); n != 2 {
		t.Errorf("hub holds %d copies of a record the stream holds twice, want 2", n)
	}
	if n := countArchive(t, hist, `true`); n != 4 {
		t.Errorf("hub holds %d records, want 4", n)
	}
}

func rec2(c replicate.Change, cur string) replicate.Change {
	c.Cursor = []byte(cur)
	return c
}

// TestDedupExactPastTheIdentityBudget: a Reset replay of an AP whose identities do not fit the
// hub's budget checks every record with a probe instead, and a crash in the middle of it recovers
// exactly too.
func TestDedupExactPastTheIdentityBudget(t *testing.T) {
	const n = probeBudget + 64
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	hist := hubArchive(t, cat, TableHistory)
	recs := make([]replicate.Change, n)
	for i := range recs {
		recs[i] = replicate.Change{Kind: replicate.KindUpsert, Ad: histAt(t, "x", i, 1_700_000_000+int64(i)),
			Cursor: []byte("c" + strconv.Itoa(i+1))}
	}
	for _, k := range []int{0, probeBudget / 2, probeBudget + 5, n - 3} {
		schedd := fmt.Sprintf("ap-budget-%d.example.org", k)
		d := &exactDriver{t: t, a: hist, table: TableHistory, schedd: schedd, store: &replicate.MemCursorStore{},
			recs: recs, clock: time.Unix(1_700_000_000, 0), flushEvery: 40, m: NewMetrics()}
		small := func(s *archiveSink) *archiveSink {
			s.budget, s.identityChunk = newIdentityBudget(16), 8
			return s
		}
		// The hub holds the stream's first half from an earlier life of the spoke.
		for _, c := range recs[:n/2] {
			ad := c.Ad
			ad.InsertAttrString(ScheddNameAttr, schedd)
			if err := hist.Append(ad); err != nil {
				t.Fatal(err)
			}
		}
		// The spoke replays everything; the hub crashes k records in.
		s := small(d.sink())
		s.BeginSession()
		if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
			t.Fatal(err)
		}
		if err := d.deliver(s, 0, k); err != nil {
			t.Fatal(err)
		}
		if k > probeBudget && !s.setGaveUp {
			t.Fatalf("crash at %d: the identity set fit a budget of 16", k)
		}
		d.recover(small(d.sink()))
		d.check(fmt.Sprintf("crash at %d", k))
	}
}

// TestCleanResumeProbesNothing: a stream that reconnects after a clean session end resumes with
// nothing to deduplicate, and must not pay probes to find that out -- while the first session after
// a restart, which cannot know that, still probes.
func TestCleanResumeProbesNothing(t *testing.T) {
	a := exactArchive(t, TableHistory)
	d := &exactDriver{t: t, a: a, table: TableHistory, schedd: "ap-clean.example.org",
		store: &replicate.MemCursorStore{}, recs: exactStream(t, TableHistory), clock: time.Unix(1_700_000_000, 0),
		flushEvery: 4, m: NewMetrics()}
	s := d.sink()
	s.BeginSession()
	if err := s.Apply(replicate.Change{Kind: replicate.KindReset}); err != nil {
		t.Fatal(err)
	}
	if err := d.deliver(s, 0, 10); err != nil {
		t.Fatal(err)
	}
	d.synced(s, 10)
	d.endSession(s)
	before := tableTotal(d.m.DedupProbes, TableHistory)
	for _, stop := range []int{15, 20, 25} {
		s.BeginSession()
		if err := d.deliver(s, resumeFrom(t, s.Cursor()), stop); err != nil {
			t.Fatal(err)
		}
		d.endSession(s)
	}
	if got := tableTotal(d.m.DedupProbes, TableHistory) - before; got != 0 {
		t.Errorf("%v probes over three clean reconnects, want 0", got)
	}
	if s.cleanResumes != 3 {
		t.Errorf("%d clean resumes, want 3", s.cleanResumes)
	}

	// A restart: the new process cannot know nothing past the cursor is held, and probes.
	s = d.sink()
	d.recover(s)
	if s.cleanResumes != 0 {
		t.Error("the first session after a restart resumed as clean")
	}
	if tableTotal(d.m.DedupProbes, TableHistory) == before {
		t.Error("the first session after a restart made no probe")
	}
	d.check("clean resumes")
}

// TestResumeKeepsACheckpointAfterTheCursor: a crash commits the cursor between two CHECKPOINT epoch
// records of one run instance, which share an identity, and the restarted hub resumes there. The
// second one is new. A resume used to check it by counting the identity's copies in the hub, found
// the first one -- which lies before the cursor and is never re-delivered -- and dropped it.
func TestResumeKeepsACheckpointAfterTheCursor(t *testing.T) {
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	ep := hubArchive(t, cat, TableEpochHistory)
	store := &replicate.MemCursorStore{}
	sink := func() *archiveSink {
		s, err := newArchiveSink(context.Background(), ep, TableEpochHistory, "ap1", store, NewMetrics(), discard, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := sink()
	apply(t, s, reset(), liveChange(checkpointRec(t, 1), "c1"))
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	// The hub crashes; a new process resumes from c1.
	s = sink()
	s.BeginSession()
	apply(t, s, liveChange(checkpointRec(t, 2), "c2"), synced("c2"))
	s.EndSession()
	if n := countArchive(t, ep, `EpochAdType == "CHECKPOINT"`); n != 2 {
		t.Fatalf("hub holds %d CHECKPOINT records of a run instance that wrote 2, want 2", n)
	}
}
