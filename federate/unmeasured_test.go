package federate

import (
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db/replicate"

	"github.com/htcondor/htcondordb/scheddsync"
	"github.com/htcondor/htcondordb/syncstatus"
)

// TestUnmeasuredReason: a heartbeat that arrives on time without SpokeLagSeconds was reported as
// "no heartbeat with a measured lag received yet", which reads as a spoke that is not
// heartbeating. The reason must name the spoke source whose lag is missing, and its error when the
// spoke sends one.
func TestUnmeasuredReason(t *testing.T) {
	now := time.Unix(1_796_483_340, 0)
	// A production row: job queue and history caught up, the epoch source never read.
	const live = `EpochCaughtUp = false; EpochGapDetected = false; EpochLagBytes = 4096;
		HeartbeatIntervalSeconds = 5; HeartbeatSeq = 302857; HeartbeatTime = 1796483332;
		HistoryCaughtUp = true; HistoryGapDetected = false; HistoryLagBytes = 0; HistoryLagSeconds = 1;
		HistoryLastSyncTime = 1796483330; HubReceivedTime = 1796483332;
		JobQueueCaughtUp = true; JobQueueLagBytes = 0; JobQueueLagSeconds = 1; JobQueueLastSyncTime = 1796483330`
	for _, tc := range []struct {
		name, row string
		want      string
	}{
		{"no row", "", "no heartbeat received yet"},
		{"not stamped live", `SpokeLagSeconds = 1`, "no live heartbeat received yet"},
		{"epoch never caught up", live,
			"the spoke cannot measure its lag: the epoch history file has not been caught up since the spoke started"},
		{"epoch failing", live + `; EpochLastError = "read /spool/epoch_history: is a directory"`,
			"the spoke cannot measure its lag: syncing the epoch history file fails: read /spool/epoch_history: is a directory"},
		{"job queue missing", `HubReceivedTime = 1796483332; JobQueueFilePresent = false; HistoryFilePresent = false`,
			"the spoke cannot measure its lag: the job queue log does not exist"},
		{"negative lag", `HubReceivedTime = 1796483332; SpokeLagSeconds = -1`, "the spoke's heartbeat carries a negative lag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got string
			if tc.row == "" {
				got = unmeasuredReason(nil, now)
			} else {
				row := parseAd(t, tc.row)
				if _, ok := staleness(row, now); ok {
					t.Fatal("staleness known; the case is not one unmeasuredReason explains")
				}
				got = unmeasuredReason(row, now)
			}
			if got != tc.want {
				t.Errorf("reason = %q\nwant      %q", got, tc.want)
			}
		})
	}
}

// TestHeartbeatWithoutLagReason: through the state pass, a source heartbeating on time whose spoke
// cannot measure its lag is stale with a reason naming the source, not "no heartbeat".
func TestHeartbeatWithoutLagReason(t *testing.T) {
	clock := &testClock{t: time.Unix(1_800_000_000, 0)}
	disc := &fakeDiscovery{}
	disc.set(members("ap1"))
	cat := openCatalog(t, t.TempDir())
	t.Cleanup(func() { _ = cat.Close() })
	ss := mustTable(t, cat, TableSyncStatus)
	hub := startHub(t, Config{Catalog: cat, Discovery: disc, Dial: unreachable, Now: clock.now, FreshThreshold: 60 * time.Second})
	defer hub.stop(t)

	sink, err := newTableSink(ss, TableSyncStatus, "ap1", &replicate.MemCursorStore{}, NewMetrics(), clock.now, nil)
	if err != nil {
		t.Fatal(err)
	}
	apply(t, sink, reset(), synced("c"))
	now := clock.now()
	row := syncstatus.BuildAd(syncstatus.Row{
		ScheddName: "ap1", Seq: 1, Now: now, Interval: 5 * time.Second,
		Sources: []scheddsync.SyncStatus{
			{Kind: "job_queue.log", CaughtUp: true, LastSync: now},
			{Kind: "job_epoch", LagBytes: 4096, LastError: "read /spool/epoch_history: is a directory"},
		},
	})
	apply(t, sink, upsert("status", row))
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the reason names the failing source", func() bool {
		row, ok := sourceRow(cat, "ap1")
		if !ok {
			return false
		}
		st, _ := row.EvaluateAttrString("State")
		reason, _ := row.EvaluateAttrString("Reason")
		return st == StateStale && strings.Contains(reason, "syncing the epoch history file fails: read /spool/epoch_history: is a directory")
	})
}
