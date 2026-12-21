package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/htcondor/golang-htcondor/config"
)

// Unset takes the syncer's defaults (0); a configured 0 turns the bound off (-1); a value that
// does not parse is reported and treated as unset.
func TestScheddSyncPassBounds(t *testing.T) {
	for _, tc := range []struct {
		body    string
		bytes   int64
		dur     time.Duration
		percent int
		bad     []string
	}{
		{body: ""},
		{body: "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES = 16 MiB\nHTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS = 1m\n" +
			"HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT = 250\n",
			bytes: 16 << 20, dur: time.Minute, percent: 250},
		{body: "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES = 0\nHTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS = 0\n" +
			"HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT = 0\n",
			bytes: -1, dur: -time.Second, percent: -1},
		{body: "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES = lots\nHTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS = soon\n" +
			"HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT = 50%\n",
			bad: []string{"HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES", "HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS",
				"HTCONDORDB_SCHEDDSYNC_DRAIN_MAX_PERCENT"}},
	} {
		cfg, err := config.NewFromReaderWithOptions(strings.NewReader(tc.body), config.ConfigOptions{Subsystem: "HTCONDORDB"})
		if err != nil {
			t.Fatal(err)
		}
		b, d, p, bad := scheddSyncPassBounds(cfg)
		if b != tc.bytes || d != tc.dur || p != tc.percent {
			t.Errorf("%q: got %d/%v/%d, want %d/%v/%d", tc.body, b, d, p, tc.bytes, tc.dur, tc.percent)
		}
		var keys []string
		for _, e := range bad {
			keys = append(keys, e[:strings.Index(e, "=")])
		}
		if !slices.Equal(keys, tc.bad) {
			t.Errorf("%q: bad = %v, want %v", tc.body, keys, tc.bad)
		}
	}
}
