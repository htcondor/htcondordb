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
		body  string
		bytes int64
		dur   time.Duration
		bad   []string
	}{
		{body: ""},
		{body: "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES = 16 MiB\nHTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS = 1m\n",
			bytes: 16 << 20, dur: time.Minute},
		{body: "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES = 0\nHTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS = 0\n",
			bytes: -1, dur: -time.Second},
		{body: "HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES = lots\nHTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS = soon\n",
			bad: []string{"HTCONDORDB_SCHEDDSYNC_PASS_MAX_BYTES", "HTCONDORDB_SCHEDDSYNC_PASS_MAX_SECONDS"}},
	} {
		cfg, err := config.NewFromReaderWithOptions(strings.NewReader(tc.body), config.ConfigOptions{Subsystem: "HTCONDORDB"})
		if err != nil {
			t.Fatal(err)
		}
		b, d, bad := scheddSyncPassBounds(cfg)
		if b != tc.bytes || d != tc.dur {
			t.Errorf("%q: got %d/%v, want %d/%v", tc.body, b, d, tc.bytes, tc.dur)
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
