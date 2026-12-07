package main

import (
	"strings"
	"testing"

	"github.com/htcondor/golang-htcondor/config"
)

func TestSnapshotWriteVersionSetting(t *testing.T) {
	for _, tc := range []struct {
		body    string
		want    int
		wantErr bool
	}{
		{"", 0, false},
		{"HTCONDORDB_SNAPSHOT_WRITE_VERSION =\n", 0, false},
		{"HTCONDORDB_SNAPSHOT_WRITE_VERSION = 1\n", 1, false},
		{"HTCONDORDB_SNAPSHOT_WRITE_VERSION = 2\n", 2, false},
		// server.New refuses a number that is not a format; parsing passes it through.
		{"HTCONDORDB_SNAPSHOT_WRITE_VERSION = 7\n", 7, false},
		// A value that does not parse is not quietly the latest format.
		{"HTCONDORDB_SNAPSHOT_WRITE_VERSION = one\n", 0, true},
		{"HTCONDORDB_SNAPSHOT_WRITE_VERSION = 1x\n", 0, true},
	} {
		cfg, err := config.NewFromReaderWithOptions(strings.NewReader(tc.body), config.ConfigOptions{Subsystem: "HTCONDORDB"})
		if err != nil {
			t.Fatal(err)
		}
		got, err := snapshotWriteVersion(cfg)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("%q: got %d, %v; want %d, error %v", tc.body, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestRaftWireWritesSetting(t *testing.T) {
	for _, tc := range []struct {
		body    string
		want    bool
		wantErr bool
	}{
		{"", true, false},
		{"HTCONDORDB_RAFT_WIRE_WRITES = true\n", true, false},
		{"HTCONDORDB_RAFT_WIRE_WRITES = False\n", false, false},
		{"HTCONDORDB_RAFT_WIRE_WRITES = 0\n", false, false},
		{"HTCONDORDB_RAFT_WIRE_WRITES = off\n", false, true},
	} {
		cfg, err := config.NewFromReaderWithOptions(strings.NewReader(tc.body), config.ConfigOptions{Subsystem: "HTCONDORDB"})
		if err != nil {
			t.Fatal(err)
		}
		got, err := raftWireWrites(cfg)
		if (err != nil) != tc.wantErr || (err == nil && got != tc.want) {
			t.Errorf("%q: got %v, %v; want %v, error %v", tc.body, got, err, tc.want, tc.wantErr)
		}
	}
}
