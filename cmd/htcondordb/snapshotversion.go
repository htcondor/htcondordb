package main

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/htcondor/golang-htcondor/config"
)

// snapshotWriteVersion reads HTCONDORDB_SNAPSHOT_WRITE_VERSION: unset or empty is 0, the latest
// format. Anything else must be a whole number, and server.New refuses one that is not a format
// this build writes. A value that does not parse is an error rather than 0: the setting exists to
// keep older builds able to read this node's snapshots and raft log, and a typo that quietly
// selected the latest format would undo that.
func snapshotWriteVersion(cfg *config.Config) (int, error) {
	raw := strings.TrimSpace(getStr(cfg, "HTCONDORDB_SNAPSHOT_WRITE_VERSION"))
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("HTCONDORDB_SNAPSHOT_WRITE_VERSION = %q is not a format version (want 1 or 2, or unset for the latest)", raw)
	}
	return v, nil
}

// raftWireWrites reads HTCONDORDB_RAFT_WIRE_WRITES: whether a consistent node puts wire records in
// the raft log. Unset is true. A value that is not a boolean is an error, for the reason
// snapshotWriteVersion gives: it is set to keep older members' replicas the same as the rest.
func raftWireWrites(cfg *config.Config) (bool, error) {
	raw := strings.ToLower(strings.TrimSpace(getStr(cfg, "HTCONDORDB_RAFT_WIRE_WRITES")))
	switch raw {
	case "":
		return true, nil
	case "true", "yes", "t", "1":
		return true, nil
	case "false", "no", "f", "0":
		return false, nil
	}
	return false, fmt.Errorf("HTCONDORDB_RAFT_WIRE_WRITES = %q is not true or false", raw)
}
