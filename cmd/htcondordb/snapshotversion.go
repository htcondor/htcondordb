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
