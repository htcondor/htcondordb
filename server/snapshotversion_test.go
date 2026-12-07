package server

import (
	"bytes"
	"testing"

	"github.com/PelicanPlatform/classad/db"
)

// Config.SnapshotWriteVersion reaches the catalog: a pinned version 1 writes the format a build
// predating version 2 reads, and a number that is no format refuses to start.
func TestSnapshotWriteVersionReachesCatalog(t *testing.T) {
	for _, tc := range []struct {
		version int
		magic   string
	}{
		{0, "CADBSNP2"},
		{db.SnapshotFormatV1, "CADBSNP1"},
		{db.SnapshotFormatV2, "CADBSNP2"},
	} {
		svc, err := New(Config{Dir: t.TempDir(), Authorize: func(_, _, _ string) bool { return true }, DisableMaintenance: true, SnapshotWriteVersion: tc.version})
		if err != nil {
			t.Fatal(err)
		}
		if svc.SnapshotWriteVersion() != tc.version {
			t.Errorf("SnapshotWriteVersion() = %d, want %d", svc.SnapshotWriteVersion(), tc.version)
		}
		var buf bytes.Buffer
		if err := svc.Catalog().Snapshot(&buf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(buf.Bytes(), []byte(tc.magic)) {
			t.Errorf("version %d: snapshot does not hold %s", tc.version, tc.magic)
		}
		_ = svc.Close()
	}
	if _, err := New(Config{Dir: t.TempDir(), Authorize: func(_, _, _ string) bool { return true }, DisableMaintenance: true, SnapshotWriteVersion: 7}); err == nil {
		t.Error("New accepted snapshot format 7")
	}
}
