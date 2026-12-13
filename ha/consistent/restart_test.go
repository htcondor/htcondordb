package consistent

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
)

// aclNodeConfig is a one-node cluster over cat in dataDir whose table-ACL table is "table_acls".
func aclNodeConfig(cat *db.Catalog, dataDir string) CoordinatorConfig {
	return CoordinatorConfig{
		NodeID: "n1", Advertise: "127.0.0.1:1", Catalog: cat, Dial: noPeers,
		DataDir: dataDir, Bootstrap: true, Timeout: 5 * time.Second,
		FinalizeTable: "table_acls", FinalizeKey: "meta",
		FinalizeMeta: func(n string) *classad.ClassAd {
			a := classad.New()
			a.InsertAttrString("Nonce", n)
			return a
		},
	}
}

func openCatalogAt(t *testing.T, dir string) *db.Catalog {
	t.Helper()
	cat, err := db.OpenCatalog(dir)
	if err != nil {
		t.Fatal(err)
	}
	return cat
}

// TestRecordFileNotInRaftDiscarded: a finalization record file the raft state does not hold -- left
// in a data directory whose raft state was reset, or naming an entry that is not its Finalize -- is
// discarded at start-up, and the leader finalizes through raft. A record raft holds stays across a
// restart.
func TestRecordFileNotInRaftDiscarded(t *testing.T) {
	t.Run("fresh raft state", func(t *testing.T) {
		cat := openCatalogAt(t, t.TempDir())
		defer func() { _ = cat.Close() }()
		dataDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dataDir, recordFileName), []byte(`{"index":999,"nonce":"old"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := NewCoordinator(aclNodeConfig(cat, dataDir))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		if r, ok := c.FinalRecord(); ok {
			t.Errorf("a record the raft state does not hold was taken: %+v", r)
		}
		if _, err := os.Stat(filepath.Join(dataDir, recordFileName)); !os.IsNotExist(err) {
			t.Errorf("the record file is still there: %v", err)
		}
	})

	for _, finalize := range []bool{false, true} {
		name := map[bool]string{false: "entry is not a Finalize", true: "entry is another Finalize"}[finalize]
		t.Run(name, func(t *testing.T) {
			catDir, dataDir := t.TempDir(), t.TempDir()
			cat := openCatalogAt(t, catDir)
			c, err := NewCoordinator(aclNodeConfig(cat, dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.WaitForLeader(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			if finalize {
				err = c.Finalize("0123456789abcdef0123456789abcdef")
			} else {
				err = c.Apply(NewBatch().NewClassAdIn("jobs", "j1", `A = 1`))
			}
			if err != nil {
				t.Fatal(err)
			}
			idx := c.raft.LastIndex()
			_ = c.Close()
			_ = cat.Close()
			if err := os.WriteFile(filepath.Join(dataDir, recordFileName), []byte(fmt.Sprintf(`{"index":%d,"nonce":"old"}`, idx)), 0o600); err != nil {
				t.Fatal(err)
			}
			cat = openCatalogAt(t, catDir)
			defer func() { _ = cat.Close() }()
			c, err = NewCoordinator(aclNodeConfig(cat, dataDir))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if r, ok := c.FinalRecord(); ok && r.Nonce == "old" {
				t.Errorf("a record naming entry %d, which is not its Finalize, was taken: %+v", idx, r)
			}
		})
	}

	t.Run("raft holds it", func(t *testing.T) {
		catDir, dataDir := t.TempDir(), t.TempDir()
		cat := openCatalogAt(t, catDir)
		c, err := NewCoordinator(aclNodeConfig(cat, dataDir))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.WaitForLeader(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		if err := c.Finalize("0123456789abcdef0123456789abcdef"); err != nil {
			t.Fatal(err)
		}
		_ = c.Close()
		_ = cat.Close()
		cat = openCatalogAt(t, catDir)
		defer func() { _ = cat.Close() }()
		c, err = NewCoordinator(aclNodeConfig(cat, dataDir))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		if r, ok := c.FinalRecord(); !ok || r.Nonce != "0123456789abcdef0123456789abcdef" {
			t.Errorf("the record raft holds was not kept: %+v, %v", r, ok)
		}
	})
}

func hasKey(cat *db.Catalog, table, key string) bool {
	d, ok := cat.Table(table)
	if !ok {
		return false
	}
	for _, k := range d.Keys() {
		if k == key {
			return true
		}
	}
	return false
}

// TestRestartCaughtUpAfterReplay: a node restarted with a raft snapshot is not CaughtUp while the
// snapshot raft restored leaves table_acls behind a table written after it; it is CaughtUp once the
// log has replayed, when table_acls holds that table's rule and the finalization record is back --
// whether the snapshot was taken after finalization or before it.
func TestRestartCaughtUpAfterReplay(t *testing.T) {
	for _, snapBeforeFinalize := range []bool{false, true} {
		name := map[bool]string{false: "snapshot after finalization", true: "snapshot before finalization"}[snapBeforeFinalize]
		t.Run(name, func(t *testing.T) {
			catDir, dataDir := t.TempDir(), t.TempDir()
			cat := openCatalogAt(t, catDir)
			c, err := NewCoordinator(aclNodeConfig(cat, dataDir))
			if err != nil {
				t.Fatal(err)
			}
			if !c.CaughtUp() {
				t.Fatal("a new node is not caught up")
			}
			if _, err := c.WaitForLeader(5 * time.Second); err != nil {
				t.Fatal(err)
			}
			if err := c.Apply(NewBatch().NewClassAdIn("jobs", "j1", `A = 1`)); err != nil {
				t.Fatal(err)
			}
			if snapBeforeFinalize {
				if err := c.Snapshot(); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Finalize("0123456789abcdef0123456789abcdef"); err != nil {
				t.Fatal(err)
			}
			if !snapBeforeFinalize {
				if err := c.Snapshot(); err != nil {
					t.Fatal(err)
				}
			}
			b := &Batch{ACL: true}
			b.NewClassAdIn("table_acls", "acl.late", `Table = "late"; Revision = 1`)
			if err := c.Apply(b); err != nil {
				t.Fatal(err)
			}
			if err := c.Apply(NewBatch().NewClassAdIn("late", "secret", `S = "x"`)); err != nil {
				t.Fatal(err)
			}
			// The log ends with an entry the FSM never sees.
			if err := c.Barrier(); err != nil {
				t.Fatal(err)
			}
			_ = c.Close()
			_ = cat.Close()

			cat = openCatalogAt(t, catDir)
			defer func() { _ = cat.Close() }()
			cfg := aclNodeConfig(cat, dataDir)
			told := make(chan struct{}, 4)
			cfg.OnCaughtUp = func() { told <- struct{}{} }
			c, err = NewCoordinator(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			if c.CaughtUp() {
				t.Fatal("caught up before the log replayed")
			}
			// What the restored snapshot left: the late table's row, without its rule (or, from a
			// snapshot before finalization, without the finalization).
			_, final := c.FinalRecord()
			if !hasKey(cat, "late", "secret") || (hasKey(cat, "table_acls", "acl.late") && final) {
				t.Fatal("the restart did not leave the late table's row ahead of its rule")
			}
			select {
			case <-told:
			case <-time.After(15 * time.Second):
				t.Fatal("the node did not catch up")
			}
			if !c.CaughtUp() {
				t.Fatal("told caught up, but CaughtUp is false")
			}
			if !hasKey(cat, "table_acls", "acl.late") {
				t.Error("caught up, but table_acls lacks the late table's rule")
			}
			if r, ok := c.FinalRecord(); !ok || r.Nonce != "0123456789abcdef0123456789abcdef" {
				t.Errorf("caught up, but the finalization record is %+v, %v", r, ok)
			}
			if len(told) != 0 {
				t.Error("OnCaughtUp was called more than once")
			}
		})
	}
}

// TestRestartSnapshotCoversLog: a node whose last snapshot holds every command in its log is caught
// up as soon as raft has restored it.
func TestRestartSnapshotCoversLog(t *testing.T) {
	catDir, dataDir := t.TempDir(), t.TempDir()
	cat := openCatalogAt(t, catDir)
	c, err := NewCoordinator(aclNodeConfig(cat, dataDir))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := c.Apply(NewBatch().NewClassAdIn("jobs", "j1", `A = 1`)); err != nil {
		t.Fatal(err)
	}
	if err := c.Snapshot(); err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	_ = cat.Close()
	cat = openCatalogAt(t, catDir)
	defer func() { _ = cat.Close() }()
	c, err = NewCoordinator(aclNodeConfig(cat, dataDir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if !c.CaughtUp() {
		t.Error("a node whose snapshot holds its whole log is not caught up")
	}
}
