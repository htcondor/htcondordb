package schedule

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/repl"
)

// putTokenlessMeta writes schedule_meta as v0.33 and v0.34 wrote it: no token.
func (f *fixture) putTokenlessMeta() {
	f.t.Helper()
	meta, err := f.cat.CreateTable(MetaTable)
	if err != nil {
		f.t.Fatal(err)
	}
	m := classad.New()
	m.InsertAttr(AttrFormat, rowFormat)
	m.InsertAttrString("Table", repl.ScheduleTable)
	putTime(m, AttrCreatedAt, time.Unix(1700000000, 0))
	tx := meta.Begin()
	tx.NewClassAd(metaKey, m)
	if err := tx.Commit(); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) putV034Schedule() {
	f.t.Helper()
	f.putForeignRow("daily_rollup", map[string]any{AttrFormat: 1, AttrName: "daily_rollup", AttrEvery: 3600,
		AttrEveryText: "1h", AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs", AttrDialect: "classad",
		AttrCreatedBy: "admin@pool", AttrRuns: 7})
}

// After an upgrade from v0.33/v0.34 the table is not run, says why and what to do, and ADOPT
// SCHEDULES takes it with its definitions and status, no restart; a restart keeps it.
func TestAdoptSchedulesAfterUpgrade(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putTokenlessMeta()
	f.putV034Schedule()
	f.close()
	f.open()
	class, reason := f.sched.AdoptionState()
	if class != NotAdoptedNoToken || !strings.Contains(reason, "ADOPT SCHEDULES") {
		t.Fatalf("after the upgrade: class %q, reason %q", class, reason)
	}
	f.tick(0)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("%d runs before adoption", n)
	}
	if _, err := f.create("other", "1h", rollup); err == nil || !strings.Contains(err.Error(), "ADOPT SCHEDULES") {
		t.Fatalf("CREATE before adoption: %v", err)
	}

	note, err := f.sched.Adopt("admin@test")
	if err != nil || !strings.Contains(note, "1 schedule") {
		t.Fatalf("ADOPT SCHEDULES: %q, %v", note, err)
	}
	if s := f.snap("daily_rollup"); s.Runs != 7 || s.Unusable != "" {
		t.Fatalf("adopted schedule lost its status or is unusable: %+v", s)
	}
	f.tick(time.Minute)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("%d runs at adoption; the first run is one interval later", n)
	}
	f.tick(time.Hour)
	if n := f.runs.Load(); n != 1 {
		t.Fatalf("%d runs one interval after adoption, want 1", n)
	}
	f.close()
	f.open()
	if reason := f.sched.Adoptable(); reason != "" {
		t.Fatalf("after a restart: %s", reason)
	}
}

// A held table's rows can be dropped without adopting the table, and an adopted row does not run
// at the moment of adoption -- so a row the administrator means to discard never runs.
func TestHeldRowsCanBeDroppedWithoutRunning(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putTokenlessMeta()
	f.putV034Schedule()
	f.putForeignRow("unwanted", map[string]any{AttrFormat: 1, AttrName: "unwanted", AttrEvery: 3600,
		AttrStatement: `INSERT INTO daily SELECT Day, Owner, COUNT(*) AS Jobs FROM jobs GROUP BY Day, Owner`,
		AttrTarget:    "daily", AttrSource: "jobs", AttrDialect: "classad"})
	if _, err := f.sched.Drop("unwanted"); err != nil {
		t.Fatalf("DROP SCHEDULE on the held table: %v", err)
	}
	if class, _ := f.sched.AdoptionState(); class != NotAdoptedNoToken {
		t.Fatalf("dropping a row adopted the table (class %q)", class)
	}
	if _, err := f.sched.Adopt("admin@test"); err != nil {
		t.Fatal(err)
	}
	f.tick(0) // the daemon's ticker fires before the administrator's next command
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("%d runs at the moment of adoption", n)
	}
	if _, err := f.sched.Drop("daily_rollup"); err != nil {
		t.Fatal(err)
	}
	f.tick(2 * time.Hour)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("dropped rows ran %d time(s)", n)
	}
}

// A table with no schedule_meta record was writable by any session until now; it is not adopted.
func TestForeignTableIsNotAdoptable(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putV034Schedule() // no schedule_meta record at all
	if _, err := f.sched.Adopt("admin@test"); err == nil || !strings.Contains(err.Error(), "cannot be adopted") {
		t.Fatalf("ADOPT SCHEDULES of a foreign table: %v", err)
	}
	f.tick(0)
	if n := f.runs.Load(); n != 0 {
		t.Fatalf("a foreign table's row ran (%d runs)", n)
	}
}

// ADOPT SCHEDULES is refused on a node that does not run schedules, and says when there is
// nothing to adopt.
func TestAdoptSchedulesRefusals(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	if _, err := f.sched.Adopt("a"); err == nil || !strings.Contains(err.Error(), "no schedules table") {
		t.Fatalf("with no table: %v", err)
	}
	f.putTokenlessMeta()
	f.putV034Schedule()
	f.active.Store(false)
	if _, err := f.sched.Adopt("a"); err == nil {
		t.Fatal("a node that does not run schedules adopted the table")
	}
}

// A lost, emptied, damaged or unreadable trust file stops the scheduler's own schedules; the
// reason names the file and the remedy, and ADOPT SCHEDULES brings them back.
func TestTrustFileProblems(t *testing.T) {
	for _, mode := range []string{"empty", "damaged", "unreadable", "deleted"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "unreadable" && os.Geteuid() == 0 {
				t.Skip("mode 000 does not stop root reading the file")
			}
			f := newFixture(t)
			f.mustCreate("daily_rollup", "1h", rollup)
			f.close()
			p := filepath.Join(f.stateDir, trustFile)
			var err error
			switch mode {
			case "empty":
				err = os.WriteFile(p, nil, 0o600)
			case "damaged":
				var b []byte
				if b, err = os.ReadFile(p); err == nil {
					err = os.WriteFile(p, b[:10], 0o600)
				}
			case "unreadable":
				err = os.Chmod(p, 0)
			case "deleted":
				err = os.Remove(p)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(p, 0o600) })
			f.open()
			class, reason := f.sched.AdoptionState()
			if class != NotAdoptedTrustFile || !strings.Contains(reason, p) || !strings.Contains(reason, "ADOPT SCHEDULES") {
				t.Fatalf("class %q, reason %q", class, reason)
			}
			_ = os.Chmod(p, 0o600)
			if _, err := f.sched.Adopt("admin@test"); err != nil {
				t.Fatal(err)
			}
			f.tick(time.Hour)
			if n := f.runs.Load(); n != 1 {
				t.Fatalf("%d runs one interval after ADOPT SCHEDULES, want 1", n)
			}
		})
	}
}

// The trust store writes only tokens, and a restart reads back what it wrote.
func TestTrustStoreRoundTrip(t *testing.T) {
	dir := t.TempDir()
	ts := NewTrustStore(dir)
	if err := ts.Set("not-a-token"); err == nil {
		t.Fatal("a malformed token was accepted")
	}
	if p := ts.Problem(); !strings.Contains(p, "does not exist") {
		t.Fatalf("Problem with no file = %q", p)
	}
	tok, err := newToken()
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.Set(tok); err != nil {
		t.Fatal(err)
	}
	again := NewTrustStore(dir)
	if again.Token() != tok || again.Problem() != "" {
		t.Fatalf("read back %q (problem %q), want %q", again.Token(), again.Problem(), tok)
	}
	if _, err := os.Stat(filepath.Join(dir, trustFile+".tmp")); !os.IsNotExist(err) {
		t.Fatalf("the temporary file was left behind: %v", err)
	}
}

// A restore vouches only for a schedule_meta record it brought back. A snapshot without that
// table leaves the record that was there before (here, one no daemon wrote) untrusted.
func TestVouchRestoredIgnoresRecordNotInSnapshot(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putTokenlessMeta()
	f.putForeignRow("forged", map[string]any{AttrFormat: 1, AttrName: "forged", AttrEvery: 3600,
		AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs", AttrDialect: "classad"})
	other, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	if _, err := other.CreateTable("jobs"); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := other.Snapshot(&buf); err != nil {
		t.Fatal(err)
	}
	if err := f.sched.cfg.Trust.SetAsideForRestore(f.cat); err != nil {
		t.Fatal(err)
	}
	if err := f.cat.Restore(&buf); err != nil {
		t.Fatal(err)
	}
	if err := f.sched.cfg.Trust.FinishRestore(f.cat); err != nil {
		t.Fatal(err)
	}
	if reason := f.sched.Adoptable(); reason == "" {
		t.Fatal("a schedule_meta record the snapshot did not hold was vouched for")
	}
	if !f.sched.HasMetaRecord() {
		t.Fatal("the record set aside for the restore was not put back")
	}
}

// Restoring the daemon's own snapshot heals a lost trust file, though the restored record is the
// same as the one already there.
func TestRestoringOwnSnapshotHealsTrustFile(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	// On one line: a statement spanning lines does not survive a catalog snapshot (the restore
	// cannot parse the row), which is a separate problem.
	f.mustCreate("daily_rollup", "1h", strings.Join(strings.Fields(rollup), " "))
	var buf bytes.Buffer
	if err := f.cat.Snapshot(&buf); err != nil {
		t.Fatal(err)
	}
	f.close()
	if err := os.Remove(filepath.Join(f.stateDir, trustFile)); err != nil {
		t.Fatal(err)
	}
	f.open()
	if class, _ := f.sched.AdoptionState(); class != NotAdoptedTrustFile {
		t.Fatalf("with the trust file gone: class %q", class)
	}
	if err := f.sched.cfg.Trust.SetAsideForRestore(f.cat); err != nil {
		t.Fatal(err)
	}
	if err := f.cat.Restore(&buf); err != nil {
		t.Fatal(err)
	}
	if err := f.sched.cfg.Trust.FinishRestore(f.cat); err != nil {
		t.Fatal(err)
	}
	if reason := f.sched.Adoptable(); reason != "" {
		t.Fatalf("after restoring the daemon's own snapshot: %s", reason)
	}
}

// A daemon that stops during a restore puts the set-aside schedule_meta record back at its next
// start: its own table stays its own, not foreign.
func TestRestoreInterruptedPutsRecordBack(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.mustCreate("daily_rollup", "1h", rollup)
	if err := f.sched.cfg.Trust.SetAsideForRestore(f.cat); err != nil {
		t.Fatal(err)
	}
	f.close() // the daemon stops before the restore finishes
	f.open()
	if err := f.sched.cfg.Trust.RecoverSetAside(f.cat); err != nil {
		t.Fatal(err)
	}
	if class, reason := f.sched.AdoptionState(); class != "" {
		t.Fatalf("after the interrupted restore: %s: %s", class, reason)
	}
	if _, err := os.Stat(filepath.Join(f.stateDir, heldFile)); !os.IsNotExist(err) {
		t.Fatalf("the set-aside copy was left behind: %v", err)
	}
}

// DROP SCHEDULE on a held table removes every row of that name.
func TestDropHeldRemovesEveryRowOfTheName(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.putTokenlessMeta()
	for _, key := range []string{"a", "b"} {
		f.putForeignRow(key, map[string]any{AttrFormat: 1, AttrName: "twin", AttrEvery: 3600,
			AttrStatement: rollup, AttrTarget: "daily", AttrSource: "jobs", AttrDialect: "classad"})
	}
	if _, err := f.sched.Drop("twin"); err != nil {
		t.Fatal(err)
	}
	if n := f.rowCount(repl.ScheduleTable); n != 0 {
		t.Fatalf("%d rows named twin left", n)
	}
}
