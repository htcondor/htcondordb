package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/collections/vm"
	"github.com/PelicanPlatform/classad/db"
)

// copySealedSegments copies the n lowest-numbered sealed segments of the shard to new file
// numbers above the highest, returning the originals.
func copySealedSegments(t *testing.T, adir string, n int) []string {
	t.Helper()
	shardDir := filepath.Join(adir, "0")
	names, _ := filepath.Glob(filepath.Join(shardDir, "seg-*.dat"))
	type segFile struct {
		path string
		num  uint64
		dict uint32
	}
	var sealed []segFile
	var hi uint64
	for _, p := range names {
		var num uint64
		var d uint32
		if _, err := fmt.Sscanf(filepath.Base(p), "seg-%d.d%d.dat", &num, &d); err != nil {
			continue
		}
		hi = max(hi, num)
		if _, err := os.Stat(p + ".idx"); err == nil {
			sealed = append(sealed, segFile{p, num, d})
		}
	}
	sort.Slice(sealed, func(a, b int) bool { return sealed[a].num < sealed[b].num })
	if len(sealed) < n {
		t.Fatalf("fixture: %d sealed segments; want %d", len(sealed), n)
	}
	var origs []string
	for _, sf := range sealed[:n] {
		b, err := os.ReadFile(sf.path)
		if err != nil {
			t.Fatal(err)
		}
		hi++
		if err := os.WriteFile(filepath.Join(shardDir, fmt.Sprintf("seg-%d.d%d.dat", hi, sf.dict)), b, 0o644); err != nil {
			t.Fatal(err)
		}
		origs = append(origs, sf.path)
	}
	return origs
}

// applyTwo quarantines two copied segments and returns the manifest.
func applyTwo(t *testing.T) (dbDir, adir, mpath string, m *quarantineManifest) {
	t.Helper()
	dbDir, adir = buildAuditArchive(t, 400, func(i int) *classad.ClassAd { return qtRow(i, "", "") })
	copySealedSegments(t, adir, 2)
	if _, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true}); err != nil {
		t.Fatal(err)
	}
	ms, _ := filepath.Glob(filepath.Join(adir, "quarantine", "copies-*.json"))
	if len(ms) != 1 {
		t.Fatalf("manifests %v", ms)
	}
	m, err := readManifest(ms[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Segments) != 2 || len(m.Segments[0].Moves) < 2 {
		t.Fatalf("fixture: manifest %+v; want two segments, each with its sidecar", m.Segments)
	}
	return dbDir, adir, ms[0], m
}

func moveBack(t *testing.T, moves ...manifestMove) {
	t.Helper()
	for _, mv := range moves {
		if err := os.Rename(mv.To, mv.From); err != nil {
			t.Fatal(err)
		}
	}
}

func setState(t *testing.T, path string, m *quarantineManifest, state string) {
	t.Helper()
	m.State = state
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o640); err != nil {
		t.Fatal(err)
	}
}

func mustExist(t *testing.T, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s: %v", p, err)
		}
	}
}

func identityTotal(t *testing.T, dbDir string) int {
	t.Helper()
	n := 0
	for _, c := range identityCounts(t, dbDir) {
		n += c
	}
	return n
}

// TestQuarantineCopiesRestoreAfterInterruptedQuarantine: -apply stopped after the first segment
// moved, leaving the manifest "planned" and listing both. The restore puts back the one that
// moved and reports the other as in place.
func TestQuarantineCopiesRestoreAfterInterruptedQuarantine(t *testing.T) {
	dbDir, _, mpath, m := applyTwo(t)
	moveBack(t, m.Segments[1].Moves...)
	setState(t, mpath, m, manifestPlanned)
	out, err := runQC(t, dbDir, quarantineArgs{restore: mpath, apply: true})
	if err != nil {
		t.Fatalf("restore of a partly applied quarantine: %v", err)
	}
	for _, s := range m.Segments {
		for _, mv := range s.Moves {
			mustExist(t, mv.From)
		}
	}
	if !strings.Contains(out, "1 segment(s) to move back, 2 file(s) already in place") {
		t.Error("the output does not say what was already in place")
	}
	if m2, _ := readManifest(mpath); m2 == nil || m2.State != manifestRestored {
		t.Errorf("manifest state %v", m2)
	}
	if n := identityTotal(t, dbDir); n == 400 {
		t.Error("the restored segments are not back in the archive")
	}
}

// TestQuarantineCopiesRestoreResumes: a restore stopped after the first segment went back;
// running it again finishes the second.
func TestQuarantineCopiesRestoreResumes(t *testing.T) {
	dbDir, _, mpath, m := applyTwo(t)
	moveBack(t, m.Segments[0].Moves...)
	setState(t, mpath, m, manifestRestoring)
	if _, err := runQC(t, dbDir, quarantineArgs{restore: mpath, apply: true}); err != nil {
		t.Fatalf("resumed restore: %v", err)
	}
	mustExist(t, m.Segments[1].From)
}

// TestQuarantineCopiesRestoreMovesALeftBehindSidecar: a restore stopped after a segment file
// went back and before its .idx did. The segment is in place; the sidecar still moves.
func TestQuarantineCopiesRestoreMovesALeftBehindSidecar(t *testing.T) {
	dbDir, _, mpath, m := applyTwo(t)
	moveBack(t, m.Segments[0].Moves[0])
	out, err := runQC(t, dbDir, quarantineArgs{restore: mpath, apply: true})
	if err != nil {
		t.Fatal(err)
	}
	mustExist(t, m.Segments[0].Moves[1].From, m.Segments[1].From)
	if !strings.Contains(out, "moved "+m.Segments[0].Moves[1].To) {
		t.Error("the sidecar's move is not reported")
	}
}

// TestQuarantineCopiesRestoreRefusesAmbiguousFiles: a file both in quarantine/ and in place,
// or in neither, refuses the whole restore before anything moves.
func TestQuarantineCopiesRestoreRefusesAmbiguousFiles(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(t *testing.T, m *quarantineManifest)
		want    string
	}{
		{"both", func(t *testing.T, m *quarantineManifest) {
			b, err := os.ReadFile(m.Segments[1].To)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(m.Segments[1].From, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}, "both in quarantine/"},
		{"neither", func(t *testing.T, m *quarantineManifest) {
			if err := os.Remove(m.Segments[1].Moves[1].To); err != nil {
				t.Fatal(err)
			}
		}, "neither in quarantine/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbDir, adir, mpath, m := applyTwo(t)
			tc.breakIt(t, m)
			before := treeState(t, adir)
			_, err := runQC(t, dbDir, quarantineArgs{restore: mpath, apply: true})
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "nothing was moved") {
				t.Fatalf("err = %v", err)
			}
			if after := treeState(t, adir); after != before {
				t.Error("the refused restore changed the archive")
			}
		})
	}
}

// retrainedCopies builds the re-encoding case through the db API: an archive whose records were
// rewritten under a second dictionary, with the files written under the first put back beside
// them, and the first dictionary back in dicts/. Every record is there twice.
func retrainedCopies(t *testing.T) (dbDir, adir string, n int) {
	t.Helper()
	n = 1500
	dbDir = t.TempDir()
	ccfg := qtCatalogConfig(dbDir)
	cat, err := db.OpenCatalogConfig(ccfg)
	if err != nil {
		t.Fatal(err)
	}
	at, err := cat.CreateArchiveTable("audit", db.ArchiveConfig{SegmentSize: 1 << 14})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if err := at.Append(qtRow(i, fmt.Sprintf("payload %d lorem ipsum dolor sit amet", i), "")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := at.RetrainDict(1000); err != nil {
		t.Fatal(err)
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	adir, err = db.ArchiveDir(ccfg, "audit")
	if err != nil {
		t.Fatal(err)
	}
	gen1 := map[string][]byte{}
	names, _ := filepath.Glob(filepath.Join(adir, "0", "seg-*.dat"))
	for _, p := range names {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		gen1[filepath.Base(p)] = b
	}
	cat, err = db.OpenCatalogConfig(ccfg)
	if err != nil {
		t.Fatal(err)
	}
	at, _ = cat.ArchiveTable("audit")
	if _, err := at.RetrainDict(1000); err != nil {
		t.Fatal(err)
	}
	if at.Rewrite() == 0 {
		t.Fatal("fixture: nothing rewritten")
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	for name, b := range gen1 {
		p := filepath.Join(adir, "0", name)
		if _, err := os.Stat(p); err == nil {
			continue
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	attics, _ := filepath.Glob(filepath.Join(adir, "dicts", "attic", "*.zst"))
	for _, a := range attics {
		b, err := os.ReadFile(a)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(adir, "dicts", filepath.Base(a)), b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(a); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.Remove(filepath.Join(adir, "0", shardSnapshotName))
	if got := identityTotal(t, dbDir); got != 2*n {
		t.Fatalf("fixture: %d rows; want every record twice (%d)", got, 2*n)
	}
	return dbDir, adir, n
}

// TestQuarantineCopiesRestoreAfterTheDaemonRan: the originals under the first dictionary are
// quarantined and the re-encoded copies kept. The daemon then opens the store, which sets the
// first dictionary aside in dicts/attic/ since no segment it loads uses it. The restore brings
// it back with the segments, and the store opens with every record again.
func TestQuarantineCopiesRestoreAfterTheDaemonRan(t *testing.T) {
	dbDir, adir, n := retrainedCopies(t)
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "checked after the move") {
		t.Error("no check after the move")
	}
	ms, _ := filepath.Glob(filepath.Join(adir, "quarantine", "copies-*.json"))
	m, err := readManifest(ms[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Dictionaries) == 0 {
		t.Fatalf("the manifest names no dictionary for %d moved segments", len(m.Segments))
	}
	if got := identityTotal(t, dbDir); got != n { // the daemon runs
		t.Fatalf("%d rows after the quarantine; want %d", got, n)
	}
	for _, id := range m.Dictionaries {
		if _, err := os.Stat(filepath.Join(adir, "dicts", "attic", fmt.Sprintf("%d.zst", id))); err != nil {
			t.Fatalf("fixture: the open did not set dictionary %d aside: %v", id, err)
		}
	}
	out, err = runQC(t, dbDir, quarantineArgs{restore: ms[0]})
	if err != nil {
		t.Fatal(err)
	}
	radir, err := filepath.EvalSymlinks(adir)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "would move "+filepath.Join(radir, "dicts", "attic")) {
		t.Error("the dry run does not report the dictionary's move")
	}
	if _, err := runQC(t, dbDir, quarantineArgs{restore: ms[0], apply: true}); err != nil {
		t.Fatal(err)
	}
	if m, err = readManifest(ms[0]); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(m.Restored, func(mv manifestMove) bool {
		return filepath.Dir(mv.From) == filepath.Join(radir, "dicts", "attic")
	}) {
		t.Errorf("the manifest does not record the dictionary's move: %+v", m.Restored)
	}
	if got := identityTotal(t, dbDir); got != 2*n {
		t.Errorf("%d rows after the restore; want %d", got, 2*n)
	}
}

// TestRestoreQuarantinedReturnsAtticDictionary is the same case through the library alone:
// RestoreQuarantined brings a dictionary Open set aside back from dicts/attic/.
func TestRestoreQuarantinedReturnsAtticDictionary(t *testing.T) {
	dir := t.TempDir()
	opts := collections.ArchiveOptions{Dir: dir, SegmentSize: 1 << 14}
	count := func() (int, error) {
		a, err := collections.OpenArchive(opts)
		if err != nil {
			return 0, err
		}
		defer func() { _ = a.Close() }()
		q, err := vm.Parse("true")
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for range a.Query(q) {
			n++
		}
		return n, nil
	}
	a, err := collections.OpenArchive(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1500 {
		if err := a.Append(qtRow(i, fmt.Sprintf("payload %d lorem ipsum dolor sit amet", i), "")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.RetrainDict(1000); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	gen1 := map[string][]byte{}
	names, _ := filepath.Glob(filepath.Join(dir, "0", "seg-*.dat"))
	for _, p := range names {
		b, _ := os.ReadFile(p)
		gen1[filepath.Base(p)] = b
	}
	if a, err = collections.OpenArchive(opts); err != nil {
		t.Fatal(err)
	}
	if _, err := a.RetrainDict(1000); err != nil {
		t.Fatal(err)
	}
	a.Rewrite()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for name, b := range gen1 {
		if p := filepath.Join(dir, "0", name); !fileExists(p) {
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "dicts", "attic", "1.zst")); err == nil {
		if err := os.WriteFile(filepath.Join(dir, "dicts", "1.zst"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.Remove(filepath.Join(dir, "0", shardSnapshotName))
	before, err := count()
	if err != nil {
		t.Fatal(err)
	}
	p := newCopyPlanner(qtIdentity)
	if err := collections.ScanArchiveSegments(opts, p.visit); err != nil {
		t.Fatal(err)
	}
	if _, err := planAndCheck(dir, p); err != nil {
		t.Fatal(err)
	}
	rep, err := collections.QuarantineSegments(dir, p.removePaths(), collections.QuarantineOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := count(); err != nil { // the daemon starts
		t.Fatal(err)
	}
	var qs []string
	for _, s := range rep.Segments {
		qs = append(qs, s.To)
	}
	rrep, err := collections.RestoreQuarantined(dir, qs, collections.QuarantineOptions{})
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if len(rrep.Dictionaries) == 0 {
		t.Errorf("the restore moved no dictionary back from dicts/attic/:\n%s", rrep)
	}
	restored, err := count()
	if err != nil {
		t.Fatalf("open after restore: %v", err)
	}
	if restored != before {
		t.Errorf("records after restore: %d; before quarantine %d", restored, before)
	}
}

// withoutSnapshot keeps a treeState's regular files other than the shard directory snapshot,
// which a quarantine or a restore removes and the next open rebuilds.
func withoutSnapshot(state string) string {
	var keep []string
	for _, line := range strings.Split(state, "\n") {
		f := strings.Fields(line)
		if len(f) == 4 && !strings.HasPrefix(f[1], "d") && !strings.HasSuffix(f[0], "/"+shardSnapshotName) {
			keep = append(keep, line)
		}
	}
	return strings.Join(keep, "\n")
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// TestQuarantineCopiesRefusesKeptSegmentWithoutDictionary: a kept segment written under a
// dictionary dicts/ does not hold can be decoded only through a copy carried in a segment
// trailer, possibly one in a segment that would move. The command refuses, in a dry run as
// with -apply. The scan is made to report one kept segment under dictionary 9, which dicts/
// does not hold.
func TestQuarantineCopiesRefusesKeptSegmentWithoutDictionary(t *testing.T) {
	dbDir, adir := buildAuditArchive(t, 400, func(i int) *classad.ClassAd { return qtRow(i, "", "") })
	orig, dup := copySealedSegment(t, adir)
	saved := scanArchiveSegments
	t.Cleanup(func() { scanArchiveSegments = saved })
	var renamed string
	scanArchiveSegments = func(ccfg db.CatalogConfig, name string, fn func(collections.SegmentInfo, *collections.SegmentRecord) error) error {
		return saved(ccfg, name, func(seg collections.SegmentInfo, rec *collections.SegmentRecord) error {
			if seg.Path != orig && seg.Path != dup && (renamed == "" || renamed == seg.Path) {
				renamed = seg.Path
				seg.DictID = 9
			}
			return fn(seg, rec)
		})
	}
	before := treeState(t, adir)
	for _, apply := range []bool{false, true} {
		out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: apply})
		if err == nil || !strings.Contains(out, "refusing: kept segments") ||
			!strings.Contains(out, renamed+" needs "+filepath.Join(adir, "dicts", "9.zst")) {
			t.Errorf("apply=%v: err %v", apply, err)
		}
	}
	if after := treeState(t, adir); after != before {
		t.Error("the archive changed")
	}
}

func TestMissingKeptDictionaries(t *testing.T) {
	adir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(adir, "dicts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(adir, "dicts", "2.zst"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := newCopyPlanner([]string{"Seq"})
	for i, d := range []uint32{0, 2, 3, 3} {
		p.segs = append(p.segs, &planSeg{info: collections.SegmentInfo{Path: fmt.Sprintf("/s/%d", i), DictID: d}})
	}
	p.segs[3].remove = true
	got := missingKeptDictionaries(adir, p)
	if len(got) != 1 || !strings.HasPrefix(got[0], "/s/2 needs ") {
		t.Errorf("missing: %v", got)
	}
	if ids := movedDictionaries(p); len(ids) != 1 || ids[0] != 3 {
		t.Errorf("moved dictionaries %v", ids)
	}
}

// TestQuarantineCopiesUndoesAMoveTheRescanContradicts: if the archive read after the move does
// not hold every identity, or the number of records the plan left, the moves are undone and the
// manifest marked failed.
func TestQuarantineCopiesUndoesAMoveTheRescanContradicts(t *testing.T) {
	dbDir, adir := buildAuditArchive(t, 400, func(i int) *classad.ClassAd { return qtRow(i, "", "") })
	orig, _ := copySealedSegment(t, adir)
	calls := 0
	saved := scanArchiveSegments
	t.Cleanup(func() { scanArchiveSegments = saved })
	scanArchiveSegments = func(ccfg db.CatalogConfig, name string, fn func(collections.SegmentInfo, *collections.SegmentRecord) error) error {
		calls++
		if calls == 1 {
			return saved(ccfg, name, fn)
		}
		// After the move: one kept segment reads as empty.
		skipped := ""
		return saved(ccfg, name, func(seg collections.SegmentInfo, rec *collections.SegmentRecord) error {
			if skipped == "" && seg.Records > 0 {
				skipped = seg.Path
			}
			if seg.Path == skipped {
				seg.Records = 0
				if rec == nil {
					return fn(seg, nil)
				}
				return collections.ErrSkipSegment
			}
			return fn(seg, rec)
		})
	}
	before := treeState(t, filepath.Join(adir, "0"))
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true})
	if err == nil || !strings.Contains(err.Error(), "identities missing") || !strings.Contains(err.Error(), "where the plan left 400") {
		t.Fatalf("err = %v", err)
	}
	if !strings.Contains(out, "moving the segments back") {
		t.Error("the output does not say the moves are undone")
	}
	mustExist(t, orig, orig+".idx")
	if after := withoutSnapshot(treeState(t, filepath.Join(adir, "0"))); after != withoutSnapshot(before) {
		t.Errorf("shard after the undo:\n%s\nbefore:\n%s", after, before)
	}
	ms, _ := filepath.Glob(filepath.Join(adir, "quarantine", "copies-*.json"))
	m, err := readManifest(ms[0])
	if err != nil {
		t.Fatal(err)
	}
	if m.State != manifestFailed || !strings.Contains(m.Error, "after the move") {
		t.Errorf("manifest: state %s, error %q", m.State, m.Error)
	}
	if got := identityTotal(t, dbDir); got != 400+m.Segments[0].Records {
		t.Errorf("%d rows after the undo", got)
	}
}

// TestQuarantineCopiesRewrittenCopies: the archive rewritten after a schema scan, its original
// segment files put back beside the rewritten ones. The copies are found across the two
// encodings and every identity survives the quarantine once.
func TestQuarantineCopiesRewrittenCopies(t *testing.T) {
	dir := t.TempDir()
	opts := collections.ArchiveOptions{Dir: dir, SegmentSize: 1 << 14}
	a, err := collections.OpenArchive(opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1500 {
		if err := a.Append(qtRow(i, fmt.Sprintf("payload %d", i), "")); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	rows := map[string][]byte{}
	names, _ := filepath.Glob(filepath.Join(dir, "0", "seg-*.dat"))
	for _, p := range names {
		b, _ := os.ReadFile(p)
		rows[filepath.Base(p)] = b
	}
	if a, err = collections.OpenArchive(opts); err != nil {
		t.Fatal(err)
	}
	a.BuildAndEnableSchemaScan(1000, 8)
	a.Rewrite()
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	for name, b := range rows {
		if p := filepath.Join(dir, "0", name); !fileExists(p) {
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	_ = os.Remove(filepath.Join(dir, "0", shardSnapshotName))
	identities := func() map[string]int {
		a, err := collections.OpenArchive(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = a.Close() }()
		q, _ := vm.Parse("true")
		out := map[string]int{}
		for ad := range a.Query(q) {
			var parts []string
			for _, n := range qtIdentity {
				parts = append(parts, ad.EvaluateAttr(n).String())
			}
			out[strings.Join(parts, " ")]++
		}
		return out
	}
	before := identities()
	p := newCopyPlanner(qtIdentity)
	if err := collections.ScanArchiveSegments(opts, p.visit); err != nil {
		t.Fatal(err)
	}
	columnar := 0
	for _, ps := range p.segs {
		if ps.info.Columnar {
			columnar++
		}
	}
	t.Logf("%d of %d segments columnar", columnar, len(p.segs))
	if _, err := planAndCheck(dir, p); err != nil {
		t.Fatal(err)
	}
	paths := p.removePaths()
	if len(paths) == 0 {
		t.Fatal("no copies found across the two encodings")
	}
	if _, err := collections.QuarantineSegments(dir, paths, collections.QuarantineOptions{}); err != nil {
		t.Fatal(err)
	}
	after := identities()
	for id := range before {
		if after[id] != 1 {
			t.Errorf("identity %s returned %d times after the quarantine", id, after[id])
		}
	}
}

// TestQuarantineCopiesPlanProperty: random segments with overlapping identities, some repeated
// within a segment, some damaged, some holding a record that is not an ad. Every identity stays
// in a kept segment, and every identity of a quarantined segment in one clean kept segment at
// least as many times.
func TestQuarantineCopiesPlanProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(534))
	quarantinedWithRepeat := 0
	for iter := range 3000 {
		p := newCopyPlanner([]string{"Seq"})
		type segRecs struct {
			ids   []int
			clean bool
		}
		var segs []segRecs
		for s := range 1 + rng.Intn(7) {
			n := rng.Intn(5)
			var ids []int
			for range n {
				ids = append(ids, rng.Intn(6))
			}
			clean := rng.Intn(5) != 0
			extra := rng.Intn(6) == 0
			info := collections.SegmentInfo{Path: fmt.Sprintf("/x/0/seg-%d.d0.dat", s+1), FileNum: uint64(rng.Intn(4) + 1), Records: n}
			if extra {
				info.Records++
			}
			if !clean {
				info.Damaged, info.DamagedRecords = true, 1
			}
			if err := p.visit(info, nil); err != nil {
				t.Fatal(err)
			}
			for _, id := range ids {
				ad := classad.New()
				ad.InsertAttr("Seq", int64(id))
				if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentAd, Ad: ad}); err != nil {
					t.Fatal(err)
				}
			}
			if extra {
				if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentDelta, Ad: classad.New()}); err != nil {
					t.Fatal(err)
				}
			}
			segs = append(segs, segRecs{ids, clean})
		}
		p.plan(nil)
		if err := p.verify(); err != nil {
			t.Fatalf("iter %d: verify: %v", iter, err)
		}
		if _, err := p.totals(); err != nil {
			t.Fatalf("iter %d: totals: %v", iter, err)
		}
		keptClean, kept, all := map[int]bool{}, map[int]bool{}, map[int]bool{}
		for i, s := range segs {
			for _, id := range s.ids {
				all[id] = true
				if !p.segs[i].remove {
					kept[id] = true
					if s.clean {
						keptClean[id] = true
					}
				}
			}
		}
		for id := range all {
			if !kept[id] {
				t.Fatalf("iter %d: identity %d lost", iter, id)
			}
		}
		counts := func(ids []int) map[int]int {
			c := map[int]int{}
			for _, id := range ids {
				c[id]++
			}
			return c
		}
		for i, s := range segs {
			if !p.segs[i].remove {
				continue
			}
			if !s.clean {
				t.Fatalf("iter %d: damaged segment quarantined", iter)
			}
			if p.segs[i].repeated > 0 {
				quarantinedWithRepeat++
			}
			for id, c := range counts(s.ids) {
				if !keptClean[id] {
					t.Fatalf("iter %d: quarantined segment %d holds %d with no clean kept holder", iter, i, id)
				}
				held := false
				for j, k := range segs {
					if j != i && !p.segs[j].remove && k.clean && counts(k.ids)[id] >= c {
						held = true
					}
				}
				if !held {
					t.Fatalf("iter %d: quarantined segment %d holds %d %d times; no clean kept segment holds it that often",
						iter, i, id, c)
				}
			}
		}
	}
	if quarantinedWithRepeat == 0 {
		t.Error("no quarantined segment held a repeated identity; the property was not exercised")
	}
}
