package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/internal/dblock"
)

var (
	qtPool     = []db.KEK{{ID: "POOL", Material: []byte("quarantine-copies-test-pool-key-material")}}
	qtEncAttrs = []string{"Secret"}
	qtIdentity = []string{"Source", "StreamId", "Seq", "Type"}
)

func qtCatalogConfig(dir string) db.CatalogConfig {
	return db.CatalogConfig{Dir: dir, PoolKeys: qtPool, EncryptedAttrs: qtEncAttrs}
}

// qtRow is an audit-archive row as htcondor-auditd writes it: the source, the stream and the
// record's sequence in it, its type, and a sealed attribute. A row whose omit names an
// attribute lacks it.
func qtRow(i int, payload, omit string) *classad.ClassAd {
	ad := classad.New()
	ad.InsertAttrString("Source", fmt.Sprintf("schedd%d@ap.example.org", i%2))
	ad.InsertAttrString("StreamId", fmt.Sprintf("stream-%d", i%3))
	ad.InsertAttr("Seq", int64(i))
	ad.InsertAttrString("Type", "Submit")
	ad.InsertAttrString("Secret", fmt.Sprintf("secret-%d", i))
	if payload != "" {
		ad.InsertAttrString("Payload", payload)
	}
	if omit != "" {
		ad.Delete(omit)
	}
	return ad
}

// buildAuditArchive writes n rows to an encrypted catalog's "audit" archive through the db API
// the daemon serves archives with, and closes it. rowFn makes row i.
func buildAuditArchive(t *testing.T, n int, rowFn func(i int) *classad.ClassAd) (dbDir, adir string) {
	t.Helper()
	dbDir = t.TempDir()
	cat, err := db.OpenCatalogConfig(qtCatalogConfig(dbDir))
	if err != nil {
		t.Fatal(err)
	}
	at, err := cat.CreateArchiveTable("audit", db.ArchiveConfig{SegmentSize: 1 << 14})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if err := at.Append(rowFn(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := cat.Close(); err != nil {
		t.Fatal(err)
	}
	adir, err = db.ArchiveDir(qtCatalogConfig(dbDir), "audit")
	if err != nil {
		t.Fatal(err)
	}
	return dbDir, adir
}

// copySealedSegment copies the lowest-numbered sealed segment of the archive at adir to the
// shard's next file number, returning the original and the copy.
func copySealedSegment(t *testing.T, adir string) (orig, dup string) {
	t.Helper()
	shardDir := filepath.Join(adir, "0")
	names, err := filepath.Glob(filepath.Join(shardDir, "seg-*.dat"))
	if err != nil {
		t.Fatal(err)
	}
	var lo, hi uint64
	var pickDict uint32
	for _, p := range names {
		var n uint64
		var d uint32
		if _, serr := fmt.Sscanf(filepath.Base(p), "seg-%d.d%d.dat", &n, &d); serr != nil {
			continue
		}
		hi = max(hi, n)
		if _, serr := os.Stat(p + ".idx"); serr != nil {
			continue // not sealed
		}
		if orig == "" || n < lo {
			orig, pickDict, lo = p, d, n
		}
	}
	if orig == "" {
		t.Fatal("fixture: no sealed segment")
	}
	b, err := os.ReadFile(orig)
	if err != nil {
		t.Fatal(err)
	}
	dup = filepath.Join(shardDir, fmt.Sprintf("seg-%d.d%d.dat", hi+1, pickDict))
	if err := os.WriteFile(dup, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return orig, dup
}

// treeState records every file under dir with its size and contents' checksum.
func treeState(t *testing.T, dir string) string {
	t.Helper()
	var b strings.Builder
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		sum := uint32(0)
		if fi.Mode().IsRegular() {
			data, rerr := os.ReadFile(p)
			if rerr != nil {
				return rerr
			}
			sum = crc32.ChecksumIEEE(data)
		}
		fmt.Fprintf(&b, "%s %v %d %08x\n", p, fi.Mode(), fi.Size(), sum)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return b.String()
}

// identityCounts reopens the catalog and counts the rows the archive returns per identity.
func identityCounts(t *testing.T, dbDir string) map[string]int {
	t.Helper()
	cat, err := db.OpenCatalogConfig(qtCatalogConfig(dbDir))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cat.Close() }()
	at, ok := cat.ArchiveTable("audit")
	if !ok {
		t.Fatal("no audit archive after reopen")
	}
	rows, err := at.Query("true")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for ad := range rows {
		var parts []string
		for _, a := range qtIdentity {
			parts = append(parts, ad.EvaluateAttr(a).String())
		}
		if s, _ := ad.EvaluateAttrString("Secret"); !strings.HasPrefix(s, "secret-") {
			t.Errorf("row %v: sealed attribute reads %q", parts, s)
		}
		out[strings.Join(parts, " ")]++
	}
	return out
}

// segmentRecords counts each segment's records by scanning the closed archive.
func segmentRecords(t *testing.T, dbDir string) map[string]int {
	t.Helper()
	out := map[string]int{}
	err := db.ScanArchiveSegments(qtCatalogConfig(dbDir), "audit", func(seg collections.SegmentInfo, rec *collections.SegmentRecord) error {
		if rec == nil {
			out[seg.Path] = seg.Records
		}
		return collections.ErrSkipSegment
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// verdictLine returns the plan's output line for the segment at path.
func verdictLine(t *testing.T, out, path string) string {
	t.Helper()
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, path+" ") {
			return line
		}
	}
	t.Fatalf("no verdict line for %s in:\n%s", path, out)
	return ""
}

func runQC(t *testing.T, dbDir string, qa quarantineArgs) (string, error) {
	t.Helper()
	var out bytes.Buffer
	var err error
	if qa.restore != "" {
		err = runRestoreQuarantined(&out, dbDir, qa)
	} else {
		err = runQuarantineCopies(&out, qtCatalogConfig(dbDir), qa)
	}
	t.Log("\n" + out.String())
	return out.String(), err
}

// TestQuarantineCopiesDryRunApplyRestore: a sealed segment copied to a new file number is the
// one pair the plan finds. The dry run reports one of the two, moving nothing; -apply moves it
// after writing a manifest, and the reopened archive returns each record once; -restore puts it
// back.
func TestQuarantineCopiesDryRunApplyRestore(t *testing.T) {
	const n = 400
	dbDir, adir := buildAuditArchive(t, n, func(i int) *classad.ClassAd { return qtRow(i, "", "") })
	orig, dup := copySealedSegment(t, adir)
	recs := segmentRecords(t, dbDir)
	if len(recs) < 3 {
		t.Fatalf("fixture: %d segments; want several", len(recs))
	}
	dupRecords := recs[dup]
	if dupRecords == 0 || dupRecords != recs[orig] {
		t.Fatalf("fixture: original holds %d records, copy %d", recs[orig], dupRecords)
	}

	// Dry run: the default.
	before := treeState(t, adir)
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity})
	if err != nil {
		t.Fatal(err)
	}
	if after := treeState(t, adir); after != before {
		t.Fatalf("the dry run changed the archive:\nbefore\n%s\nafter\n%s", before, after)
	}
	// Lowest file number first: the original goes and the newer copy is kept.
	if l := verdictLine(t, out, orig); !strings.Contains(l, " quarantine ") {
		t.Errorf("the original is not to be quarantined: %s", l)
	}
	if l := verdictLine(t, out, dup); !strings.Contains(l, " keep ") {
		t.Errorf("the copy is not kept: %s", l)
	}
	if got := strings.Count(out, " quarantine "); got != 1 {
		t.Errorf("%d segments to quarantine; want exactly 1", got)
	}
	for path := range recs {
		if path == orig || path == dup {
			continue
		}
		if l := verdictLine(t, out, path); !strings.Contains(l, " keep ") ||
			!strings.Contains(l, "held by no other kept segment") {
			t.Errorf("a segment of unique records: %s", l)
		}
	}
	for _, want := range []string{
		fmt.Sprintf("records scanned:           %d", n+dupRecords),
		fmt.Sprintf("distinct identities:       %d", n),
		fmt.Sprintf("records after quarantine:  %d", n),
		"equal to the distinct identities",
		"quarantine (dry run)",
		"/0/" + filepath.Base(orig) + " -> ",
		"pass -apply",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q", want)
		}
	}

	// -apply.
	out, err = runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orig); !os.IsNotExist(err) {
		t.Fatalf("%s is still in the shard: %v", orig, err)
	}
	manifests, _ := filepath.Glob(filepath.Join(adir, "quarantine", "copies-*.json"))
	if len(manifests) != 1 {
		t.Fatalf("manifests: %v", manifests)
	}
	m, err := readManifest(manifests[0])
	if err != nil {
		t.Fatal(err)
	}
	if m.State != manifestQuarantined || len(m.Segments) != 1 || filepath.Base(m.Segments[0].From) != filepath.Base(orig) ||
		m.Segments[0].Records != dupRecords || len(m.Segments[0].Moves) == 0 {
		t.Fatalf("manifest: %+v", m)
	}
	if _, err := os.Stat(m.Segments[0].To); err != nil {
		t.Fatalf("the quarantined segment is not where the manifest says: %v", err)
	}
	if !strings.Contains(out, "manifest: ") || !strings.Contains(out, filepath.Base(manifests[0])) {
		t.Error("the output does not name the manifest")
	}
	counts := identityCounts(t, dbDir)
	if len(counts) != n {
		t.Errorf("%d identities after quarantine; want %d", len(counts), n)
	}
	for id, c := range counts {
		if c != 1 {
			t.Errorf("%s returned %d times", id, c)
		}
	}

	// A second run finds nothing more.
	out, err = runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "nothing to quarantine") {
		t.Error("a second run found more to quarantine")
	}

	// Restore: a dry run first, then -apply.
	before = treeState(t, adir)
	if _, err := runQC(t, dbDir, quarantineArgs{restore: manifests[0]}); err != nil {
		t.Fatal(err)
	}
	if after := treeState(t, adir); after != before {
		t.Fatal("the restore dry run changed the archive")
	}
	if _, err := runQC(t, dbDir, quarantineArgs{restore: manifests[0], apply: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(orig); err != nil {
		t.Fatalf("%s was not restored: %v", orig, err)
	}
	m, err = readManifest(manifests[0])
	if err != nil {
		t.Fatal(err)
	}
	if m.State != manifestRestored || len(m.Restored) == 0 {
		t.Errorf("manifest after restore: state %s, %d moves", m.State, len(m.Restored))
	}
	total := 0
	for _, c := range identityCounts(t, dbDir) {
		total += c
	}
	if total != n+dupRecords {
		t.Errorf("%d rows after restore; want %d", total, n+dupRecords)
	}
	if _, err := runQC(t, dbDir, quarantineArgs{restore: manifests[0], apply: true}); err == nil {
		t.Error("restoring a restored manifest succeeded")
	}
}

// TestQuarantineCopiesKeepsAUniqueOneRecordSegment: with one record per segment, a segment
// whose record exists nowhere else is kept, while the copied pair still loses one.
func TestQuarantineCopiesKeepsAUniqueOneRecordSegment(t *testing.T) {
	payload := func() string {
		b := make([]byte, 5000)
		_, _ = rand.Read(b)
		return hex.EncodeToString(b) // incompressible, so a 16 KiB segment holds one row
	}
	dbDir, adir := buildAuditArchive(t, 6, func(i int) *classad.ClassAd { return qtRow(i, payload(), "") })
	orig, dup := copySealedSegment(t, adir)
	recs := segmentRecords(t, dbDir)
	ones := 0
	for path, r := range recs {
		if r == 1 && path != orig && path != dup {
			ones++
		}
	}
	if ones == 0 || recs[orig] != 1 {
		t.Fatalf("fixture: want one-record segments, have %v", recs)
	}
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity})
	if err != nil {
		t.Fatal(err)
	}
	for path, r := range recs {
		l := verdictLine(t, out, path)
		switch path {
		case orig:
			if !strings.Contains(l, " quarantine ") {
				t.Errorf("the copied segment's original: %s", l)
			}
		case dup:
			if !strings.Contains(l, " keep ") {
				t.Errorf("the copy: %s", l)
			}
		default:
			if r == 1 && (!strings.Contains(l, " keep ") || !strings.Contains(l, "1 of its 1 identities are held by no other kept segment")) {
				t.Errorf("a one-record segment of a unique record: %s", l)
			}
		}
	}
}

// TestQuarantineCopiesMissingIdentityAttribute: a segment with a record lacking an identity
// attribute is not removable, even when it is a byte-for-byte copy of another.
func TestQuarantineCopiesMissingIdentityAttribute(t *testing.T) {
	dbDir, adir := buildAuditArchive(t, 400, func(i int) *classad.ClassAd {
		omit := ""
		if i%10 == 0 {
			omit = "Type"
		}
		return qtRow(i, "", omit)
	})
	orig, dup := copySealedSegment(t, adir)
	before := treeState(t, adir)
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{orig, dup} {
		if l := verdictLine(t, out, path); !strings.Contains(l, " keep ") || !strings.Contains(l, "lack Type") {
			t.Errorf("a segment with rows lacking Type: %s", l)
		}
	}
	if !strings.Contains(out, "nothing to quarantine") {
		t.Error("something was quarantined")
	}
	if after := treeState(t, adir); after != before {
		t.Error("the archive changed")
	}
}

// TestQuarantineCopiesRefusesWhileLocked: with the daemon's lock held, the command refuses
// before reading anything, and moves nothing even with -apply.
func TestQuarantineCopiesRefusesWhileLocked(t *testing.T) {
	dbDir, adir := buildAuditArchive(t, 400, func(i int) *classad.ClassAd { return qtRow(i, "", "") })
	copySealedSegment(t, adir)
	release, err := dblock.Lock(dbDir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	before := treeState(t, adir)
	out, err := runQC(t, dbDir, quarantineArgs{table: "audit", identity: qtIdentity, apply: true})
	if err == nil || !strings.Contains(err.Error(), "needs htcondordb stopped") || !strings.Contains(err.Error(), "already using") {
		t.Fatalf("err = %v; want a refusal naming the held lock", err)
	}
	if out != "" {
		t.Errorf("output before the refusal: %s", out)
	}
	if after := treeState(t, adir); after != before {
		t.Error("the archive changed")
	}
	if _, err := runQC(t, dbDir, quarantineArgs{restore: filepath.Join(adir, "quarantine", "none.json")}); err == nil ||
		!strings.Contains(err.Error(), "already using") {
		t.Errorf("restore under the lock: %v", err)
	}
}

// TestQuarantineCopiesBatchAtOneSeqIsNotACopy: one commit writes all its ads at one sequence
// number, and an archive record has no key, so a batch spanning segments makes segments that
// agree on every (seq, key) while holding different records. None of them is a copy.
func TestQuarantineCopiesBatchAtOneSeqIsNotACopy(t *testing.T) {
	dir := t.TempDir()
	opts := collections.Options{Dir: dir, AppendOnly: true, Shards: 1, SegmentSize: 1 << 14}
	c, err := collections.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	batch := make([]collections.AdUpdate, 400)
	for i := range batch {
		batch[i] = collections.AdUpdate{Ad: qtRow(i, "", "")}
	}
	if err := c.Update(batch); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	p := newCopyPlanner(qtIdentity)
	if err := collections.ScanSegments(opts, p.visit); err != nil {
		t.Fatal(err)
	}
	if len(p.segs) < 3 {
		t.Fatalf("fixture: %d segments; want the batch to span several", len(p.segs))
	}
	seqs := map[uint64]bool{}
	for _, ps := range p.segs {
		if ps.info.Records == 0 {
			continue
		}
		if ps.info.MinSeq != ps.info.MaxSeq {
			t.Fatalf("fixture: %s spans seqs %d-%d; want one commit", ps.info.Path, ps.info.MinSeq, ps.info.MaxSeq)
		}
		seqs[ps.info.MinSeq] = true
	}
	if len(seqs) != 1 {
		t.Fatalf("fixture: seqs %v; want one", seqs)
	}
	if _, err := planAndCheck(dir, p); err != nil {
		t.Fatal(err)
	}
	if paths := p.removePaths(); len(paths) != 0 {
		t.Errorf("segments of one batch were chosen as copies: %v", paths)
	}
	for _, ps := range p.segs {
		if ps.info.Records > 0 && !strings.Contains(ps.reason, "held by no other kept segment") {
			t.Errorf("%s: %s", ps.info.Path, ps.reason)
		}
	}
	tot, err := p.totals()
	if err != nil {
		t.Fatal(err)
	}
	if tot.Distinct != 400 || tot.After != 400 {
		t.Errorf("totals %+v", tot)
	}
}

// TestQuarantineCopiesKeepsTheWriteTarget: when the plan would quarantine the segment the store
// appends to, the library refuses it in the dry run; the plan keeps it and is made again.
func TestQuarantineCopiesKeepsTheWriteTarget(t *testing.T) {
	dbDir, adir := buildAuditArchive(t, 400, func(i int) *classad.ClassAd { return qtRow(i, "", "") })
	recs := segmentRecords(t, dbDir)
	var target, other string
	for path := range recs {
		_, err := collections.QuarantineSegments(adir, []string{path}, collections.QuarantineOptions{DryRun: true})
		switch {
		case errors.Is(err, collections.ErrWriteTarget):
			target = path
		case err != nil:
			t.Fatal(err)
		default:
			other = path
		}
	}
	if target == "" || other == "" {
		t.Fatalf("fixture: write target %q, another segment %q", target, other)
	}
	// Two segments that hold the same single identity, the write target the lower-numbered.
	p := newCopyPlanner([]string{"Seq"})
	ad := classad.New()
	ad.InsertAttr("Seq", int64(1))
	for _, s := range []struct {
		path string
		num  uint64
	}{{target, 1}, {other, 2}} {
		info := collections.SegmentInfo{Path: s.path, FileNum: s.num, Records: 1, MinSeq: 1, MaxSeq: 1}
		if err := p.visit(info, nil); err != nil {
			t.Fatal(err)
		}
		if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentAd, Ad: ad, Seq: 1}); err != nil {
			t.Fatal(err)
		}
	}
	rep, err := planAndCheck(adir, p)
	if err != nil {
		t.Fatal(err)
	}
	if p.segs[0].remove || !strings.Contains(p.segs[0].reason, "write target") {
		t.Errorf("the write target: remove %v, %s", p.segs[0].remove, p.segs[0].reason)
	}
	if !p.segs[1].remove || len(rep.Segments) != 1 || filepath.Base(rep.Segments[0].From) != filepath.Base(other) {
		t.Errorf("the other segment: remove %v; report %+v", p.segs[1].remove, rep.Segments)
	}
}

// TestQuarantineCopiesRepeatWithinSegment: a segment holding an identity twice is kept when no
// other segment holds it twice, and the repeat is reported.
func TestQuarantineCopiesRepeatWithinSegment(t *testing.T) {
	p := newCopyPlanner([]string{"Seq"})
	ad := classad.New()
	ad.InsertAttr("Seq", int64(7))
	for i, num := range []uint64{1, 2} {
		info := collections.SegmentInfo{Path: fmt.Sprintf("/x/0/seg-%d.d0.dat", num), FileNum: num, Records: 2 - i}
		if err := p.visit(info, nil); err != nil {
			t.Fatal(err)
		}
		for range 2 - i {
			if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentAd, Ad: ad}); err != nil {
				t.Fatal(err)
			}
		}
	}
	p.plan(nil)
	if err := p.verify(); err != nil {
		t.Fatal(err)
	}
	if p.segs[0].remove || !strings.Contains(p.segs[0].reason, "as often as here") ||
		!strings.Contains(p.segs[0].reason, "repeat an identity") || !strings.Contains(p.segs[0].reason, "Seq=7") {
		t.Errorf("the segment with a repeat: remove %v, %s", p.segs[0].remove, p.segs[0].reason)
	}
	// The other segment holds the one identity the first keeps, so it goes.
	if !p.segs[1].remove {
		t.Errorf("the second segment: %s", p.segs[1].reason)
	}
	tot, err := p.totals()
	if err != nil {
		t.Fatal(err)
	}
	if tot.After != 2 || tot.Distinct != 1 || tot.KeptRepeats != 1 {
		t.Errorf("totals %+v", tot)
	}
}

// TestQuarantineCopiesIdentityTypes: values of different types are different identities, and a
// value that is not a literal leaves the record without one.
func TestQuarantineCopiesIdentityTypes(t *testing.T) {
	p := newCopyPlanner([]string{"V"})
	info := collections.SegmentInfo{Path: "/x/0/seg-1.d0.dat", FileNum: 1, Records: 7}
	if err := p.visit(info, nil); err != nil {
		t.Fatal(err)
	}
	for _, expr := range []string{`1`, `1.0`, `"1"`, `true`, `4611686018427387904`, `-4611686018427387904`, `{1}`} {
		ad, err := classad.Parse("[V = " + expr + "]")
		if err != nil {
			t.Fatal(err)
		}
		if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentAd, Ad: ad}); err != nil {
			t.Fatal(err)
		}
	}
	if len(p.ids) != 6 || p.segs[0].repeated != 0 || p.segs[0].nonLiteral[0] != 1 {
		t.Errorf("%d identities, %d repeats, %d non-literal; want 6, 0, 1", len(p.ids), p.segs[0].repeated, p.segs[0].nonLiteral[0])
	}
}

func TestParseQuarantineArgs(t *testing.T) {
	qa, err := parseQuarantineArgs([]string{"-identity", "Source, StreamId,Seq,Type", "-apply"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(qa.identity, ",") != "Source,StreamId,Seq,Type" || !qa.apply {
		t.Errorf("%+v", qa)
	}
	for _, args := range [][]string{
		{"-identity"},
		{"-identity", "Seq,,Type"},
		{"-identity", "Seq,seq"},
		{"-restore"},
		{"-restore", "m.json", "-identity", "Seq"},
		{"extra"},
	} {
		if _, err := parseQuarantineArgs(args); err == nil {
			t.Errorf("%q parsed", args)
		}
	}
	var out bytes.Buffer
	if err := runQuarantineCopies(&out, qtCatalogConfig(t.TempDir()), quarantineArgs{table: "audit"}); err == nil ||
		!strings.Contains(err.Error(), "-identity is required") {
		t.Errorf("no -identity: %v", err)
	}
}

// planOf feeds one synthetic segment per entry of segs, each record parsed from new-ClassAd
// text, through the planner, and plans.
func planOf(t *testing.T, attrs []string, segs [][]string) *copyPlanner {
	t.Helper()
	p := newCopyPlanner(attrs)
	for i, recs := range segs {
		info := collections.SegmentInfo{Path: fmt.Sprintf("/x/0/seg-%d.d0.dat", i+1), FileNum: uint64(i + 1),
			Records: len(recs), MinSeq: 1, MaxSeq: 1}
		if err := p.visit(info, nil); err != nil {
			t.Fatal(err)
		}
		for _, s := range recs {
			ad, err := classad.Parse(s)
			if err != nil {
				t.Fatalf("%s: %v", s, err)
			}
			if err := p.visit(info, &collections.SegmentRecord{Kind: collections.SegmentAd, Ad: ad}); err != nil {
				t.Fatal(err)
			}
		}
	}
	p.plan(nil)
	if err := p.verify(); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestQuarantineCopiesIdentityMustBeALiteral: an identity attribute's expression is not
// evaluated. Two different records whose Seq is time() would evaluate alike; neither has an
// identity, so neither segment goes. A negative number is a literal.
func TestQuarantineCopiesIdentityMustBeALiteral(t *testing.T) {
	for _, expr := range []string{`time()`, `1 + 1`, `(5)`, `Other`, `undefined`, `!true`} {
		p := planOf(t, []string{"Source", "Seq"}, [][]string{
			{`[Source="a"; Seq=` + expr + `; Payload="first record"]`},
			{`[Source="a"; Seq=` + expr + `; Payload="second record"]`},
		})
		for _, ps := range p.segs {
			if ps.remove || !strings.Contains(ps.reason, "Seq that is not a string, integer, real or boolean literal") {
				t.Errorf("Seq = %s: %s remove %v, reason %q", expr, ps.info.Path, ps.remove, ps.reason)
			}
		}
	}
	p := planOf(t, []string{"Seq"}, [][]string{{`[Seq = -5]`, `[Seq = -5.5]`}, {`[Seq = -5]`, `[Seq = -5.5]`}})
	if !p.segs[0].remove || p.segs[1].remove || len(p.ids) != 2 {
		t.Errorf("negative numbers: %d identities, verdicts %v/%v (%s / %s)", len(p.ids),
			p.segs[0].remove, p.segs[1].remove, p.segs[0].reason, p.segs[1].reason)
	}
	p = planOf(t, []string{"Seq"}, [][]string{{`[Seq = -5]`}, {`[Seq = 5]`}})
	if p.segs[0].remove || p.segs[1].remove {
		t.Error("-5 and 5 were taken for the same identity")
	}
}

// TestQuarantineCopiesLocalName: -local-name reads the configuration as a daemon started with
// that local name does, so its <name>.HTCONDORDB_DIR is the directory used.
func TestQuarantineCopiesLocalName(t *testing.T) {
	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "condor_config")
	body := "HTCONDORDB_DIR = " + filepath.Join(tmp, "plain") + "\n" +
		"AUDITDB.HTCONDORDB_DIR = " + filepath.Join(tmp, "auditdb") + "\n"
	if err := os.WriteFile(cfgPath, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONDOR_CONFIG", cfgPath)
	var out bytes.Buffer
	err := runQuarantineCommand(&out, &flags{loadTable: "audit",
		args: []string{quarantineCopiesCmd, "-local-name", "AUDITDB", "-identity", "Seq"}})
	if err == nil || !strings.Contains(err.Error(), filepath.Join(tmp, "auditdb")) {
		t.Errorf("with -local-name AUDITDB: %v; want the AUDITDB directory", err)
	}
	err = runQuarantineCommand(&out, &flags{loadTable: "audit",
		args: []string{quarantineCopiesCmd, "-identity", "Seq"}})
	if err == nil || !strings.Contains(err.Error(), filepath.Join(tmp, "plain")) {
		t.Errorf("without -local-name: %v; want the plain directory", err)
	}
	if _, err := parseQuarantineArgs([]string{"-local-name"}); err == nil {
		t.Error("a trailing -local-name parsed")
	}
}
