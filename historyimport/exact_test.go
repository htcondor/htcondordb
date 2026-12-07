package historyimport

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/dropboxrestore"
	"github.com/htcondor/htcondordb/internal/hardad"
	"github.com/htcondor/htcondordb/oldad"
)

// archived reads every record of an archive table back, keyed by GlobalJobId.
func archived(t *testing.T, cat *db.Catalog, table string) map[string]*classad.ClassAd {
	t.Helper()
	arch, ok := cat.ArchiveTable(table)
	if !ok {
		return nil
	}
	seq, err := arch.Query("true")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*classad.ClassAd{}
	for ad := range seq {
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		out[id] = ad
	}
	return out
}

// DBWriter, the out-of-process writer, stores a record exactly or refuses it with ErrNotExact --
// never a different value. Against a server it cannot see advertise the wire-form append it sends
// old-ClassAd text, which used to store a string holding a newline with a ';' spliced in.
func TestDBWriterAppendsExactlyOrRefuses(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	w := rpcWriter(t, cat)

	ads := hardad.Ads(1)
	rng := rand.New(rand.NewPCG(3, 5))
	for i := 0; i < 200; i++ {
		ads = append(ads, hardad.Ad(1000+i, hardad.RandomString(rng, 30)))
	}
	refused := map[string]bool{}
	for _, ad := range ads {
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		if err := w.Append(context.Background(), "history", ad); err != nil {
			if !errors.Is(err, oldad.ErrNotExact) {
				t.Fatalf("%s: %v", id, err)
			}
			refused[id] = true
		}
	}
	got := archived(t, cat, "history")
	for _, ad := range ads {
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		g, ok := got[id]
		switch {
		case refused[id] && ok:
			t.Errorf("%s: refused, yet stored", id)
		case !refused[id] && !ok:
			t.Errorf("%s: accepted, yet not stored", id)
		case ok:
			if d := hardad.Same(ad, g); d != nil {
				t.Errorf("%s stored a different value: %v", id, d)
			}
		}
	}
	if len(refused) == 0 || len(refused) == len(ads) {
		t.Fatalf("%d of %d refused; expected some of both", len(refused), len(ads))
	}
}

// A record DBWriter refuses must not stop a schedd's import, any more than a too-deep one: the
// refusal is permanent, so a cycle error would hold the cursor on it for good. The in-process
// writer, and DBWriter against a server with the wire-form append, store the same record exactly.
func TestNotExactRecordDoesNotWedgeImporter(t *testing.T) {
	for _, tc := range []struct {
		name         string
		w            func(*testing.T, *db.Catalog) Writer
		imported     int
		skipped      int
		storedNewest bool
	}{
		{"in-process", func(_ *testing.T, cat *db.Catalog) Writer { return &ArchiveWriter{Cat: cat} }, 3, 0, true},
		{"dbrpc-text", rpcWriter, 2, 1, false},
		{"dbrpc-wire", rpcWireWriter, 3, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat, err := db.OpenCatalog(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cat.Close() })

			multi := histAd(2, 0, "schedA")
			multi.InsertAttrString("HoldReason", "Transfer input files failure:\nplugin exited 1")
			hist := []*classad.ClassAd{histAd(1, 0, "schedA"), multi, histAd(3, 0, "schedA")}
			src := fakeSource{hist: map[string][]*classad.ClassAd{"schedA": hist}}
			cur := fakeCursors{}
			im := newImporter(fakeDiscovery{schedds: []ScheddRef{{Name: "schedA", Address: "<a>"}}}, src, tc.w(t, cat), cur)
			st, err := im.RunJob(context.Background(), Job{Name: "j1", Pool: "p", Table: "history"})
			if err != nil {
				t.Fatal(err)
			}
			if st.Failures != 0 || st.Imported != tc.imported || st.SkippedNotExact != tc.skipped {
				t.Fatalf("stats = %+v, want %d imported, %d skipped not exact, 0 failures", st, tc.imported, tc.skipped)
			}
			if v, _ := cur.Get("j1", "schedA"); v != "3.0" {
				t.Fatalf("cursor = %q, want 3.0", v)
			}
			got := archived(t, cat, "history")["schedA#2.0#100"]
			if (got != nil) != tc.storedNewest {
				t.Fatalf("multi-line record stored = %v, want %v", got != nil, tc.storedNewest)
			}
			if got != nil {
				if s, _ := got.EvaluateAttrString("HoldReason"); s != "Transfer input files failure:\nplugin exited 1" {
					t.Errorf("HoldReason stored as %q", s)
				}
			}
		})
	}
}

func TestStatusAccumulatesSkippedNotExact(t *testing.T) {
	b := NewStatusBeater(t.TempDir() + "/status")
	b.RecordCycle(Stats{Imported: 2, SkippedNotExact: 1}, nil)
	b.RecordCycle(Stats{Imported: 1, SkippedNotExact: 2}, nil)
	s, ok := ReadStatusFile(b.path)
	if !ok {
		t.Fatal("status file unreadable")
	}
	if s.SkippedNotExactTotal != 3 {
		t.Errorf("SkippedNotExactTotal = %d, want 3", s.SkippedNotExactTotal)
	}
}

type failingSkipStore struct{}

func (failingSkipStore) Save(Job, string, []*classad.ClassAd) error { return errors.New("disk full") }

// A record skipped as not exact is kept, exactly, in a dropbox directory before the cursor moves
// past it, so it can be restored into the table once the database can take it.
func TestSkippedRecordsAreKeptForLater(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	const reason = "Transfer input files failure:\nplugin exited 1"
	multi := histAd(2, 0, "schedA")
	multi.InsertAttrString("HoldReason", reason)
	src := fakeSource{hist: map[string][]*classad.ClassAd{"schedA": {histAd(1, 0, "schedA"), multi, histAd(3, 0, "schedA")}}}
	cur := fakeCursors{}
	dir := t.TempDir()
	im := newImporter(fakeDiscovery{schedds: []ScheddRef{{Name: "schedA", Address: "<a>"}}}, src, rpcWriter(t, cat), cur)
	im.Skipped = &SkippedDropbox{Dir: dir}
	job := Job{Name: "j1", Pool: "p", Table: "history"}
	if _, err := im.RunJob(context.Background(), job); err != nil {
		t.Fatal(err)
	}

	l, err := dropboxrestore.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(l.Batches) != 1 || l.Batches[0].Manifest == nil || l.Batches[0].Manifest.Table != "history" {
		t.Fatalf("want one batch with a manifest naming the table, got %+v", l.Batches)
	}
	recs, err := dropboxrestore.ReadBatch(l.Batches[0])
	if err != nil || len(recs) != 1 {
		t.Fatalf("read %d records, err %v; want the one skipped record", len(recs), err)
	}
	if s, _ := recs[0].Ad.EvaluateAttrString("HoldReason"); s != reason {
		t.Errorf("kept HoldReason %q, want %q", s, reason)
	}
	if id, _ := recs[0].Ad.EvaluateAttrString("GlobalJobId"); id != "schedA#2.0#100" {
		t.Errorf("kept record %q", id)
	}

	// Restored with a writer that can carry it (the in-process one), it lands exactly.
	res, err := dropboxrestore.Restore(context.Background(), &ArchiveWriter{Cat: cat}, dropboxrestore.Options{Dir: dir, Table: "history"})
	if err != nil || res.Appended != 1 {
		t.Fatalf("restore of the skipped records: %+v, %v", res, err)
	}
	if got := archived(t, cat, "history")["schedA#2.0#100"]; got == nil {
		t.Error("the skipped record is not in the table after restoring it")
	} else if s, _ := got.EvaluateAttrString("HoldReason"); s != reason {
		t.Errorf("restored HoldReason %q, want %q", s, reason)
	}
}

// If the skipped records cannot be kept, the cursor does not move past them.
func TestSkippedRecordsNotKeptHoldTheCursor(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	multi := histAd(2, 0, "schedA")
	multi.InsertAttrString("HoldReason", "a\nb")
	src := fakeSource{hist: map[string][]*classad.ClassAd{"schedA": {histAd(1, 0, "schedA"), multi, histAd(3, 0, "schedA")}}}
	cur := fakeCursors{}
	im := newImporter(fakeDiscovery{schedds: []ScheddRef{{Name: "schedA", Address: "<a>"}}}, src, rpcWriter(t, cat), cur)
	im.Skipped = failingSkipStore{}
	st, err := im.RunJob(context.Background(), Job{Name: "j1", Pool: "p", Table: "history"})
	if err != nil {
		t.Fatal(err)
	}
	if st.Failures != 1 {
		t.Errorf("stats %+v: want the schedd counted as failed", st)
	}
	if v, ok := cur.Get("j1", "schedA"); ok {
		t.Errorf("cursor advanced to %q past records that were not kept", v)
	}
}

// Against a server that advertises the wire-form archive append, DBWriter stores every record
// exactly, including those the text append refuses.
func TestDBWriterWireAppendsEveryRecordExactly(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	w := rpcWireWriter(t, cat)

	ads := hardad.Ads(1)
	rng := rand.New(rand.NewPCG(3, 5))
	for i := 0; i < 200; i++ {
		ads = append(ads, hardad.Ad(1000+i, hardad.RandomString(rng, 30)))
	}
	notText := 0
	for _, ad := range ads {
		if oldad.Check(ad, false) != nil {
			notText++
		}
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		if err := w.Append(context.Background(), "history", ad); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
	}
	if notText == 0 {
		t.Fatal("no record the text append would refuse; the test proves nothing")
	}
	got := archived(t, cat, "history")
	for _, ad := range ads {
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		g, ok := got[id]
		if !ok {
			t.Errorf("%s: accepted, yet not stored", id)
			continue
		}
		if d := hardad.Same(ad, g); d != nil {
			t.Errorf("%s stored a different value: %v", id, d)
		}
	}
}

// The wire append sends what the text append sends: no private attribute, and no top-level name
// old-ClassAd text cannot write back. The second is refused with ErrNotExact, as the text append
// refuses it, so the importer skips and keeps the record rather than retrying it forever.
func TestDBWriterWireAppendMatchesTextAppendsAttributes(t *testing.T) {
	if !classad.IsPrivateAttribute("ClaimId") {
		t.Fatal("ClaimId is not a private attribute; pick another")
	}
	for _, tc := range []struct {
		name string
		w    func(*testing.T, *db.Catalog) Writer
	}{
		{"text", rpcWriter},
		{"wire", rpcWireWriter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cat, err := db.OpenCatalog(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cat.Close() })
			w := tc.w(t, cat)

			priv := histAd(1, 0, "schedA")
			priv.InsertAttrString("ClaimId", "<secret>")
			if err := w.Append(context.Background(), "history", priv); err != nil {
				t.Fatal(err)
			}
			got := archived(t, cat, "history")["schedA#1.0#100"]
			if got == nil {
				t.Fatal("record not stored")
			}
			if _, ok := got.Lookup("ClaimId"); ok {
				t.Error("private attribute ClaimId was stored")
			}
			if _, ok := priv.Lookup("ClaimId"); !ok {
				t.Error("Append removed ClaimId from the caller's ad")
			}

			if err := w.Append(context.Background(), "history", withAttr(histAd(2, 0, "schedA"), "Bad\nName")); !errors.Is(err, oldad.ErrNotExact) {
				t.Fatalf("append of an unwritable name = %v, want ErrNotExact", err)
			}
		})
	}
}

// withAttr is ad with one more attribute, name = 1, added without the name checks InsertAttr makes.
func withAttr(ad *classad.ClassAd, name string) *classad.ClassAd {
	attrs := append([]*ast.AttributeAssignment(nil), ad.AST().Attributes...)
	attrs = append(attrs, &ast.AttributeAssignment{Name: name, Value: &ast.IntegerLiteral{Value: 1}})
	return classad.FromAST(&ast.ClassAd{Attributes: attrs})
}

// A name holding a control character other than a newline reads back through old-ClassAd text, but
// the wire-form append refuses it. DBWriter refuses it first, as not exact, so the importer skips
// and keeps the record rather than failing the cycle on the server's refusal.
func TestDBWriterWireRefusesControlCharacterName(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	ad := withAttr(histAd(1, 0, "schedA"), "A\x01B")
	if err := rpcWireWriter(t, cat).Append(context.Background(), "history", ad); !errors.Is(err, oldad.ErrNotExact) {
		t.Fatalf("wire append = %v, want ErrNotExact", err)
	}
}

// The records a history-import job kept as not exact restore, exactly, through the restore tool's
// writer once the server has the wire-form append.
func TestSkippedRecordsRestoreOverWire(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	const reason = "Transfer input files failure:\nplugin exited 1"
	multi := histAd(2, 0, "schedA")
	multi.InsertAttrString("HoldReason", reason)
	src := fakeSource{hist: map[string][]*classad.ClassAd{"schedA": {histAd(1, 0, "schedA"), multi, histAd(3, 0, "schedA")}}}
	dir := t.TempDir()
	im := newImporter(fakeDiscovery{schedds: []ScheddRef{{Name: "schedA", Address: "<a>"}}}, src, rpcWriter(t, cat), fakeCursors{})
	im.Skipped = &SkippedDropbox{Dir: dir}
	if st, err := im.RunJob(context.Background(), Job{Name: "j1", Pool: "p", Table: "history"}); err != nil || st.SkippedNotExact != 1 {
		t.Fatalf("import through the text append: %+v, %v; want one record skipped", st, err)
	}

	res, err := dropboxrestore.Restore(context.Background(), rpcWireWriter(t, cat), dropboxrestore.Options{Dir: dir, Table: "history"})
	if err != nil || res.Appended != 1 || res.NotRestored != 0 {
		t.Fatalf("restore of the skipped records: %+v, %v", res, err)
	}
	if got := archived(t, cat, "history")["schedA#2.0#100"]; got == nil {
		t.Error("the skipped record is not in the table after restoring it")
	} else if s, _ := got.EvaluateAttrString("HoldReason"); s != reason {
		t.Errorf("restored HoldReason %q, want %q", s, reason)
	}
}
