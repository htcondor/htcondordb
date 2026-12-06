package historyimport

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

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
// never a different value. Its append operation carries old-ClassAd text, which used to store a
// string holding a newline with a ';' spliced in.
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
// writer stores the same record exactly.
func TestNotExactRecordDoesNotWedgeImporter(t *testing.T) {
	for _, tc := range []struct {
		name         string
		w            func(*testing.T, *db.Catalog) Writer
		imported     int
		skipped      int
		storedNewest bool
	}{
		{"in-process", func(_ *testing.T, cat *db.Catalog) Writer { return &ArchiveWriter{Cat: cat} }, 3, 0, true},
		{"dbrpc", rpcWriter, 2, 1, false},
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
