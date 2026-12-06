package archivedropbox

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/dropboxrestore"
	"github.com/htcondor/htcondordb/internal/hardad"
)

// exportHardValues appends every hard-value ad to an archive, runs a real exporter over it into a
// fresh dropbox, and reads the dropbox back with the restore path's reader. It returns the ads it
// wrote, what came back keyed by GlobalJobId, and the read errors.
func exportHardValues(t *testing.T, container ContainerFormat, format RecordFormat) (want []*classad.ClassAd, got map[string]*classad.ClassAd, readErrs []error, l *dropboxrestore.Listing) {
	t.Helper()
	c, cat := testServer(t)
	arch, err := cat.CreateArchiveTable("history", db.ArchiveConfig{})
	if err != nil {
		t.Fatal(err)
	}
	want = hardad.Ads(1)
	for _, ad := range want {
		if err := arch.Append(ad); err != nil {
			t.Fatal(err)
		}
	}

	dir := t.TempDir()
	cfg := Config{Table: "history", Directory: dir, RollJobs: len(want), RollInterval: Duration(200 * time.Millisecond),
		Container: container, Format: format}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	raw, err := cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := c.CreateExporter(context.Background(), db.ExporterDef{Name: "hard", Kind: Kind, Config: raw}); err != nil {
		t.Fatal(err)
	}
	w, err := NewNamedWriter(cfg, "hard")
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner("hard", cfg, c, w, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	defer func() { cancel(); <-done }()

	read := func() int {
		var err error
		l, err = dropboxrestore.List(dir)
		if err != nil {
			t.Fatal(err)
		}
		got, readErrs = map[string]*classad.ClassAd{}, nil
		n := 0
		for _, b := range l.Batches {
			if b.Manifest == nil {
				return 0 // still being written
			}
			n += b.Manifest.Records
			recs, rerr := dropboxrestore.ReadBatch(b)
			if rerr != nil {
				readErrs = append(readErrs, rerr)
			}
			for _, rec := range recs {
				id, _ := rec.Ad.EvaluateAttrString("GlobalJobId")
				got[id] = rec.Ad
			}
		}
		return n
	}
	waitFor(t, func() bool { return read() >= len(want) })
	return want, got, readErrs, l
}

// A dropbox in the wire record format restores every value exactly: strings holding newlines,
// carriage returns, tabs, quotes, backslashes (trailing ones too), NUL, bytes that are not UTF-8
// and long ones, whole and inside lists, nested ads and expressions. Frames get the wire record by
// default; a tarball gets it when asked.
func TestDropboxRoundTripsHardValues(t *testing.T) {
	for _, tc := range []struct {
		name      string
		container ContainerFormat
		format    RecordFormat
	}{
		{"frames-default", ContainerFrames, ""},
		{"targz-wire", ContainerTarGz, FormatWire},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, got, readErrs, l := exportHardValues(t, tc.container, tc.format)
			for _, err := range readErrs {
				t.Errorf("read error: %v", err)
			}
			for _, b := range l.Batches {
				if b.Manifest.RecordFormat != string(FormatWire) {
					t.Errorf("%s: manifest RecordFormat = %q, want %q", b.Path, b.Manifest.RecordFormat, FormatWire)
				}
			}
			for _, ad := range want {
				id, _ := ad.EvaluateAttrString("GlobalJobId")
				if d := hardad.Same(ad, got[id]); d != nil {
					t.Errorf("%s: %v", id, d)
				}
			}
		})
	}
}

// A dropbox in old-ClassAd text -- the tarball default, and what every dropbox held before -- is
// read exactly or not at all: a record the text could not delimit is reported with its batch, and
// none comes back holding a different value.
func TestOldTextDropboxIsExactOrReported(t *testing.T) {
	want, got, readErrs, _ := exportHardValues(t, ContainerTarGz, "")
	missing := 0
	for _, ad := range want {
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		g, ok := got[id]
		if !ok {
			missing++
			continue
		}
		if d := hardad.Same(ad, g); d != nil {
			t.Errorf("%s came back different: %v", id, d)
		}
	}
	if missing == 0 {
		t.Fatal("every hard value came back from old-ClassAd text; this test expects some it cannot carry")
	}
	joined := fmt.Sprint(readErrs)
	if !strings.Contains(joined, fmt.Sprintf("%d record(s) could not be read", missing)) {
		t.Errorf("%d record(s) missing, but the read errors do not say so: %s", missing, joined)
	}
}

func TestDefaultFormatFollowsTheContainer(t *testing.T) {
	for c, want := range map[ContainerFormat]RecordFormat{ContainerFrames: FormatWire, ContainerTarGz: FormatClassAd, "": FormatClassAd} {
		cfg := Config{Table: "history", Directory: "/d", Container: c}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		if cfg.Format != want {
			t.Errorf("container %q: default format %q, want %q", c, cfg.Format, want)
		}
	}
	// An explicit format wins over the container's default, in both directions.
	cfg := Config{Table: "history", Directory: "/d", Container: ContainerFrames, Format: FormatClassAd}
	if err := cfg.Validate(); err != nil || cfg.Format != FormatClassAd {
		t.Errorf("explicit classad on frames: format %q, err %v", cfg.Format, err)
	}
}

// A wire dropbox's loss report stays old-ClassAd text under the .ad name a consumer watches for.
func TestWireLossReportIsText(t *testing.T) {
	body, err := buildLossReport("x", "history", 1, 2, 3, FormatWire)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := classad.ParseOld(body); err != nil {
		t.Errorf("loss report is not old-ClassAd text: %v", err)
	}
	if FormatWire.lossExt() != ".ad" {
		t.Errorf("lossExt = %q, want .ad", FormatWire.lossExt())
	}
}

// The wire record drops private attributes, as the other formats do.
func TestWireRecordDropsPrivateAttributes(t *testing.T) {
	ad := classad.New()
	ad.InsertAttrString("ClaimId", "secret")
	ad.InsertAttrString("_condor_privThing", "secret")
	ad.InsertAttrString("Owner", "alice")
	body, err := marshalRecord(ad, FormatWire)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(body, "secret") {
		t.Error("wire record holds a private attribute's value")
	}
	if !strings.Contains(body, "alice") {
		t.Error("wire record lost a public attribute")
	}
}
