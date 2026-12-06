package dropboxrestore

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/dropboxframe"
	"github.com/htcondor/htcondordb/dropboxmanifest"
	"github.com/htcondor/htcondordb/historyimport"
	"github.com/htcondor/htcondordb/internal/hardad"
)

// writeRecords writes bodies as one batch in container ("targz" or "frames"), and, when
// recordFormat is not "-", a manifest naming that record format ("" for a manifest written before
// manifests named it).
func writeRecords(t *testing.T, dir string, seq uint64, container, recordFormat string, bodies [][]byte) {
	t.Helper()
	var buf bytes.Buffer
	ext := ".tar.gz"
	if container == "frames" {
		ext = ".cadf"
		fw, err := dropboxframe.NewWriter(&buf, dropboxframe.MinFrameBytesFloor)
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range bodies {
			if err := fw.Write(b); err != nil {
				t.Fatal(err)
			}
		}
		if err := fw.Close(); err != nil {
			t.Fatal(err)
		}
	} else {
		zw := gzip.NewWriter(&buf)
		tw := tar.NewWriter(zw)
		for i, b := range bodies {
			if err := tw.WriteHeader(&tar.Header{Name: fmt.Sprintf("%06d-r", i), Mode: 0o600, Size: int64(len(b))}); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write(b); err != nil {
				t.Fatal(err)
			}
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, fmt.Sprintf("batch-%08d-1700000000%s", seq, ext))
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	if recordFormat == "-" {
		return
	}
	sum, n, err := dropboxmanifest.HashFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m := &dropboxmanifest.Manifest{Format: dropboxmanifest.Format, File: filepath.Base(path), Seq: seq, Records: len(bodies),
		Bytes: n, SHA256: sum, Container: container, RecordFormat: recordFormat}
	if err := dropboxmanifest.Write(path, m, func(string) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func readAll(t *testing.T, dir string) (map[string]*classad.ClassAd, []error) {
	t.Helper()
	l, err := List(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]*classad.ClassAd{}
	var errs []error
	for _, b := range l.Batches {
		recs, rerr := ReadBatch(b)
		if rerr != nil {
			errs = append(errs, rerr)
		}
		for _, r := range recs {
			id, _ := r.Ad.EvaluateAttrString("GlobalJobId")
			got[id] = r.Ad
		}
	}
	return got, errs
}

func wireBodies(ads []*classad.ClassAd) [][]byte {
	out := make([][]byte, len(ads))
	for i, ad := range ads {
		out[i] = wire.EncodeInline(nil, ad.AST())
	}
	return out
}

// A wire batch reads back exactly in either container, whether its manifest names the format or
// there is no manifest and the reader recognizes the record by its first byte.
func TestWireRecordsReadExactly(t *testing.T) {
	ads := hardad.Ads(1)
	for _, tc := range []struct{ container, recordFormat string }{
		{"frames", "wire"}, {"targz", "wire"}, {"frames", "-"}, {"targz", "-"},
	} {
		t.Run(tc.container+"/"+tc.recordFormat, func(t *testing.T) {
			dir := t.TempDir()
			writeRecords(t, dir, 1, tc.container, tc.recordFormat, wireBodies(ads))
			got, errs := readAll(t, dir)
			for _, e := range errs {
				t.Errorf("read error: %v", e)
			}
			for _, ad := range ads {
				id, _ := ad.EvaluateAttrString("GlobalJobId")
				if d := hardad.Same(ad, got[id]); d != nil {
					t.Errorf("%s: %v", id, d)
				}
			}
		})
	}
}

// A manifest that names no record format predates wire records, so its batch is not read as wire
// records even when one opens with the wire magic byte.
func TestManifestWithoutRecordFormatIsNotReadAsWire(t *testing.T) {
	dir := t.TempDir()
	writeRecords(t, dir, 1, "targz", "", wireBodies(hardad.Ads(1)[:1]))
	got, errs := readAll(t, dir)
	if len(got) != 0 || !strings.Contains(fmt.Sprint(errs), "1 record(s) could not be read") {
		t.Errorf("read %d records, errors %v; want the record refused", len(got), errs)
	}
}

// A backup an older exporter wrote -- old-ClassAd text from MarshalOld, in a tarball or frames,
// with a manifest that names no record format or with none -- still restores. Each record comes
// back exactly or is reported with its batch; none comes back holding a different value. The
// strings the text could delimit, newlines included, come back exactly.
func TestOldTextBackupRestoresExactOrReported(t *testing.T) {
	ads := hardad.Ads(1)
	bodies := make([][]byte, len(ads))
	for i, ad := range ads {
		bodies[i] = []byte(ad.MarshalOld())
	}
	for _, tc := range []struct{ container, recordFormat string }{
		{"targz", "-"}, {"targz", ""}, {"frames", ""}, {"frames", "classad"},
	} {
		t.Run(tc.container+"/"+tc.recordFormat, func(t *testing.T) {
			dir := t.TempDir()
			writeRecords(t, dir, 1, tc.container, tc.recordFormat, bodies)
			got, errs := readAll(t, dir)
			missing := 0
			for i, ad := range ads {
				id, _ := ad.EvaluateAttrString("GlobalJobId")
				s := hardad.Strings[i]
				// What old-ClassAd text cannot say: a quote before a newline, and a string ending
				// in a backslash anywhere but as a whole value (hardad.Ad also lists it).
				recoverable := !strings.Contains(s, "\"\n") && !strings.HasSuffix(s, `\`)
				g, ok := got[id]
				if !ok {
					missing++
					if recoverable {
						t.Errorf("%s (%q): not restored, though old-ClassAd text can carry it", id, s)
					}
					continue
				}
				if d := hardad.Same(ad, g); d != nil {
					t.Errorf("%s (%q) came back different: %v", id, s, d)
				}
			}
			if missing == 0 {
				t.Fatal("every hard value restored; this test expects some old-ClassAd text cannot carry")
			}
			if want := fmt.Sprintf("%d record(s) could not be read", missing); !strings.Contains(fmt.Sprint(errs), want) {
				t.Errorf("%d record(s) missing, but the read errors do not say so: %v", missing, errs)
			}
		})
	}
}

// A JSON record is reported, not silently dropped: this tool does not restore JSON dropboxes.
func TestJSONRecordsAreReported(t *testing.T) {
	dir := t.TempDir()
	ad := hardad.Ad(1, "plain")
	j, err := ad.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	writeRecords(t, dir, 1, "targz", "-", [][]byte{j})
	_, errs := readAll(t, dir)
	if !strings.Contains(fmt.Sprint(errs), "JSON") {
		t.Errorf("a JSON record was not reported: %v", errs)
	}
}

// rpcDBWriter is the writer the restore command uses, over a real dbrpc connection to an
// in-process server.
func rpcDBWriter(t *testing.T, cat *db.Catalog) *historyimport.DBWriter {
	t.Helper()
	s := dbrpc.NewServerCatalog(cat)
	cp, sp := net.Pipe()
	go func() { _ = s.ServeConnOpts(dbrpc.NewStreamConn(sp), dbrpc.ServeOptions{Privileged: true}) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp))
	t.Cleanup(func() { _ = c.Close(); s.Close() })
	return &historyimport.DBWriter{Client: c}
}

// Restoring through the command's writer stores each record exactly or reports it NOT RESTORED,
// and carries on: the archive append it goes through carries old-ClassAd text, which used to store
// a string holding a newline with a ';' spliced in.
func TestRestoreStoresExactlyOrReportsNotRestored(t *testing.T) {
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	dir := t.TempDir()
	ads := hardad.Ads(1)
	writeRecords(t, dir, 1, "frames", "wire", wireBodies(ads))

	res, err := Restore(context.Background(), rpcDBWriter(t, cat), Options{Dir: dir, Table: "history", SkipDedup: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Records != len(ads) || res.Appended+res.NotRestored != len(ads) || res.NotRestored == 0 {
		t.Fatalf("result %+v: want %d records, each appended or not restored, some not restored", res, len(ads))
	}
	arch, ok := cat.ArchiveTable("history")
	if !ok {
		t.Fatal("no archive table")
	}
	seq, err := arch.Query("true")
	if err != nil {
		t.Fatal(err)
	}
	stored := 0
	want := map[string]*classad.ClassAd{}
	for _, ad := range ads {
		id, _ := ad.EvaluateAttrString("GlobalJobId")
		want[id] = ad
	}
	for g := range seq {
		stored++
		id, _ := g.EvaluateAttrString("GlobalJobId")
		if d := hardad.Same(want[id], g); d != nil {
			t.Errorf("%s stored a different value: %v", id, d)
		}
	}
	if stored != res.Appended {
		t.Errorf("archive holds %d records, restore appended %d", stored, res.Appended)
	}
	var rep bytes.Buffer
	res.Report(&rep)
	if !strings.Contains(rep.String(), fmt.Sprintf("NOT RESTORED: %d record(s)", res.NotRestored)) {
		t.Errorf("report does not count the records not restored:\n%s", rep.String())
	}
}
