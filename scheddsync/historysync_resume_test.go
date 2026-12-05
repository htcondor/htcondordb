package scheddsync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
)

// resumeFlavor is one source the shared history tailer serves: the completed-job history file
// or the epoch (per-run-instance) file.
type resumeFlavor struct {
	name    string
	newSync func(*db.ArchiveTable, HistorySyncConfig) *HistorySync
	// record renders one record for cluster c; pad adds that many bytes to vary record sizes.
	record func(c, pad int) string
}

var resumeFlavors = []resumeFlavor{
	{
		name:    "history",
		newSync: NewHistorySync,
		record: func(c, pad int) string {
			return fmt.Sprintf("Owner = \"user%d\"\nClusterId = %d\nProcId = 0\nJobStatus = 4\nCompletionDate = %d\nPad = \"%s\"\n*** Offset = 0 ClusterId = %d ProcId = 0\n",
				c, c, 1700000000+c, strings.Repeat("x", pad), c)
		},
	},
	{
		name:    "epoch",
		newSync: NewJobEpochSync,
		record: func(c, pad int) string {
			return fmt.Sprintf("Owner = \"user%d\"\nClusterId = %d\nProcId = 0\nRunInstanceID = 0\nEpochAdType = \"EPOCH\"\nEpochWriteDate = %d\nPad = \"%s\"\n*** EPOCH ClusterId=%d ProcId=0 RunInstanceId=0 Owner=\"user%d\"\n",
				c, c, 1700000000+c, strings.Repeat("x", pad), c, c)
		},
	},
}

// resumeHarness bundles what each resume test needs: a history directory, a position store, a
// log capture and a count of resync (retention-gap) events.
type resumeHarness struct {
	t       *testing.T
	f       resumeFlavor
	dir     string
	path    string
	store   *FileStore
	logs    bytes.Buffer
	resyncs int
}

func newResumeHarness(t *testing.T, f resumeFlavor) *resumeHarness {
	dir := t.TempDir()
	return &resumeHarness{
		t: t, f: f, dir: dir, path: filepath.Join(dir, "history"),
		store: &FileStore{Path: filepath.Join(dir, "state", "history.pos")},
	}
}

func (h *resumeHarness) records(pad int, clusters ...int) string {
	var b strings.Builder
	for _, c := range clusters {
		b.WriteString(h.f.record(c, pad))
	}
	return b.String()
}

// poll runs one fresh syncer (a daemon start) against arch.
func (h *resumeHarness) poll(arch *db.ArchiveTable) *HistorySync {
	h.t.Helper()
	s := h.f.newSync(arch, HistorySyncConfig{
		Filename: h.path, Store: h.store,
		Logger:   slog.New(slog.NewTextHandler(&h.logs, nil)),
		OnResync: func(ResyncEvent) { h.resyncs++ },
	})
	if err := s.Poll(context.Background()); err != nil {
		h.t.Fatal(err)
	}
	return s
}

// editPos rewrites the saved position as generic JSON, so a test can forge exactly the fields a
// production failure would present.
func (h *resumeHarness) editPos(edit func(map[string]any)) {
	h.t.Helper()
	blob, ok, err := h.store.Load()
	if err != nil || !ok {
		h.t.Fatalf("no saved position (ok=%v err=%v)", ok, err)
	}
	m := map[string]any{}
	if err := json.Unmarshal(blob, &m); err != nil {
		h.t.Fatal(err)
	}
	edit(m)
	out, err := json.Marshal(m)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.store.Save(out); err != nil {
		h.t.Fatal(err)
	}
}

// identityOf returns path's (dev, ino, size) in the position's JSON shape.
func (h *resumeHarness) identityOf(path string) map[string]any {
	h.t.Helper()
	id, err := statIdentity(path)
	if err != nil {
		h.t.Fatal(err)
	}
	b, _ := json.Marshal(id)
	m := map[string]any{}
	_ = json.Unmarshal(b, &m)
	return m
}

func (h *resumeHarness) savedOffset() int64 {
	h.t.Helper()
	var off int64
	h.editPos(func(m map[string]any) { off = int64(m["offset"].(float64)) })
	return off
}

// setMtime orders the rotation chain deterministically (it is sorted by modification time).
func setMtime(t *testing.T, path string, at time.Time) {
	t.Helper()
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

// wantClusters asserts the archive holds exactly the given clusters, each once.
func wantClusters(t *testing.T, s *HistorySync, clusters ...int) {
	t.Helper()
	if got := s.archive.Count(); got != len(clusters) {
		t.Errorf("archive holds %d records, want %d (clusters %v)", got, len(clusters), clusters)
	}
	for _, c := range clusters {
		if n := archiveClusterCount(t, s, c); n != 1 {
			t.Errorf("cluster %d appears %d times, want exactly 1", c, n)
		}
	}
}

// setupReusedInode reproduces the ap40 failure. The syncer saves a position in the current
// history file and stops. While it is down, more jobs complete, the file rotates twice, and
// retention deletes the saved file; a newer rotated file gets its inode. The position is forged
// to name that file's identity, which is what a reused inode presents. Returns the harness and
// the archive; the archive holds 1-3, record 4 is lost with the deleted file, 5-7 are in the
// rotated file that took the inode, and 8 is in the current file.
func setupReusedInode(t *testing.T, f resumeFlavor, legacy bool) (*resumeHarness, *db.ArchiveTable) {
	h := newResumeHarness(t, f)
	arch, cleanup := newArchive(t)
	t.Cleanup(cleanup)
	base := time.Unix(1700000000, 0)

	writeFile(t, h.path, h.records(10, 1, 2, 3))
	h.poll(arch)
	saved := h.savedOffset()

	appendFile(t, h.path, h.records(10, 4))
	r1 := h.path + ".r1"
	if err := os.Rename(h.path, r1); err != nil {
		t.Fatal(err)
	}
	// Records of a different size than the saved file's, so the saved offset falls mid-record.
	r2 := h.path + ".r2"
	rec5, rec6 := h.f.record(5, 97), h.f.record(6, 97)
	writeFile(t, r2, rec5+rec6+h.f.record(7, 97))
	for _, b := range []int64{int64(len(rec5)), int64(len(rec5) + len(rec6))} {
		if b == saved {
			t.Fatalf("test setup: saved offset %d is a record boundary in the reusing file", saved)
		}
	}
	setMtime(t, r2, base)
	writeFile(t, h.path, h.records(10, 8))
	setMtime(t, h.path, base.Add(time.Hour))
	if err := os.Remove(r1); err != nil { // retention deletes the saved file
		t.Fatal(err)
	}

	h.editPos(func(m map[string]any) {
		m["file"] = h.identityOf(r2)
		if legacy {
			delete(m, "head")
			delete(m, "head_len")
		}
	})
	return h, arch
}

// TestHistoryResumeRejectsReusedInode: a saved position whose (dev, ino) now names a different
// file is rejected, reported as a retention gap, and recovery re-walks the chain against the
// archive: everything still on disk is appended once, nothing is read from the stale offset.
func TestHistoryResumeRejectsReusedInode(t *testing.T) {
	for _, f := range resumeFlavors {
		t.Run(f.name, func(t *testing.T) {
			h, arch := setupReusedInode(t, f, false)
			s := h.poll(arch)
			wantClusters(t, s, 1, 2, 3, 5, 6, 7, 8)
			if h.resyncs != 1 {
				t.Errorf("resync events = %d, want 1 (the saved file is gone)", h.resyncs)
			}
			if !strings.Contains(h.logs.String(), "inode was reused") {
				t.Errorf("no reused-inode log line; logs:\n%s", h.logs.String())
			}
			if strings.Contains(h.logs.String(), "unparseable") {
				t.Errorf("read from the stale offset; logs:\n%s", h.logs.String())
			}
		})
	}
}

// TestHistoryResumeLegacyPositionAtReusedInode: a position saved before fingerprints existed,
// whose offset lands mid-record in the file now at its inode, is treated as a reused inode.
func TestHistoryResumeLegacyPositionAtReusedInode(t *testing.T) {
	for _, f := range resumeFlavors {
		t.Run(f.name, func(t *testing.T) {
			h, arch := setupReusedInode(t, f, true)
			s := h.poll(arch)
			wantClusters(t, s, 1, 2, 3, 5, 6, 7, 8)
			if h.resyncs != 1 {
				t.Errorf("resync events = %d, want 1", h.resyncs)
			}
			if !strings.Contains(h.logs.String(), "treating the inode as reused") {
				t.Errorf("no reused-inode log line; logs:\n%s", h.logs.String())
			}
		})
	}
}

// TestHistoryResumeLegacyPositionRederives: a position with no fingerprint at a genuine record
// boundary is still not trusted (the inode might have been reused); the resume point is
// re-derived from the archive, without duplicates and without a gap event.
func TestHistoryResumeLegacyPositionRederives(t *testing.T) {
	for _, f := range resumeFlavors {
		t.Run(f.name, func(t *testing.T) {
			h := newResumeHarness(t, f)
			arch, cleanup := newArchive(t)
			defer cleanup()
			writeFile(t, h.path, h.records(10, 1, 2))
			h.poll(arch)
			h.editPos(func(m map[string]any) {
				delete(m, "head")
				delete(m, "head_len")
			})
			appendFile(t, h.path, h.records(10, 3))

			s := h.poll(arch)
			wantClusters(t, s, 1, 2, 3)
			if h.resyncs != 0 {
				t.Errorf("resync events = %d, want 0", h.resyncs)
			}
			if !strings.Contains(h.logs.String(), "no content fingerprint") {
				t.Errorf("no legacy-position log line; logs:\n%s", h.logs.String())
			}
		})
	}
}

// TestHistoryResumeRejectsBadOffset: a fingerprint-matching position whose offset is past the
// end of the file, or not just after a record banner, is rejected and the resume point
// re-derived from the archive. Resuming there would skip record 3 or start mid-record.
func TestHistoryResumeRejectsBadOffset(t *testing.T) {
	for _, f := range resumeFlavors {
		t.Run(f.name, func(t *testing.T) {
			rec := f.record(3, 10)
			firstNL := int64(strings.IndexByte(rec, '\n'))
			cases := []struct {
				name string
				off  func(saved, size int64) int64
			}{
				{"beyond-eof", func(_, size int64) int64 { return size + 100 }},
				{"mid-line", func(saved, _ int64) int64 { return saved + 3 }},
				{"after-attribute-line", func(saved, _ int64) int64 { return saved + firstNL + 1 }},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					h := newResumeHarness(t, f)
					arch, cleanup := newArchive(t)
					defer cleanup()
					writeFile(t, h.path, h.records(10, 1, 2))
					h.poll(arch)
					saved := h.savedOffset()
					appendFile(t, h.path, rec+h.records(10, 4))
					fi, err := os.Stat(h.path)
					if err != nil {
						t.Fatal(err)
					}
					h.editPos(func(m map[string]any) { m["offset"] = tc.off(saved, fi.Size()) })

					s := h.poll(arch)
					wantClusters(t, s, 1, 2, 3, 4)
					if h.resyncs != 0 {
						t.Errorf("resync events = %d, want 0", h.resyncs)
					}
					if !strings.Contains(h.logs.String(), "not a record boundary") {
						t.Errorf("no boundary-rejection log line; logs:\n%s", h.logs.String())
					}
				})
			}
		})
	}
}

// TestHistoryResumeInPlace: a valid position resumes exactly where it left off -- in the current
// file, and in a rotated saved file. Restarting against a fresh, empty archive makes that
// observable: only records after the saved offset are read, where a rejected position would
// re-read the current file from its head.
func TestHistoryResumeInPlace(t *testing.T) {
	for _, f := range resumeFlavors {
		t.Run(f.name+"/current-file", func(t *testing.T) {
			h := newResumeHarness(t, f)
			arch, cleanup := newArchive(t)
			defer cleanup()
			writeFile(t, h.path, h.records(10, 1, 2))
			h.poll(arch)
			// Grow the file past the fingerprint window between checkpoints, so the saved
			// fingerprint is recomputed over the full window.
			appendFile(t, h.path, h.records(2000, 3, 4, 5))
			if s := h.poll(arch); s.headLen != headFingerprintMax {
				t.Fatalf("fingerprint covers %d bytes, want %d", s.headLen, headFingerprintMax)
			}
			appendFile(t, h.path, h.records(10, 6))

			fresh, cleanup2 := newArchive(t)
			defer cleanup2()
			s := h.poll(fresh)
			wantClusters(t, s, 6)
			if strings.Contains(h.logs.String(), "rejected") {
				t.Errorf("valid position rejected; logs:\n%s", h.logs.String())
			}
		})
		t.Run(f.name+"/rotated-file", func(t *testing.T) {
			h := newResumeHarness(t, f)
			arch, cleanup := newArchive(t)
			defer cleanup()
			base := time.Unix(1700000000, 0)
			writeFile(t, h.path, h.records(10, 1, 2))
			h.poll(arch)
			appendFile(t, h.path, h.records(10, 3))
			if err := os.Rename(h.path, h.path+".1"); err != nil {
				t.Fatal(err)
			}
			setMtime(t, h.path+".1", base)
			writeFile(t, h.path, h.records(10, 4))
			setMtime(t, h.path, base.Add(time.Hour))

			fresh, cleanup2 := newArchive(t)
			defer cleanup2()
			s := h.poll(fresh)
			wantClusters(t, s, 3, 4)
			if h.resyncs != 0 || strings.Contains(h.logs.String(), "rejected") {
				t.Errorf("valid rotated position not resumed (resyncs=%d); logs:\n%s", h.resyncs, h.logs.String())
			}
		})
	}
}

// TestRecordBoundaryProblem covers the boundary check directly.
func TestRecordBoundaryProblem(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "history")
	r1, r2 := histRecord(1, 0, 4), histRecord(2, 0, 4)
	writeFile(t, p, r1+r2)
	n1, size := int64(len(r1)), int64(len(r1)+len(r2))
	for _, tc := range []struct {
		off  int64
		want bool // true: a valid resume point
	}{
		{0, true}, {n1, true}, {size, true},
		{-1, false}, {1, false}, {n1 - 1, false}, {n1 + 1, false},
		{int64(strings.IndexByte(r1, '\n') + 1), false}, // after a non-banner line
		{size + 1, false},
	} {
		if got := recordBoundaryProblem(p, tc.off) == ""; got != tc.want {
			t.Errorf("offset %d: valid = %v, want %v (%s)", tc.off, got, tc.want, recordBoundaryProblem(p, tc.off))
		}
	}

	// A line longer than the look-back window ending at the offset cannot be a banner.
	long := filepath.Join(dir, "long")
	body := strings.Repeat("x", boundaryWindow+10) + "\n"
	writeFile(t, long, body)
	if recordBoundaryProblem(long, int64(len(body))) == "" {
		t.Error("an over-long non-banner line was accepted as a record boundary")
	}
}
