package historyimport

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/ast"
	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"

	"github.com/htcondor/htcondordb/dropboxframe"
	"github.com/htcondor/htcondordb/dropboxmanifest"
)

// SkipStore keeps the records an import skipped because its writer could not carry them exactly,
// so they can be imported once it can. Save must be durable when it returns: the importer advances
// its cursor past the records right after.
type SkipStore interface {
	Save(job Job, schedd string, ads []*classad.ClassAd) error
}

// SkippedDropbox is a SkipStore that writes the records as an archive dropbox: one framed batch of
// wire records, with a manifest, per Save. Wire records are exact, and htcondordb-restore-dropbox
// reads the directory, so re-importing the records is a restore of it into the job's table.
type SkippedDropbox struct {
	Dir string

	mu sync.Mutex
}

// skippedBatch matches the batches SkippedDropbox writes, for their sequence numbers.
var skippedBatch = regexp.MustCompile(`^batch-(\d+)-(-?\d+)\.cadf$`)

// Save writes ads as the directory's next batch, durably: data, then the rename, then the
// directory, then the manifest.
func (s *SkippedDropbox) Save(job Job, schedd string, ads []*classad.ClassAd) error {
	if len(ads) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return fmt.Errorf("history-import: skipped-record directory: %w", err)
	}
	prev, err := s.lastSeq()
	if err != nil {
		return err
	}
	seq := prev + 1
	now := time.Now().Unix()
	final := filepath.Join(s.Dir, fmt.Sprintf("batch-%08d-%d.cadf", seq, now))
	f, err := os.CreateTemp(s.Dir, ".batch-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	fail := func(err error) error {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("history-import: saving skipped records: %w", err)
	}
	fw, err := dropboxframe.NewWriter(f, dropboxframe.DefaultMinFrameBytes)
	if err != nil {
		return fail(err)
	}
	for _, ad := range ads {
		a := ad.Redacted().AST()
		if a == nil {
			a = &ast.ClassAd{}
		}
		if err := fw.Write(wire.EncodeInline(nil, a)); err != nil {
			return fail(err)
		}
	}
	if err := fw.Close(); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := syncDir(s.Dir); err != nil {
		return err
	}
	sum, n, err := dropboxmanifest.HashFile(final)
	if err != nil {
		return err
	}
	m := &dropboxmanifest.Manifest{
		Format: dropboxmanifest.Format, File: filepath.Base(final), Seq: seq, PrevSeq: prev,
		Records: len(ads), Bytes: n, SHA256: sum, Container: "frames",
		Exporter: "history-import " + job.Name + " from " + schedd, Table: job.Table,
		RecordFormat: "wire",
	}
	return dropboxmanifest.Write(final, m, syncDir)
}

// lastSeq is the highest batch sequence number in the directory, 0 if there is none.
func (s *SkippedDropbox) lastSeq() (uint64, error) {
	entries, err := os.ReadDir(s.Dir)
	if err != nil {
		return 0, err
	}
	var last uint64
	for _, e := range entries {
		if m := skippedBatch.FindStringSubmatch(e.Name()); m != nil {
			if n, err := strconv.ParseUint(m[1], 10, 64); err == nil && n > last {
				last = n
			}
		}
	}
	return last, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	_ = d.Sync() // not every filesystem syncs a directory; the rename is ordered after the data anyway
	return d.Close()
}
