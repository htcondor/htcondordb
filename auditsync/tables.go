package auditsync

import (
	"fmt"
	"log/slog"
	"strings"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/golang-htcondor/audit"
)

// The collector's tables.
const (
	TableAudit   = "audit"         // archive: one row per record, plus check rows
	TableSources = "audit_sources" // mutable: one row per source, keyed by Source.Name
)

// Tables are the tables the collector writes in process. The daemon registers them as owned, so
// clients may read and watch them but not write or drop them.
func Tables() []string { return []string{TableAudit, TableSources} }

var (
	auditCategorical = []string{audit.AttrStreamID, AttrSource, audit.AttrHost, audit.AttrSubsys, audit.AttrDaemonName,
		audit.AttrType, audit.AttrOutcome, audit.AttrAuthenticatedAs, audit.AttrUser}
	auditValue = []string{audit.AttrSeq}
	// IngestTime is what retention measures (Unix seconds); Time (nanoseconds) narrows reads by
	// when the event happened.
	auditZones = []string{AttrIngestTime, audit.AttrTime}
)

// ArchiveOptions sets the audit archive's retention. Zero values mean no cap.
type ArchiveOptions struct {
	MaxBytes int64
	// MaxAge, in seconds, is measured against IngestTime.
	MaxAge float64
	// SegmentSize applies only when the archive is created; 0 is the library default.
	SegmentSize int
}

type tables struct {
	audit   *db.ArchiveTable
	sources *db.DB
}

func ensureTables(cat *db.Catalog, opts ArchiveOptions, log *slog.Logger) (*tables, error) {
	a, err := cat.CreateArchiveTable(TableAudit, db.ArchiveConfig{
		SegmentSize: opts.SegmentSize, CategoricalAttrs: auditCategorical, ValueAttrs: auditValue, ZoneAttrs: auditZones,
	})
	if err != nil {
		return nil, fmt.Errorf("auditsync: creating archive %s: %w", TableAudit, err)
	}
	r := a.Retention()
	target := int64(0)
	if opts.MaxBytes > 0 {
		target = opts.MaxBytes - opts.MaxBytes/4
	}
	want := r
	want.MaxBytes, want.TargetBytes, want.EvictByAttr = opts.MaxBytes, target, AttrIngestTime
	want.MaxAge = opts.MaxAge
	if opts.MaxAge > 0 {
		want.MaxAgeAttr = AttrIngestTime
	}
	if want != r {
		if err := a.SetRetention(want); err != nil {
			log.Error("auditsync: setting the audit archive's retention", "max_bytes", opts.MaxBytes,
				"max_age_seconds", opts.MaxAge, "err", err)
		}
	}
	src, err := cat.CreateTable(TableSources)
	if err != nil {
		return nil, fmt.Errorf("auditsync: creating %s: %w", TableSources, err)
	}
	return &tables{audit: a, sources: src}, nil
}

// heldTail is what the archive already holds of one stream from the Seq a session resumes at:
// rows are appended in Seq order, so those are a prefix of what the session re-sends, and only
// the last Seq needs its row types remembered.
type heldTail struct {
	max   int64
	types map[string]bool
}

// sink appends rows to the audit archive, skipping those a previous session appended past the
// cursor it committed (rows are keyed by (StreamId, Seq), and check rows by (StreamId, Seq, Type)).
type sink struct {
	arch     *db.ArchiveTable
	appendAd func(*classad.ClassAd) error
	held     map[string]heldTail
}

func newSink(a *db.ArchiveTable) *sink {
	return &sink{arch: a, appendAd: a.AppendDeferred, held: map[string]heldTail{}}
}

// begin forgets what was loaded: a new session re-reads the archive.
func (k *sink) begin() { k.held = map[string]heldTail{} }

// put appends row unless the archive already holds it. It reports whether it appended.
func (k *sink) put(row *classad.ClassAd) (bool, error) {
	sid, _ := row.EvaluateAttrString(audit.AttrStreamID)
	seq, _ := row.EvaluateAttrInt(audit.AttrSeq)
	typ, _ := row.EvaluateAttrString(audit.AttrType)
	h, ok := k.held[sid]
	if !ok {
		var err error
		if h, err = k.load(sid, seq); err != nil {
			return false, err
		}
		k.held[sid] = h
	}
	if seq < h.max || (seq == h.max && h.types[typ]) {
		return false, nil
	}
	if err := k.appendAd(row); err != nil {
		return false, err
	}
	return true, nil
}

func (k *sink) load(sid string, from int64) (heldTail, error) {
	h := heldTail{types: map[string]bool{}}
	rows, err := k.arch.QueryProject(fmt.Sprintf("%s == %s && %s >= %d", audit.AttrStreamID, stringLit(sid), audit.AttrSeq, from),
		[]string{audit.AttrSeq, audit.AttrType})
	if err != nil {
		return h, fmt.Errorf("auditsync: reading what the archive holds of stream %s: %w", sid, err)
	}
	for vals := range rows {
		seq, err := vals[0].IntValue()
		if err != nil {
			continue
		}
		typ, _ := vals[1].StringValue()
		switch {
		case seq > h.max:
			h.max, h.types = seq, map[string]bool{typ: true}
		case seq == h.max:
			h.types[typ] = true
		}
	}
	return h, nil
}

// stringLit quotes s as a ClassAd string literal.
func stringLit(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`, "\t", `\t`)
	return `"` + r.Replace(s) + `"`
}
