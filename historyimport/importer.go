package historyimport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/oldad"
)

// ScheddNameAttr is stamped on every imported record with the discovered schedd's
// name, so an aggregated table stays attributable and dedupable across schedds
// (ClusterId/ProcId are unique only within a schedd; ScheddName + GlobalJobId are
// globally unique).
const ScheddNameAttr = "ScheddName"

// EnteredHistoryAttr carries the Unix time (seconds) the record's own event happened:
// for a completed job, its terminal-status transition (EnteredCurrentStatus), falling
// back to CompletionDate, and only to the import clock when the record carries neither.
// It is the record's OWN time, not when htcondordb read it, so it survives a re-import
// and is comparable with the same attribute on records that arrived by local tail --
// scheddsync derives it identically. Archive retention and the zone-mapped time index
// therefore measure one clock whatever path a record took.
//
// It always overwrites, as scheddsync does and for the same reason: HTCondor never writes
// this attribute and the schedd does not protect it, so any value already on a record
// pulled from a schedd came from the user (`+EnteredHistoryTime = 0` at submit, or
// condor_qedit) and would let a job misplace itself in every time-windowed query and break
// the zone map's ordering. Overwriting is safe to repeat because the value is DERIVED from
// the record: re-importing the same record stamps the same time, so the attribute does not
// drift as records move between stores.
//
// Duplicated here to keep the module free of a scheddsync import.
const EnteredHistoryAttr = "EnteredHistoryTime"

// errStopScan halts a newest-first history stream once it reaches records the
// archive already holds (recovery dedup): everything older is present too.
var errStopScan = errors.New("historyimport: reached already-archived records")

// ScheddRef identifies a schedd discovered in a pool.
type ScheddRef struct {
	Name    string
	Address string
}

// Discovery finds the schedds of a pool matching a constraint ("" = all).
type Discovery interface {
	Schedds(ctx context.Context, pool, constraint string) ([]ScheddRef, error)
}

// Source streams a schedd's completed-job history NEWEST FIRST, stopping the
// backward scan at the `since` cursor ("cluster.proc"; "" scans the whole
// retained history). It delivers each ad to yield; a yield error aborts the
// stream and is returned (errStopScan is used by the importer to stop early).
// limit caps the records pulled (0 = unlimited).
type Source interface {
	History(ctx context.Context, schedd ScheddRef, constraint, since string, limit int, yield func(*classad.ClassAd) error) error
}

// Writer appends stamped records to a table and reports whether one is already
// present (by GlobalJobId), the latter used only during recovery dedup.
type Writer interface {
	// Append adds a record. It need not be durable until Flush returns.
	Append(ctx context.Context, table string, ad *classad.ClassAd) error
	// Flush returns once every record appended to table is durable. The importer calls
	// it before persisting a cursor, so a cursor never gets ahead of the archive.
	Flush(ctx context.Context, table string) error
	Has(ctx context.Context, table, globalJobID string) (bool, error)
}

// Cursors durably persists a per-(job, schedd) resume position.
type Cursors interface {
	Get(job, schedd string) (cursor string, ok bool)
	Set(job, schedd, cursor string) error
}

// Importer runs history-import jobs against the injected discovery, source,
// writer, and cursor store. The dependencies are interfaces so the whole loop is
// unit-testable without a pool or a database.
type Importer struct {
	Disc Discovery
	Src  Source
	W    Writer
	Cur  Cursors
	Log  *slog.Logger
	Now  func() time.Time // injectable clock; defaults to time.Now

	// Skipped, if set, keeps the records skipped as not exact (see Stats.SkippedNotExact), saved
	// before the cursor advances past them. Unset, they are only logged.
	Skipped SkipStore

	// OnCycle, if set, is called after each RunLoop cycle with its stats and error
	// (the runner uses it to publish a status beat). Ignored by a bare RunJob.
	OnCycle func(Stats, error)
}

// Stats reports one RunJob cycle's outcome.
type Stats struct {
	Schedds  int // schedds imported successfully
	Failures int // schedds that errored (skipped; others still run)
	Imported int // records appended
	// SkippedTooDeep counts records not appended because a value in them nests deeper than the
	// archive can hold. They are passed over (the cursor advances past them) because the
	// refusal is permanent: retrying would stop the schedd's import at that record for good.
	SkippedTooDeep int
	// SkippedNotExact counts records not appended because the writer cannot carry a value in
	// them exactly (an error wrapping oldad.ErrNotExact): a string holding a newline, sent over
	// the text append operation, would be stored with a ';' spliced in. Like SkippedTooDeep the
	// refusal is permanent, so they are passed over.
	SkippedNotExact int
}

func (im *Importer) now() time.Time {
	if im.Now != nil {
		return im.Now()
	}
	return time.Now()
}

func (im *Importer) log() *slog.Logger {
	if im.Log != nil {
		return im.Log
	}
	return slog.Default()
}

// RunLoop runs job j once immediately and then every j.Interval until ctx is
// cancelled. A cycle error is logged and the loop continues (the next cycle
// retries from the persisted cursors); it returns ctx.Err() on cancellation.
// The exception is a refusal no retry can fix: the daemon reporting j.Table
// read-only (dbrpc.ErrTableReadOnly -- another writer in the daemon owns it)
// ends the loop with that error.
func (im *Importer) RunLoop(ctx context.Context, j Job) error {
	interval := j.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		st, err := im.RunJob(ctx, j)
		if errors.Is(err, dbrpc.ErrTableReadOnly) {
			im.log().Error("historyimport: target table is read-only (owned by another writer in the daemon); stopping",
				"job", j.Name, "table", j.Table, "err", err)
			if im.OnCycle != nil {
				im.OnCycle(st, err)
			}
			return err
		}
		if err != nil {
			im.log().Warn("historyimport: cycle failed", "job", j.Name, "err", err)
		} else {
			im.log().Info("historyimport: cycle complete",
				"job", j.Name, "schedds", st.Schedds, "failures", st.Failures, "imported", st.Imported,
				"skipped_too_deep", st.SkippedTooDeep, "skipped_not_exact", st.SkippedNotExact)
		}
		if im.OnCycle != nil {
			im.OnCycle(st, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}

// RunJob executes one cycle of job j: discover its pool's matching schedds, then
// import each schedd's new history. A single schedd's failure is logged and
// skipped so one unreachable schedd never blocks the rest of the pool.
func (im *Importer) RunJob(ctx context.Context, j Job) (Stats, error) {
	schedds, err := im.Disc.Schedds(ctx, j.Pool, j.ScheddConstraint)
	if err != nil {
		return Stats{}, fmt.Errorf("discover schedds in pool %q: %w", j.Pool, err)
	}
	var st Stats
	for _, sd := range schedds {
		if err := ctx.Err(); err != nil {
			return st, err
		}
		var n int
		var skipped skips
		if j.Source == SourceEpoch {
			n, skipped, err = im.importEpochSchedd(ctx, j, sd)
		} else {
			n, skipped, err = im.importSchedd(ctx, j, sd)
		}
		st.Imported += n
		st.SkippedTooDeep += skipped.tooDeep
		st.SkippedNotExact += skipped.notExact
		if errors.Is(err, dbrpc.ErrTableReadOnly) {
			// Every schedd would fail the same way: stop the cycle rather than
			// querying the rest of the pool for records that cannot be stored.
			st.Failures++
			return st, fmt.Errorf("importing into %q: %w", j.Table, err)
		}
		if err != nil {
			st.Failures++
			im.log().Warn("historyimport: schedd import failed",
				"job", j.Name, "schedd", sd.Name, "imported", n, "err", err)
			continue
		}
		st.Schedds++
	}
	return st, nil
}

// importSchedd pulls one schedd's history newer than its cursor and appends it.
//
// Steady state: the cursor is set, so `since` makes the schedd stop the backward
// scan at the last-imported job — every returned record is new, no dedup needed.
// Recovery/bootstrap: with no cursor, it scans (bounded by MaxPerCycle) with
// dedup on, checking each newest-first record against the archive and stopping at
// the first one already present (older ones are present too). The cursor is
// advanced to the newest record seen and persisted only after the batch lands, so
// a crash re-imports at most the un-persisted tail (at-least-once), which the
// recovery dedup then absorbs.
func (im *Importer) importSchedd(ctx context.Context, j Job, sd ScheddRef) (imported int, skipped skips, err error) {
	since, hasCursor := im.Cur.Get(j.Name, sd.Name)
	dedup := !hasCursor

	var newest string
	err = im.Src.History(ctx, sd, j.Constraint, since, j.MaxPerCycle, func(ad *classad.ClassAd) error {
		id := jobKey(ad)
		if id == "" {
			return nil // no ClusterId/ProcId: not a job record, skip
		}
		if newest == "" {
			newest = id // stream is newest-first, so the first record is the new cursor
		}
		if dedup {
			has, herr := im.W.Has(ctx, j.Table, globalJobID(ad, sd.Name, id))
			if herr != nil {
				return fmt.Errorf("dedup check: %w", herr)
			}
			if has {
				return errStopScan // reached the archived prefix
			}
		}
		stamp(ad, sd.Name, historyEventTime, im.now())
		if aerr := im.W.Append(ctx, j.Table, ad); aerr != nil {
			if im.skipRefused(j, sd, id, ad, aerr, &skipped) {
				return nil
			}
			return fmt.Errorf("append: %w", aerr)
		}
		imported++
		return nil
	})
	if err != nil && !errors.Is(err, errStopScan) {
		return imported, skipped, err
	}
	if err := im.saveSkipped(j, sd, skipped); err != nil {
		return imported, skipped, err
	}

	if newest != "" && newest != since {
		if ferr := im.W.Flush(ctx, j.Table); ferr != nil {
			return imported, skipped, fmt.Errorf("flush: %w", ferr)
		}
		if serr := im.Cur.Set(j.Name, sd.Name, newest); serr != nil {
			return imported, skipped, fmt.Errorf("persist cursor: %w", serr)
		}
	}
	return imported, skipped, nil
}

// skips counts the records one schedd's import passed over, by reason, and holds the ones that can
// be imported later.
type skips struct {
	tooDeep  int
	notExact int
	keep     []*classad.ClassAd // the not-exact records, for Importer.Skipped
}

// saveSkipped hands the records skipped as not exact to im.Skipped, before the cursor moves past
// them. A failure is the cycle's error, so the cursor stays and the next cycle meets them again.
func (im *Importer) saveSkipped(j Job, sd ScheddRef, s skips) error {
	if im.Skipped == nil || len(s.keep) == 0 {
		return nil
	}
	if err := im.Skipped.Save(j, sd.Name, s.keep); err != nil {
		return fmt.Errorf("saving %d skipped record(s): %w", len(s.keep), err)
	}
	return nil
}

// skipRefused reports whether an Append error is a permanent refusal of the record, counting and
// logging the skip when so. Two refusals are permanent -- the same record is refused on every
// retry -- so the importer must pass over them: returning one as a cycle error would leave the
// cursor short of the record, and every later cycle would stop on it again, ending that schedd's
// import for good.
//
//   - The archive refuses a value nested deeper than it can hold. Both writers report it the same
//     way (dbrpc.ErrTooDeep is db.ErrTooDeep).
//   - DBWriter refuses a record the server's archive append cannot carry exactly (oldad.ErrNotExact):
//     against a server without the wire-form append, any value old-ClassAd text cannot hold; against
//     any server, a top-level name it cannot write. The record is kept in s for Importer.Skipped, to
//     be imported once the server can carry it.
func (im *Importer) skipRefused(j Job, sd ScheddRef, record string, ad *classad.ClassAd, err error, s *skips) bool {
	switch {
	case errors.Is(err, dbrpc.ErrTooDeep):
		s.tooDeep++
		im.log().Warn("historyimport: skipping record with a value that nests too deeply to store",
			"job", j.Name, "schedd", sd.Name, "record", record, "err", err)
		return true
	case errors.Is(err, oldad.ErrNotExact):
		s.notExact++
		s.keep = append(s.keep, ad)
		im.log().Warn("historyimport: skipping record with a value the archive append cannot carry exactly",
			"job", j.Name, "schedd", sd.Name, "record", record, "err", err)
		return true
	}
	return false
}

// historyEventTime is a completed job's entry into history: the schedd writes a job to
// history when it leaves the queue, i.e. at its terminal-status transition, so
// EnteredCurrentStatus is the faithful time. It falls back to CompletionDate, which is
// set only when a job completes normally.
//
// Both legs are guarded > 0 deliberately. CompletionDate is 0 on a job that was removed
// rather than completed, and an unguarded 0 would make every removed job the oldest
// record in the archive -- the first thing an age-ordered retention pass evicts.
func historyEventTime(ad *classad.ClassAd) (int64, bool) {
	if v, ok := ad.EvaluateAttrInt("EnteredCurrentStatus"); ok && v > 0 {
		return v, true
	}
	if v, ok := ad.EvaluateAttrInt("CompletionDate"); ok && v > 0 {
		return v, true
	}
	return 0, false
}

// stamp writes ScheddName (authoritative, from discovery) and EnteredHistoryTime derived
// from the record itself via eventTime, overwriting whatever the schedd handed us. now
// supplies the import clock, used only when the record carries no time of its own -- the
// one leg that is not reproducible from the record, and so the one that can differ between
// two stores that imported the same record.
func stamp(ad *classad.ClassAd, scheddName string, eventTime func(*classad.ClassAd) (int64, bool), now time.Time) {
	ad.InsertAttrString(ScheddNameAttr, scheddName)
	when, ok := eventTime(ad)
	if !ok {
		when = now.Unix()
	}
	ad.InsertAttr(EnteredHistoryAttr, when)
}

// jobKey returns "cluster.proc" for a job ad, or "" if it lacks the ids. This is
// the per-schedd cursor and the `since` value condor_history understands.
func jobKey(ad *classad.ClassAd) string {
	cluster, ok := ad.EvaluateAttrInt("ClusterId")
	if !ok {
		return ""
	}
	proc, ok := ad.EvaluateAttrInt("ProcId")
	if !ok {
		return ""
	}
	return fmt.Sprintf("%d.%d", cluster, proc)
}

// globalJobID is the cross-schedd-unique dedup key: the ad's own GlobalJobId when
// present, else synthesized from the schedd name and the job key.
func globalJobID(ad *classad.ClassAd, scheddName, jobkey string) string {
	if g, ok := ad.EvaluateAttrString("GlobalJobId"); ok && g != "" {
		return g
	}
	return scheddName + "#" + jobkey
}
