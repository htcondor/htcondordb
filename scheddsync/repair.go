package scheddsync

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/golang-htcondor/classadlog"
)

// A key the store holds but cannot read takes no patch: SetAttribute and DeleteAttribute need the
// stored record as their base, so each update to it comes back from Commit as a db.UnappliedError
// and the row never moves again. What the store does accept is a whole write -- NewClassAd -- which
// needs no base, and which also takes the key out of the store's set of chains it keeps trying to
// collapse.
//
// So the tailer rewrites such a key whole from the log. A reconcile does it as it goes (see
// reconciler.finish). The incremental path has no ad to write, only the update that was refused,
// so it queues the key and builds the ad by reading the log from its start to the tailer's
// position, which is a read of the whole file, done in the poll: the tailer applies nothing else
// while it runs. That read is paced (repairPacing) so a store with many such keys, each refused on
// its next update, does not re-read a large log on every poll. A key the store refuses to take
// whole on repairMaxReads of them is given up on, so it does not cost one every period until the
// next reconcile; a key missed for a reason that may pass (a conflict, a commit error, a read that
// failed) is not charged.

// repairQueue is the incremental path's set of keys awaiting a whole rewrite.
type repairQueue struct {
	// keys maps each queued key to the number of reads after which the store refused its write.
	keys map[string]int
	// abandoned holds the keys given up on after repairMaxReads, which are not queued again: each
	// refused update to one would otherwise start its reads over. The next reconcile settles them.
	abandoned map[string]struct{}
	// nextAt is when the next read of the log for them may start; zero means at once.
	nextAt time.Time
}

func (q *repairQueue) add(keys []string) {
	for _, k := range keys {
		if _, gone := q.abandoned[k]; gone {
			continue
		}
		if q.keys == nil {
			q.keys = map[string]int{}
		}
		if _, ok := q.keys[k]; !ok {
			q.keys[k] = 0
		}
	}
}

// clear forgets every queued and abandoned key: a reconcile has read each one.
func (q *repairQueue) clear() { q.keys, q.abandoned = nil, nil }

// spent records a read after which the store refused to write keys whole, and returns the keys
// refused repairMaxReads times, which it moves from the queue to abandoned.
func (q *repairQueue) spent(keys []string) []string {
	var dropped []string
	for _, k := range keys {
		n, ok := q.keys[k]
		if !ok {
			continue
		}
		if n+1 < repairMaxReads {
			q.keys[k] = n + 1
			continue
		}
		delete(q.keys, k)
		if q.abandoned == nil {
			q.abandoned = map[string]struct{}{}
		}
		q.abandoned[k] = struct{}{}
		dropped = append(dropped, k)
	}
	return dropped
}

// repairMaxReads is how many reads of the log after which the store refuses a key's whole write
// it takes to leave the key to the next reconcile.
const repairMaxReads = 2

// repairMinInterval is the least time between two reads of the log for repairs, and
// repairCostFactor scales a read's own duration into the wait before the next, so repairs take at
// most about a tenth of the tailer's time however large the log is.
const (
	repairMinInterval = time.Minute
	repairCostFactor  = 10
)

func repairPacing(took time.Duration) time.Duration {
	return max(repairMinInterval, repairCostFactor*took)
}

// writeWholeAttempts bounds how many times writeWhole re-issues a write that conflicted. A conflict
// means another writer stored the key after this transaction began, so its value is at least as new;
// the next reconcile settles any that still conflict.
const writeWholeAttempts = 3

// wholeResult is what writeWhole did with each key.
type wholeResult struct {
	written []string // stored whole, or deleted
	// refused were turned down by the store (db.UnappliedError): it will not take this write, and
	// trying again cannot change that.
	refused []string
	// pending were not written for a reason a later attempt may not meet: a conflict on every
	// attempt, or a commit error. Whether a key in a failed commit landed is not known.
	pending []string
}

func (r wholeResult) notWritten() []string {
	return append(append([]string(nil), r.refused...), r.pending...)
}

// writeWhole stores each ad in ads whole and deletes each key in destroy, in transactions of at most
// reconcileBatch writes, re-issuing conflicted keys. Nothing else is written to these keys in the
// same transaction: a SetAttribute or DeleteAttribute ahead of the NewClassAd would take the patch
// path, which is what the store refuses for an unreadable key. A commit error other than a conflict
// or an unapplied write stops it: that batch and the rest are returned pending, with the error.
func writeWhole(table *db.DB, ads map[string]*classad.ClassAd, destroy []string) (wholeResult, error) {
	type write struct {
		key string
		ad  *classad.ClassAd // nil: delete
	}
	pending := make([]write, 0, len(ads)+len(destroy))
	for k, ad := range ads {
		pending = append(pending, write{k, ad})
	}
	for _, k := range destroy {
		pending = append(pending, write{k, nil})
	}
	var res wholeResult
	for start := 0; start < len(pending); start += reconcileBatch {
		end := min(start+reconcileBatch, len(pending))
		batch := pending[start:end]
		for attempt := 1; len(batch) > 0; attempt++ {
			tx := table.Begin()
			for _, w := range batch {
				if w.ad == nil {
					tx.DestroyClassAd(w.key)
				} else {
					tx.NewClassAd(w.key, w.ad)
				}
			}
			err := tx.Commit()
			if writeWholeCommitHook != nil {
				keys := make([]string, len(batch))
				for i, w := range batch {
					keys[i] = w.key
				}
				err = writeWholeCommitHook(keys, err)
			}
			if err == nil {
				for _, w := range batch {
					res.written = append(res.written, w.key)
				}
				break
			}
			var conflict *db.ConflictError
			var unapplied *db.UnappliedError
			switch {
			case errors.As(err, &conflict):
				// The rest landed; only the conflicted keys go round again.
				retry := keySet(conflict.Keys)
				var next []write
				for _, w := range batch {
					if _, ok := retry[w.key]; ok {
						next = append(next, w)
					} else {
						res.written = append(res.written, w.key)
					}
				}
				if attempt >= writeWholeAttempts {
					for _, w := range next {
						res.pending = append(res.pending, w.key)
					}
					next = nil
				}
				batch = next
			case errors.As(err, &unapplied):
				// classad reports unapplied keys only for a commit with no conflict, so a key refused
				// in a commit that also conflicted is counted written; it over-counts Repaired.
				refused := keySet(unapplied.Keys)
				for _, w := range batch {
					if _, no := refused[w.key]; no {
						res.refused = append(res.refused, w.key)
					} else {
						res.written = append(res.written, w.key)
					}
				}
				batch = nil
			default:
				// What this attempt carried -- on a retry, only the keys still conflicted; the
				// rest of the batch is already in written -- and every later batch.
				for _, w := range batch {
					res.pending = append(res.pending, w.key)
				}
				for _, w := range pending[end:] {
					res.pending = append(res.pending, w.key)
				}
				return res, err
			}
		}
	}
	return res, nil
}

// writeWholeCommitHook, when non-nil, replaces the error a whole write's commit returned, given the
// keys it wrote. Test-only (nil in production): a whole write the store refuses -- a value it cannot
// seal, say -- cannot be provoked from this package.
var writeWholeCommitHook func(keys []string, err error) error

func keySet(keys []string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}

// repairSampleSize bounds how many keys a repair summary names.
const repairSampleSize = 20

func sampleKeys(keys []string) []string {
	if len(keys) > repairSampleSize {
		return keys[:repairSampleSize]
	}
	return keys
}

// queueUnreadable queues for a whole rewrite the keys an incremental commit could not compose
// because the store could not read them. A value refused for nesting too deeply is not one of
// those: the key reads fine, and rewriting it from the log would drop the same value again.
func (s *JobSync) queueUnreadable(e *db.UnappliedError) {
	keys := make([]string, 0, len(e.Keys))
	for i, k := range e.Keys {
		if i < len(e.Errs) && e.Errs[i] != nil &&
			(errors.Is(e.Errs[i], db.ErrTooDeep) || errors.Is(e.Errs[i], collections.ErrClosed)) {
			continue
		}
		keys = append(keys, k)
	}
	s.repairs.add(keys)
}

// repairUnreadable rewrites the queued keys whole, each from its ad in the log as of the tailer's
// position. It runs only between transactions, when every op before that position is committed and
// none after it is, and only while the log the tailer read is still the one at the path; when it has
// been replaced, the reconcile that follows repairs every unreadable key anyway.
func (s *JobSync) repairUnreadable(ctx context.Context) {
	if len(s.repairs.keys) == 0 || s.explicit || s.reconciling || len(s.txs) > 0 {
		return
	}
	if now := time.Now(); now.Before(s.repairs.nextAt) {
		return
	}
	start := time.Now()
	keys := make(map[string]struct{}, len(s.repairs.keys))
	for k := range s.repairs.keys {
		keys[k] = struct{}{}
	}
	ads, absent, ok := s.readLogAds(ctx, keys)
	took := time.Since(start)
	s.repairs.nextAt = start.Add(repairPacing(took))
	if !ok {
		// Nothing was written and nothing was learned about the keys; they stay queued. The pacing
		// bounds what another read costs, and a replaced log brings a reconcile that settles them.
		return
	}

	// Group by table, finishing each ad the way a fresh load of the log would hold it.
	byTable := map[*db.DB]map[string]*classad.ClassAd{}
	destroys := map[*db.DB][]string{}
	for key := range keys {
		table := s.tableFor(key)
		if table == nil {
			continue
		}
		ad := ads[key]
		if _, gone := absent[key]; gone || ad == nil {
			// Not in the log. Usually the tailer has already applied the destroy, and then there
			// is nothing to repair; a key it still holds is deleted.
			if held(table, key) {
				destroys[table] = append(destroys[table], key)
			}
			continue
		}
		ad.InsertAttrString(KeyAttr, key)
		if byTable[table] == nil {
			byTable[table] = map[string]*classad.ClassAd{}
		}
		byTable[table][key] = ad
	}
	var all wholeResult
	var werr error
	// Cluster ads first, so a proc repaired alongside its cluster chains to the repaired ad.
	for _, table := range []*db.DB{s.clusters, s.users, s.jobsets, s.header, s.clusterprivate, s.target} {
		if byTable[table] == nil && destroys[table] == nil {
			continue
		}
		for key, ad := range byTable[table] {
			if parent, isProc := clusterKeyOf(key); isProc && table == s.target {
				if pad, ok := s.clusters.LookupClassAd(parent); ok {
					chainAttrsInto(ad, pad)
				}
			}
			s.stripTooDeepLogged(key, ad)
		}
		res, err := writeWhole(table, byTable[table], destroys[table])
		all.written = append(all.written, res.written...)
		all.refused = append(all.refused, res.refused...)
		all.pending = append(all.pending, res.pending...)
		if err != nil && werr == nil {
			werr = err
		}
		if table == s.clusters {
			s.rechainChildren(byTable[table], res.written)
		}
	}
	repaired := len(all.written)
	s.mRepaired.Add(int64(repaired))
	// A key leaves the queue once written, or once the read showed nothing to write. A key the
	// store refused is charged the read, toward repairMaxReads: the store has said it will not take
	// that write. A key not written for any other reason -- a conflict every time, a commit error --
	// stays queued uncharged, since the next read may well land it.
	stay := keySet(all.notWritten())
	for k := range keys {
		if _, ok := stay[k]; !ok {
			delete(s.repairs.keys, k)
		}
	}
	dropped := s.repairs.spent(all.refused)
	failed := all.notWritten()
	if repaired > 0 || len(failed) > 0 || werr != nil {
		attrs := []any{"repaired", repaired, "seconds", took.Seconds(), "offset", s.parser.GetNextOffset()}
		if len(failed) > 0 {
			attrs = append(attrs, "not_repaired", len(failed), "refused", len(all.refused),
				"sample", sampleKeys(failed))
		}
		if werr != nil {
			attrs = append(attrs, "err", werr.Error())
		}
		s.log.Warn("scheddsync: rewrote keys the table held but could not read", attrs...)
	}
	s.abandonRepairs(dropped)
	s.publishStatus(true)
}

// abandonRepairs logs, once, the keys the incremental path has given up on.
func (s *JobSync) abandonRepairs(keys []string) {
	if len(keys) == 0 {
		return
	}
	s.log.Warn("scheddsync: giving up on rewriting unreadable keys until the next reconcile",
		"count", len(keys), "reads_each", repairMaxReads, "sample", sampleKeys(keys))
}

// held reports whether table holds key, readable or not.
func held(table *db.DB, key string) bool {
	tx := table.Begin()
	defer tx.Abort()
	return tx.Has(key)
}

// rechainChildren copies a just-repaired cluster ad's attributes onto its proc rows that lack them.
// A proc created while its cluster ad could not be read was not chained to it.
func (s *JobSync) rechainChildren(clusters map[string]*classad.ClassAd, written []string) {
	tx := s.target.Begin()
	n := 0
	for _, ckey := range written {
		cad := clusters[ckey]
		if cad == nil {
			continue // a delete
		}
		for child := range s.children[ckey] {
			proc, ok := tx.LookupClassAd(child)
			if !ok || !chainAttrsInto(proc, cad) {
				continue
			}
			s.stripTooDeepLogged(child, proc)
			tx.NewClassAd(child, proc)
			n++
		}
	}
	if n == 0 {
		tx.Abort()
		return
	}
	if err := tx.Commit(); err != nil {
		s.log.Warn("scheddsync: could not chain repaired cluster ads to their procs; the next reconcile will",
			"err", err.Error())
	}
}

// readLogAds reads the log the tailer is following from its start to the tailer's position and
// returns the ad each of keys holds there, and the keys it does not hold (destroyed, or never
// written). ok is false when the log at the path is no longer the file the tailer read, or the read
// failed; nothing is to be written then.
func (s *JobSync) readLogAds(ctx context.Context, keys map[string]struct{}) (map[string]*classad.ClassAd, map[string]struct{}, bool) {
	end := s.parser.GetNextOffset()
	p := classadlog.NewParser(s.parser.GetFilename())
	if err := p.Open(); err != nil {
		return nil, nil, false
	}
	defer func() { _ = p.Close() }()
	fi, err := p.StatOpen()
	if err != nil {
		return nil, nil, false
	}
	if id := identityFromInfo(fi); (s.haveID && !sameFileIdentity(id, s.curID)) || id.Size < end {
		return nil, nil, false
	}
	ads := map[string]*classad.ClassAd{}
	absent := map[string]struct{}{}
	for p.CurrentOffset() < end {
		if ctx.Err() != nil {
			return nil, nil, false
		}
		e, rerr := p.ReadEntry()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			s.log.Warn("scheddsync: reading job_queue.log to repair unreadable keys failed", "err", rerr.Error())
			return nil, nil, false
		}
		if _, want := keys[e.Key]; !want {
			continue
		}
		switch e.OpType {
		case classadlog.OpNewClassAd:
			ad := classad.New()
			if e.MyType != "" && e.MyType != "(unknown)" {
				ad.InsertAttrString("MyType", e.MyType)
			}
			if e.TargetType != "" && e.TargetType != "(unknown)" {
				ad.InsertAttrString("TargetType", e.TargetType)
			}
			ads[e.Key] = ad
			delete(absent, e.Key)
		case classadlog.OpDestroyClassAd:
			delete(ads, e.Key)
			absent[e.Key] = struct{}{}
		case classadlog.OpSetAttribute:
			expr, perr := parseLogValue(e.Name, e.Value)
			if perr != nil {
				// Skipped by the incremental path too, which counted and logged it: the attribute
				// keeps its earlier value.
				continue
			}
			ad := ads[e.Key]
			if ad == nil {
				ad = classad.New()
				ads[e.Key] = ad
				delete(absent, e.Key)
			}
			ad.InsertExpr(e.Name, expr)
		case classadlog.OpDeleteAttribute:
			if ad := ads[e.Key]; ad != nil {
				ad.Delete(e.Name)
			}
		}
	}
	for k := range keys {
		if _, ok := ads[k]; !ok {
			absent[k] = struct{}{}
		}
	}
	return ads, absent, true
}
