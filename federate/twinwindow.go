package federate

import (
	"crypto/sha256"
	"io"

	"github.com/PelicanPlatform/classad/classad"
)

// twinWindow remembers the twin keys of the last records an archive sink handled, so a resume's
// presence probe can count a record's twins that are not in the batch being probed.
//
// A twin is a record indistinguishable from another by identity and timestamp: two COMMON epoch
// records of one run instance written in the same second, or two job_metrics samples from a spoke
// too old to write LogOffset that share a SampleTime. If k records up to and including a probe
// point are twins of it, the hub holds the probe point only if it holds k of them. The batch being
// probed can count its own; this window counts the ones handled before it -- in batches already
// dropped as held, and in earlier sessions of this process at or before the committed cursor.
//
// Each entry carries its record's arrival number (archiveSink.recv). A new session resumes at the
// committed cursor and re-delivers everything after it, so the entries past the cursor are
// forgotten then (forgetAfter): they will be counted again as they come back.
//
// What it cannot know is what an earlier process handled: after a restart the window is empty,
// and a twin just before the committed cursor is invisible to the probe of its twin just after.
type twinWindow struct {
	ents   []twinEnt // oldest first
	counts map[[16]byte]int
}

type twinEnt struct {
	key  [16]byte
	recv uint64
}

// twinWindowLen is how many records the window remembers. Twins are written together -- the same
// run instance, the same second -- so they arrive next to each other or nearly so; a few thousand
// records is far more than the gap between two of them, at about 64 bytes a record per sink.
const twinWindowLen = 4096

func (w *twinWindow) add(key [16]byte, recv uint64) {
	if w.counts == nil {
		w.counts = map[[16]byte]int{}
	}
	w.ents = append(w.ents, twinEnt{key: key, recv: recv})
	w.counts[key]++
	if len(w.ents) > twinWindowLen {
		w.drop(w.ents[0])
		w.ents = w.ents[1:]
		if cap(w.ents) > 4*twinWindowLen { // reclaim the space the front has slid past
			w.ents = append([]twinEnt(nil), w.ents...)
		}
	}
}

func (w *twinWindow) drop(e twinEnt) {
	if w.counts[e.key]--; w.counts[e.key] <= 0 {
		delete(w.counts, e.key)
	}
}

// count is how many remembered records have key.
func (w *twinWindow) count(key [16]byte) int { return w.counts[key] }

// forgetAfter drops the entries of records that arrived after recv.
func (w *twinWindow) forgetAfter(recv uint64) {
	kept := w.ents[:0]
	for _, e := range w.ents {
		if e.recv > recv {
			w.drop(e)
			continue
		}
		kept = append(kept, e)
	}
	w.ents = kept
}

func (w *twinWindow) reset() { w.ents, w.counts = nil, nil }

// twinKey is a record's identity and retention timestamp as one key, or ok=false for a record that
// has no identity or no timestamp (such a record is never probed for presence).
func twinKey(table string, ad *classad.ClassAd) (key [16]byte, term string, ok bool) {
	if ad == nil {
		return key, "", false
	}
	id, ok := archiveIdentity(table, ad)
	if !ok {
		return key, "", false
	}
	term, ok = retentionTerm(table, ad)
	if !ok {
		return key, "", false
	}
	d := id.digest()
	h := sha256.New()
	h.Write(d[:])
	_, _ = io.WriteString(h, term)
	copy(key[:], h.Sum(nil))
	return key, term, true
}
