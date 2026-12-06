package auditsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db/replicate"
	"github.com/htcondor/golang-htcondor/audit"
)

// ReadFunc reads a source's journal over AUDIT_READ: audit.ReadRemote with the daemon's client
// security configuration bound. A seam for tests.
type ReadFunc func(ctx context.Context, addr string, req audit.ReadRequest, cb audit.ReadCallbacks) error

// Source states, in audit_sources and the sources gauge.
const (
	StateConnecting = "connecting"  // no stream open yet, and no error since the last one
	StateCatchingUp = "catching_up" // a stream is open and the source holds records not yet stored
	StateFollowing  = "following"   // a stream is open and every record the source reported is stored
	StateError      = "error"       // the last attempt failed; retrying with backoff
	StateAbsent     = "absent"      // no longer discovered; its cursor is kept for its return
)

const (
	initialBackoff = 500 * time.Millisecond
	maxBackoff     = 30 * time.Second
	// DefaultFlushInterval is how often a following stream commits its cursor.
	DefaultFlushInterval = time.Second
)

// errRestart ends a session so the next starts at once from the State the header reset.
var errRestart = errors.New("auditsync: the source changed streams; restarting the read")

// status is a runner's connection state.
type status struct {
	connected     bool
	lastError     string
	lastErrorTime time.Time
	lastConnected time.Time
}

// runner follows one source.
type runner struct {
	src        Source
	read       ReadFunc
	store      replicate.CursorStore
	sink       *sink
	metrics    *Metrics
	log        *slog.Logger
	flushEvery time.Duration

	mu        sync.Mutex
	chk       Checker
	committed State // the state last saved
	dirty     bool
	st        status
}

func newRunner(src Source, read ReadFunc, store replicate.CursorStore, sk *sink, m *Metrics, log *slog.Logger, flushEvery time.Duration) (*runner, error) {
	r := &runner{src: src, read: read, store: store, sink: sk, metrics: m, log: log, flushEvery: flushEvery}
	r.chk.ID = src.identity()
	b, err := store.Load()
	if err != nil {
		return nil, fmt.Errorf("auditsync: loading the cursor of %s: %w", src.Name, err)
	}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &r.chk.State); err != nil {
			// An unreadable cursor replays from the oldest record; the archive skips what it holds.
			log.Warn("auditsync: unreadable cursor; reading the source from its oldest record", "source", src.Name, "err", err)
			r.chk.State = State{}
		}
	}
	r.committed = r.chk.State
	return r, nil
}

// setSource updates what discovery says about the source (its address and reported head).
func (r *runner) setSource(src Source) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.src.StreamID, r.src.HeadSeq, r.src.OldestSeq = src.StreamID, src.HeadSeq, src.OldestSeq
}

// snapshot returns the state, the status and the lag in records.
func (r *runner) snapshot() (State, status, int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	st := r.chk.State
	head := st.HeadSeq
	if r.src.StreamID != "" && r.src.StreamID == st.StreamID {
		head = max(head, r.src.HeadSeq) // the collector's AuditSeqHead, when it is for this stream
	}
	return st, r.st, max(head-st.AppliedSeq(), 0)
}

// stateName is the source's state given its status and lag.
func stateName(s status, lag int64) string {
	switch {
	case s.connected && lag > 0:
		return StateCatchingUp
	case s.connected:
		return StateFollowing
	case s.lastError != "":
		return StateError
	}
	return StateConnecting
}

// run follows the source until ctx ends, reconnecting with capped backoff.
func (r *runner) run(ctx context.Context) {
	backoff := initialBackoff
	for ctx.Err() == nil {
		progressed, err := r.session(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case errors.Is(err, errRestart):
			backoff = initialBackoff
			continue
		case err == nil:
			// The server ended the read (its journal closed): reconnect.
			if progressed {
				backoff = initialBackoff
			}
		default:
			r.mu.Lock()
			r.st.lastError, r.st.lastErrorTime = err.Error(), time.Now()
			r.mu.Unlock()
			r.log.Warn("auditsync: reading the source failed; retrying", "source", r.src.Name, "address", r.src.Address,
				"err", err, "retry_in", backoff.String())
		}
		t := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// session runs one AUDIT_READ connection with Follow from the cursor.
func (r *runner) session(ctx context.Context) (progressed bool, err error) {
	r.mu.Lock()
	st := r.chk.State
	addr := r.src.Address
	r.sink.begin()
	r.mu.Unlock()
	req := audit.ReadRequest{StreamID: st.StreamID, FromSeq: max(st.NextSeq, 1), Follow: true}

	sctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	var commitErr error
	var commitMu sync.Mutex
	wg.Go(func() {
		t := time.NewTicker(r.flushEvery)
		defer t.Stop()
		for {
			select {
			case <-sctx.Done():
				return
			case <-t.C:
				if err := r.commit(); err != nil {
					commitMu.Lock()
					commitErr = err
					commitMu.Unlock()
					cancel()
					return
				}
			}
		}
	})
	defer func() {
		cancel()
		wg.Wait()
		r.mu.Lock()
		r.st.connected = false
		r.mu.Unlock()
		r.metrics.Connected.WithLabelValues(r.src.Name).Set(0)
		if cerr := r.commit(); cerr != nil && err == nil {
			err = cerr
		}
		commitMu.Lock()
		if commitErr != nil && (err == nil || errors.Is(err, context.Canceled)) {
			err = commitErr
		}
		commitMu.Unlock()
	}()

	err = r.read(sctx, addr, req, audit.ReadCallbacks{
		Header: func(h audit.Header) error {
			if h.Error != "" {
				return nil // ReadRemote returns the refusal
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			before := r.chk.State
			rows, restart := r.chk.Header(h)
			if err := r.apply(rows, before); err != nil {
				return err
			}
			r.st.connected, r.st.lastConnected, r.st.lastError = true, time.Now(), ""
			r.metrics.Connected.WithLabelValues(r.src.Name).Set(1)
			if restart {
				r.log.Warn("auditsync: the source started a new stream", "source", r.src.Name, "stream", h.StreamID)
				return errRestart
			}
			return nil
		},
		Line: func(raw []byte) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			before := r.chk.State
			rows := r.chk.Line(raw)
			if err := r.apply(rows, before); err != nil {
				return err
			}
			progressed = true
			return nil
		},
	})
	if err != nil && sctx.Err() != nil && ctx.Err() == nil {
		err = nil // the committer stopped the session; its error is reported by the defer
	}
	return progressed, err
}

// apply stores rows and counts them. On failure the state goes back to before, so the cursor
// never passes a row that was not stored. Called with r.mu held.
func (r *runner) apply(rows []*classad.ClassAd, before State) error {
	for _, row := range rows {
		if _, err := r.sink.put(row); err != nil {
			r.chk.State = before
			return err
		}
	}
	after := r.chk.State
	name := r.src.Name
	if d := after.Records - before.Records; d > 0 {
		r.metrics.Records.WithLabelValues(name).Add(float64(d))
	}
	if d := after.ChainBreaks - before.ChainBreaks; d > 0 {
		r.metrics.ChainBreaks.WithLabelValues(name).Add(float64(d))
		r.log.Warn("auditsync: an audit record failed an ingest check", "source", name, "stream", after.StreamID, "seq", after.AppliedSeq())
	}
	if d := after.Gaps - before.Gaps; d > 0 {
		r.metrics.Gaps.WithLabelValues(name).Add(float64(d))
		r.metrics.GapRecords.WithLabelValues(name).Add(float64(after.GapRecords - before.GapRecords))
	}
	if d := after.StreamChanges - before.StreamChanges; d > 0 {
		r.metrics.StreamChanges.WithLabelValues(name).Add(float64(d))
	}
	r.dirty = true
	return nil
}

// commit makes the stored rows durable, then the cursor that covers them.
func (r *runner) commit() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.dirty {
		return nil
	}
	if err := r.sink.arch.Flush(); err != nil {
		return fmt.Errorf("auditsync: flushing the audit archive: %w", err)
	}
	b, err := json.Marshal(r.chk.State)
	if err != nil {
		return err
	}
	if err := r.store.Save(b); err != nil {
		return fmt.Errorf("auditsync: saving the cursor of %s: %w", r.src.Name, err)
	}
	r.committed, r.dirty = r.chk.State, false
	return nil
}
