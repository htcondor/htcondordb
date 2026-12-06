package auditsync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"

	"github.com/htcondor/htcondordb/federate"
)

// Defaults.
const (
	DefaultDiscoverInterval = 60 * time.Second
	DefaultStateInterval    = 5 * time.Second
)

// Config configures a Service.
type Config struct {
	Catalog   *db.Catalog
	Discovery *Discovery
	Read      ReadFunc
	// CursorDir holds one cursor file per source.
	CursorDir        string
	Archive          ArchiveOptions
	DiscoverInterval time.Duration
	StateInterval    time.Duration
	FlushInterval    time.Duration
	Metrics          *Metrics     // nil makes a private set
	Logger           *slog.Logger // nil discards
}

// Service follows the audit journals of the sources Discovery finds into the audit table, and
// keeps one audit_sources row per source.
type Service struct {
	cfg     Config
	log     *slog.Logger
	metrics *Metrics
	tables  *tables

	mu      sync.Mutex
	runners map[string]*runnerHandle
	// absent are sources with a row but no runner: written once as absent.
	absent map[string]bool
}

type runnerHandle struct {
	r      *runner
	cancel context.CancelFunc
	done   chan struct{}
}

// New checks cfg. Tables are created by Run.
func New(cfg Config) (*Service, error) {
	if cfg.Catalog == nil || cfg.Discovery == nil || cfg.Read == nil {
		return nil, errors.New("auditsync: Catalog, Discovery and Read are required")
	}
	if cfg.CursorDir == "" {
		return nil, errors.New("auditsync: CursorDir is required")
	}
	if cfg.DiscoverInterval <= 0 {
		cfg.DiscoverInterval = DefaultDiscoverInterval
	}
	if cfg.StateInterval <= 0 {
		cfg.StateInterval = DefaultStateInterval
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	s := &Service{cfg: cfg, log: cfg.Logger, metrics: cfg.Metrics, runners: map[string]*runnerHandle{}, absent: map[string]bool{}}
	if s.log == nil {
		s.log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if s.metrics == nil {
		s.metrics = NewMetrics()
	}
	return s, nil
}

// Metrics returns the service's metric set.
func (s *Service) Metrics() *Metrics { return s.metrics }

// Run creates the tables and follows the sources until ctx ends; it then stops every runner,
// commits their cursors and returns.
func (s *Service) Run(ctx context.Context) error {
	t, err := ensureTables(s.cfg.Catalog, s.cfg.Archive, s.log)
	if err != nil {
		return err
	}
	s.tables = t
	if err := os.MkdirAll(s.cfg.CursorDir, 0o755); err != nil {
		return err
	}
	t.sources.ForEach(func(ad *classad.ClassAd) bool {
		if name, _ := ad.EvaluateAttrString(AttrSource); name != "" {
			s.absent[name] = true
		}
		return true
	})
	defer s.stopAll()

	s.discover(ctx)
	s.refresh()
	disc := time.NewTicker(s.cfg.DiscoverInterval)
	defer disc.Stop()
	state := time.NewTicker(s.cfg.StateInterval)
	defer state.Stop()
	for {
		select {
		case <-ctx.Done():
			s.refresh()
			return nil
		case <-disc.C:
			s.discover(ctx)
		case <-state.C:
			s.refresh()
		}
	}
}

// discover runs one discovery pass and reconciles the runners with it.
func (s *Service) discover(ctx context.Context) {
	snap, err := s.cfg.Discovery.Discover(ctx)
	if err != nil {
		s.log.Warn("auditsync: discovery failed; keeping the sources already followed", "err", err)
	}
	for _, rej := range snap.Rejected {
		s.metrics.RejectedSources.WithLabelValues(rej.Reason).Inc()
		s.log.Warn("auditsync: not following a source", "source", rej.Name, "address", rej.Address, "reason", rej.Reason, "detail", rej.Detail)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, src := range snap.Sources {
		h, ok := s.runners[name]
		if ok && h.r.src.Address == src.Address && h.r.src.Static == src.Static &&
			h.r.src.Host == src.Host && h.r.src.Subsys == src.Subsys && h.r.src.DaemonName == src.DaemonName {
			h.r.setSource(src)
			continue
		}
		if ok {
			s.stopLocked(name)
		}
		if err := s.startLocked(ctx, src); err != nil {
			s.log.Error("auditsync: cannot follow a source", "source", name, "err", err)
		}
	}
	if !snap.Known {
		return
	}
	for name := range s.runners {
		if _, ok := snap.Sources[name]; !ok {
			s.log.Info("auditsync: source no longer discovered; stopping (its cursor is kept)", "source", name)
			s.stopLocked(name)
			s.absent[name] = true
		}
	}
}

// cursorPath names a source's cursor file: readable, and unique whatever the name holds.
func (s *Service) cursorPath(name string) string {
	sum := sha256.Sum256([]byte(name))
	safe := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '.', r == '-', r == '_':
			return r
		}
		return '_'
	}, name)
	if len(safe) > 64 {
		safe = safe[:64]
	}
	return filepath.Join(s.cfg.CursorDir, safe+"-"+hex.EncodeToString(sum[:6])+".cursor")
}

func (s *Service) startLocked(ctx context.Context, src Source) error {
	r, err := newRunner(src, s.cfg.Read, federate.NewFileCursorStore(s.cursorPath(src.Name)), newSink(s.tables.audit),
		s.metrics, s.log, s.cfg.FlushInterval)
	if err != nil {
		return err
	}
	rctx, cancel := context.WithCancel(ctx)
	h := &runnerHandle{r: r, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(h.done)
		r.run(rctx)
	}()
	s.runners[src.Name] = h
	delete(s.absent, src.Name)
	s.log.Info("auditsync: following a source", "source", src.Name, "address", src.Address, "static", src.Static,
		"stream", r.chk.State.StreamID, "from_seq", max(r.chk.State.NextSeq, 1))
	return nil
}

func (s *Service) stopLocked(name string) {
	h, ok := s.runners[name]
	if !ok {
		return
	}
	h.cancel()
	<-h.done
	delete(s.runners, name)
	s.metrics.forget(name)
}

func (s *Service) stopAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name := range s.runners {
		s.stopLocked(name)
	}
}

// refresh rewrites audit_sources and the gauges.
func (s *Service) refresh() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	counts := map[string]int{}
	tx := s.tables.sources.Begin()
	for name, h := range s.runners {
		st, stat, lag := h.r.snapshot()
		state := stateName(stat, lag)
		counts[state]++
		s.metrics.LagRecords.WithLabelValues(name).Set(float64(lag))
		tx.NewClassAd(name, sourceRow(h.r.src, st, stat, lag, state, now))
	}
	for name := range s.absent {
		counts[StateAbsent]++
		ad, ok := s.tables.sources.LookupClassAd(name)
		if !ok {
			continue
		}
		if cur, _ := ad.EvaluateAttrString("State"); cur == StateAbsent {
			continue
		}
		if err := tx.SetAttribute(name, "State", stringLit(StateAbsent)); err != nil {
			s.log.Warn("auditsync: marking a source absent", "source", name, "err", err)
		}
		tx.DeleteAttribute(name, "Connected")
	}
	if err := tx.Commit(); err != nil {
		s.log.Warn("auditsync: writing audit_sources failed", "err", err)
	}
	for _, state := range []string{StateConnecting, StateCatchingUp, StateFollowing, StateError, StateAbsent} {
		s.metrics.SourcesByState.WithLabelValues(state).Set(float64(counts[state]))
	}
}

// sourceRow is a source's audit_sources row.
func sourceRow(src Source, st State, stat status, lag int64, state string, now time.Time) *classad.ClassAd {
	ad := classad.New()
	str := func(name, v string) {
		if v != "" {
			ad.InsertAttrString(name, v)
		}
	}
	putTime := func(name string, t time.Time) {
		if !t.IsZero() {
			ad.InsertAttr(name, t.Unix())
		}
	}
	str(AttrSource, src.Name)
	str("Address", src.Address)
	str("Host", src.Host)
	str("Subsys", src.Subsys)
	str("DaemonName", src.DaemonName)
	ad.InsertAttrBool("Static", src.Static)
	str("StreamId", st.StreamID)
	ad.InsertAttr("AppliedSeq", st.AppliedSeq())
	ad.InsertAttr("HeadSeq", st.AppliedSeq()+lag)
	ad.InsertAttr("OldestSeq", st.OldestSeq)
	ad.InsertAttr("LagRecords", lag)
	ad.InsertAttr("RotationSeq", st.RotationSeq)
	ad.InsertAttr("Records", st.Records)
	ad.InsertAttr("Gaps", st.Gaps)
	ad.InsertAttr("GapRecords", st.GapRecords)
	ad.InsertAttr("ChainBreaks", st.ChainBreaks)
	ad.InsertAttr("StreamChanges", st.StreamChanges)
	if st.LastRecordTime > 0 {
		ad.InsertAttr("LastRecordTime", st.LastRecordTime/int64(time.Second))
	}
	str("State", state)
	ad.InsertAttrBool("Connected", stat.connected)
	str("LastError", stat.lastError)
	putTime("LastErrorTime", stat.lastErrorTime)
	putTime("LastConnected", stat.lastConnected)
	putTime("UpdateTime", now)
	return ad
}
