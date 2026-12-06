package server

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/htcondor/htcondordb/tracing"
)

var (
	callerTrace = trace.TraceID{0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e, 0x47, 0x36}
	callerSpan  = trace.SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7}
)

// trustedPeer is the identity newTracedService trusts; dialTraced connects as it.
const trustedPeer = "apiserver@example.org"

// newTracedService builds a service whose connections from trustedPeer record traced
// requests into rec, through the same tracing.Hook and sampler the daemon installs.
func newTracedService(t *testing.T, rec *tracetest.SpanRecorder) *Service {
	t.Helper()
	return newTracedServiceIn(t, rec, "")
}

// newTracedServiceIn is newTracedService with its catalog in dir, persistent unless dir is
// empty: an archive table needs one.
func newTracedServiceIn(t testing.TB, rec *tracetest.SpanRecorder, dir string) *Service {
	t.Helper()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(tracing.Sampler()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	svc, err := New(Config{
		Dir:                dir,
		Authorize:          func(_, _, _ string) bool { return true },
		DisableMaintenance: true,
		TraceRequest:       tracing.Hook(tp),
		TraceTrustedPeers:  []string{"other@example.org", trustedPeer},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

// dialTraced connects as trustedPeer; see dialTracedAs.
func dialTraced(t testing.TB, svc *Service, level Level) *dbrpc.Client {
	t.Helper()
	return dialTracedAs(t, svc, level, trustedPeer)
}

// dialTracedAs serves one in-memory connection with the options handleSession builds for a
// peer authorized as user, and returns a client that knows the server's advertisement (so
// it may send a trace context) and forwards the OpenTelemetry span context of each call's ctx.
func dialTracedAs(t testing.TB, svc *Service, level Level, user string) *dbrpc.Client {
	t.Helper()
	opts := svc.ServeOptions(level, "")
	opts.Peer = user
	opts.TraceRequest = svc.traceHookFor(user)
	cp, sp := net.Pipe()
	go func() { _ = svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp),
		dbrpc.WithPeerSessionAttrs(svc.RPC().SessionAttrs()),
		dbrpc.WithTraceContext(func(ctx context.Context) (dbrpc.TraceContext, bool) {
			sc := trace.SpanContextFromContext(ctx)
			if !sc.IsValid() {
				return dbrpc.TraceContext{}, false
			}
			return dbrpc.TraceContext{TraceID: sc.TraceID(), SpanID: sc.SpanID(), Flags: byte(sc.TraceFlags())}, true
		}))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func callerContext(flags trace.TraceFlags) context.Context {
	return trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: callerTrace, SpanID: callerSpan, TraceFlags: flags, Remote: true,
	}))
}

// waitEnded waits for n ended spans. The server ends a span after writing the reply, so
// the client's call can return first.
func waitEnded(t *testing.T, rec *tracetest.SpanRecorder, n int) []sdktrace.ReadOnlySpan {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if ended := rec.Ended(); len(ended) >= n || time.Now().After(deadline) {
			return ended
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// spanAttrs is a span's attributes by key.
func spanAttrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	m := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		m[kv.Key] = kv.Value
	}
	return m
}

// onlySpan runs call under a sampled caller span and returns the one server span it produced.
// The phase spans a query draws under it (see tracing.phaseSpans) are its children, ended
// before it, and are not counted.
func onlySpan(t *testing.T, rec *tracetest.SpanRecorder, call func(ctx context.Context) error) sdktrace.ReadOnlySpan {
	t.Helper()
	s, _ := serverSpan(t, rec, call)
	return s
}

// serverSpan is onlySpan that also returns the server span's children.
func serverSpan(t *testing.T, rec *tracetest.SpanRecorder, call func(ctx context.Context) error) (sdktrace.ReadOnlySpan, []sdktrace.ReadOnlySpan) {
	t.Helper()
	before := len(rec.Ended())
	ctx, cancel := context.WithTimeout(callerContext(trace.FlagsSampled), 10*time.Second)
	defer cancel()
	_ = call(ctx)
	servers := func() (out []sdktrace.ReadOnlySpan) {
		for _, s := range rec.Ended()[before:] {
			if s.SpanKind() == trace.SpanKindServer {
				out = append(out, s)
			}
		}
		return out
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(servers()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := servers()
	if len(got) != 1 {
		t.Fatalf("ended server spans = %d, want 1", len(got))
	}
	var children []sdktrace.ReadOnlySpan
	for _, s := range rec.Ended()[before:] {
		if s.Parent().SpanID() == got[0].SpanContext().SpanID() {
			children = append(children, s)
		}
	}
	return got[0], children
}

func wantInt(t *testing.T, a map[attribute.Key]attribute.Value, key attribute.Key, want int64) {
	t.Helper()
	v, ok := a[key]
	if !ok {
		t.Errorf("attribute %s missing, want %d", key, want)
		return
	}
	if v.Type() != attribute.INT64 || v.AsInt64() != want {
		t.Errorf("attribute %s = %v, want %d", key, v.AsInterface(), want)
	}
}

func wantStr(t *testing.T, a map[attribute.Key]attribute.Value, key attribute.Key, want string) {
	t.Helper()
	if v, ok := a[key]; !ok || v.AsString() != want {
		t.Errorf("attribute %s = %q (present %v), want %q", key, v.AsString(), ok, want)
	}
}

// TestTraceRequestRecordsServerSpan is the contract of the hook: a request whose caller
// sampled its span is recorded as one server span, a child of the caller's span in the
// caller's trace, carrying the RPC method, its outcome and its response size, and nothing
// about the peer.
func TestTraceRequestRecordsServerSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedService(t, rec)
	c := dialTraced(t, svc, LevelRead)

	s := onlySpan(t, rec, func(ctx context.Context) error { _, err := c.Tables(ctx); return err })
	if s.Name() != "dbrpc.ListTables" {
		t.Errorf("span name = %q, want dbrpc.ListTables", s.Name())
	}
	if s.SpanKind() != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", s.SpanKind())
	}
	if got := s.SpanContext().TraceID(); got != callerTrace {
		t.Errorf("trace id = %s, want the caller's %s", got, callerTrace)
	}
	if got := s.Parent().SpanID(); got != callerSpan {
		t.Errorf("parent span id = %s, want the caller's %s", got, callerSpan)
	}
	if !s.Parent().IsRemote() {
		t.Error("parent is not marked remote")
	}
	if s.Status().Code != codes.Unset {
		t.Errorf("status = %v, want unset", s.Status())
	}
	a := spanAttrs(s)
	wantStr(t, a, "rpc.system", "dbrpc")
	wantStr(t, a, "rpc.method", "ListTables")
	wantStr(t, a, "dbrpc.status", "ok")
	wantInt(t, a, "dbrpc.response.frames", 1)
	if v := a["dbrpc.response.bytes"]; v.AsInt64() <= 0 {
		t.Errorf("dbrpc.response.bytes = %v, want > 0", v.AsInterface())
	}
	if v, ok := a["dbrpc.write_blocked_ms"]; !ok || v.Type() != attribute.FLOAT64 {
		t.Errorf("dbrpc.write_blocked_ms = %v (present %v), want a float", v.AsInterface(), ok)
	}
	if _, ok := a["db.collection.name"]; ok {
		t.Error("db.collection.name set on a request that is not a query")
	}
	if len(a) != 6 {
		t.Errorf("attributes = %v, want exactly the six above", a)
	}
}

// TestTraceRequestQuerySpan: a traced query reports its table, row count, LIMIT and
// projection, and never its constraint.
func TestTraceRequestQuerySpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedService(t, rec)
	if _, err := svc.Catalog().CreateTable("jobs"); err != nil {
		t.Fatal(err)
	}
	w := dialTraced(t, svc, LevelWrite)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, key := range []string{"1.0", "1.1", "1.2"} {
		if err := putAd(ctx, w, "jobs", key); err != nil {
			t.Fatal(err)
		}
	}

	const constraint = `Owner == "alice"`
	c := dialTraced(t, svc, LevelRead)
	var rows []string
	s := onlySpan(t, rec, func(ctx context.Context) error {
		var err error
		rows, err = c.QueryRawProject(ctx, "jobs", constraint, []string{"Owner"}, 10)
		return err
	})
	if len(rows) != 3 {
		t.Fatalf("query returned %d rows, want 3", len(rows))
	}
	if s.Status().Code != codes.Unset {
		t.Errorf("status = %v, want unset", s.Status())
	}
	a := spanAttrs(s)
	wantStr(t, a, "dbrpc.status", "ok")
	wantStr(t, a, "db.collection.name", "jobs")
	wantInt(t, a, "dbrpc.query.rows", 3)
	wantInt(t, a, "dbrpc.query.limit", 10)
	wantInt(t, a, "dbrpc.query.projection", 1)
	// Every row was streamed in a frame before the terminator.
	if v := a["dbrpc.response.frames"]; v.AsInt64() < 2 {
		t.Errorf("dbrpc.response.frames = %v, want at least a row frame and a terminator", v.AsInterface())
	}
	for k, v := range a {
		if v.Type() == attribute.STRING && v.AsString() == constraint {
			t.Errorf("attribute %s carries the constraint", k)
		}
	}
}

// TestTraceRequestErrorSpan: a request that fails sets the span's status to Error, described
// by the status name rather than the error text.
func TestTraceRequestErrorSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedService(t, rec)
	c := dialTraced(t, svc, LevelRead)

	s := onlySpan(t, rec, func(ctx context.Context) error {
		_, err := c.ArchiveQuery(ctx, "no_such_archive", "true", 10)
		if err == nil {
			t.Error("ArchiveQuery on a missing archive succeeded")
		}
		return err
	})
	if st := s.Status(); st.Code != codes.Error || st.Description != "error" {
		t.Errorf("status = %+v, want Error described as \"error\"", st)
	}
	wantStr(t, spanAttrs(s), "dbrpc.status", "error")
}

// TestTraceRequestUnsampledCallerRecordsNothing: a caller that did not sample its span
// gets no server span, and neither does an untraced call.
func TestTraceRequestUnsampledCallerRecordsNothing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedService(t, rec)
	c := dialTraced(t, svc, LevelRead)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := c.Tables(callerContext(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Tables(ctx); err != nil {
		t.Fatal(err)
	}
	// The hook runs before the handler replies, so a span for either call above would
	// already be in Started. A sampled call last proves the recorder is wired.
	if _, err := c.Tables(callerContext(trace.FlagsSampled)); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.Started()); n != 1 {
		t.Fatalf("started spans = %d, want only the sampled call's", n)
	}
	if ended := waitEnded(t, rec, 1); len(ended) != 1 {
		t.Fatalf("ended spans = %d, want 1", len(ended))
	}

	// The hook itself declines an unsampled context that a non-dbrpc client might send.
	hook := svc.traceHookFor(trustedPeer)
	if end := hook(context.Background(), dbrpc.TracedRequest{
		Op:    "ListTables",
		Trace: dbrpc.TraceContext{TraceID: callerTrace, SpanID: callerSpan},
	}); end != nil {
		t.Error("hook returned a finish function for an unsampled request")
	}
}

// TestTraceRequestOffByDefault: a service configured without tracing serves connections
// with no TraceRequest hook, so dbrpc skips it entirely -- even for a listed peer.
func TestTraceRequestOffByDefault(t *testing.T) {
	svc := newGateService(t)
	svc.tracePeers = []string{trustedPeer}
	for _, level := range []Level{LevelRead, LevelWrite, LevelDaemon} {
		if svc.ServeOptions(level, "").TraceRequest != nil {
			t.Errorf("%s: TraceRequest set with tracing off", level)
		}
	}
	if svc.traceHookFor(trustedPeer) != nil {
		t.Error("trusted peer got a hook with tracing off")
	}
}

// TestTraceRequestUntrustedPeerRecordsNothing: a peer not in TraceTrustedPeers that sends a
// sampled trace context gets no span, while a trusted peer's identical call gets one. This
// is what stops a user from having spans of their choosing recorded and exported.
func TestTraceRequestUntrustedPeerRecordsNothing(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedService(t, rec)
	ctx, cancel := context.WithTimeout(callerContext(trace.FlagsSampled), 10*time.Second)
	defer cancel()

	for _, user := range []string{"alice@example.org", "unauthenticated@unmapped", ""} {
		c := dialTracedAs(t, svc, LevelDaemon, user)
		if _, err := c.Tables(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// The hook runs before the reply, so a span for any call above is already started.
	if n := len(rec.Started()); n != 0 {
		t.Fatalf("untrusted peers started %d spans, want 0", n)
	}

	if _, err := dialTraced(t, svc, LevelRead).Tables(ctx); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.Started()); n != 1 {
		t.Fatalf("trusted peer started %d spans, want 1", n)
	}
}

// TestTraceTrusted is the trusted-peer decision: the user part exactly, the domain
// case-insensitively, no wildcards, and an empty list trusts nobody.
func TestTraceTrusted(t *testing.T) {
	list := []string{"apiserver@example.org", "condor@Pool.Example.ORG"}
	cases := []struct {
		user    string
		trusted []string
		want    bool
	}{
		{"apiserver@example.org", list, true},
		{"condor@pool.example.org", list, true}, // domain case is folded
		{"apiserver@EXAMPLE.ORG", list, true},   // in both directions
		{"APIServer@example.org", list, false},  // the user part is not
		{"alice@example.org", list, false},      // not listed
		{"apiserver@example.org.evil", list, false},
		{"apiserver", list, false},                // no domain matches only no domain
		{"unauthenticated@unmapped", list, false}, // an unauthenticated peer
		{"", list, false},
		{"apiserver@example.org", nil, false}, // unset trusts nobody
		{"apiserver@example.org", []string{}, false},
		{"anyone@example.org", []string{"*@example.org"}, false}, // no wildcards
		{"", []string{""}, false},
	}
	for _, tc := range cases {
		if got := traceTrusted(tc.user, tc.trusted); got != tc.want {
			t.Errorf("traceTrusted(%q, %q) = %v, want %v", tc.user, tc.trusted, got, tc.want)
		}
	}
}

// TestTraceRequestQueryPhases: a traced query reports where its time went. The phases arrive as
// span attributes, and the sequential ones that ran in one stretch as child spans inside the
// server span's interval; no interleaved phase is ever drawn as a span.
func TestTraceRequestQueryPhases(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedService(t, rec)
	if _, err := svc.Catalog().CreateTable("jobs"); err != nil {
		t.Fatal(err)
	}
	w := dialTraced(t, svc, LevelWrite)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range 200 {
		if err := putAd(ctx, w, "jobs", fmt.Sprintf("%d.0", i)); err != nil {
			t.Fatal(err)
		}
	}

	c := dialTraced(t, svc, LevelRead)
	s, children := serverSpan(t, rec, func(ctx context.Context) error {
		_, err := c.QueryRawProject(ctx, "jobs", `Owner == "alice"`, []string{"Owner"}, 0)
		return err
	})
	a := spanAttrs(s)
	for _, k := range []attribute.Key{"dbrpc.phase.parse_ms", "dbrpc.phase.plan_ms", "dbrpc.phase.snapshot_ms",
		"dbrpc.phase.records_ms", "dbrpc.phase.write_ms", "dbrpc.phase.unaccounted_ms", "dbrpc.query.duration_ms"} {
		if v, ok := a[k]; !ok || v.Type() != attribute.FLOAT64 {
			t.Errorf("%s = %v (present %v), want a float", k, v.AsInterface(), ok)
		}
	}
	if w, p := a["dbrpc.write_blocked_ms"].AsFloat64(), a["dbrpc.phase.write_ms"].AsFloat64(); w != p {
		t.Errorf("write_blocked_ms %v != phase.write_ms %v", w, p)
	}
	sequential := map[string]bool{}
	for p := range collections.NumPhases {
		if p.Sequential() {
			sequential["dbrpc.phase."+p.Name()] = true
		}
	}
	for _, ch := range children {
		if !sequential[ch.Name()] {
			t.Errorf("child span %q is not a sequential phase", ch.Name())
		}
		if ch.StartTime().Before(s.StartTime()) || ch.EndTime().After(s.EndTime()) {
			t.Errorf("child span %q [%v, %v] outside the server span [%v, %v]",
				ch.Name(), ch.StartTime(), ch.EndTime(), s.StartTime(), s.EndTime())
		}
	}
}

// TestTraceRequestTopKSpans runs a top-K against a history archive and checks the span tree the
// daemon exports for it: the server span with the ORDER BY and the cutoff's scan counts, a span per
// pass the top-K ran, and any sequential phase drawn under the pass that ran it.
func TestTraceRequestTopKSpans(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedServiceIn(t, rec, t.TempDir())
	a, err := svc.Catalog().CreateArchiveTable("history", db.ArchiveConfig{SegmentSize: 1 << 13, ZoneAttrs: []string{"EnteredHistoryTime"}})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3000 {
		ad := fmt.Sprintf("ClusterId = %d\nProcId = 0\nOwner = \"user%d\"\nJobStatus = %d\nEnteredHistoryTime = %d\n",
			i, i%7, 3+i%2, 1700000000+i)
		if err := a.AppendOld(ad); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Flush(); err != nil {
		t.Fatal(err)
	}
	a.BuildAndEnableSchemaScan(2000, 4)

	c := dialTraced(t, svc, LevelRead)
	proj := []string{"ClusterId", "ProcId", "Owner", "EnteredHistoryTime"}
	for _, tc := range []struct {
		name, constraint, pass string
	}{
		{"numeric filter: cutoff, then projection", "JobStatus == 4", "dbrpc.topk.project"},
		{"string filter: zone-ordered walk", `Owner == "user3"`, "dbrpc.topk.zone_walk"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(rec.Ended())
			var rows []string
			s, children := serverSpan(t, rec, func(ctx context.Context) error {
				var err error
				rows, err = c.TopK(ctx, "history", tc.constraint, proj, "EnteredHistoryTime", true, 25)
				return err
			})
			if len(rows) != 25 || s.Name() != "dbrpc.TopK" {
				t.Fatalf("%s returned %d rows, want dbrpc.TopK with 25", s.Name(), len(rows))
			}
			attrs := spanAttrs(s)
			wantStr(t, attrs, "db.collection.name", "history")
			wantStr(t, attrs, "dbrpc.query.order_attr", "EnteredHistoryTime")
			wantInt(t, attrs, "dbrpc.query.limit", 25)
			wantInt(t, attrs, "dbrpc.query.rows", 25)
			if v := attrs["dbrpc.query.order_desc"]; !v.AsBool() {
				t.Error("dbrpc.query.order_desc is not true")
			}
			if v := attrs["dbrpc.scan.segments_total"]; v.AsInt64() == 0 {
				t.Error("the server span carries no scan counts")
			}
			var names []string
			byName := map[string]sdktrace.ReadOnlySpan{}
			for _, ch := range children {
				names = append(names, ch.Name())
				byName[ch.Name()] = ch
				if ch.StartTime().Before(s.StartTime()) || ch.EndTime().After(s.EndTime()) {
					t.Errorf("child %s outside the server span", ch.Name())
				}
			}
			for _, want := range []string{"dbrpc.topk.cutoff", tc.pass, "dbrpc.encode"} {
				if byName[want] == nil {
					t.Errorf("children %v: no %s", names, want)
				}
			}
			if p := byName[tc.pass]; p != nil {
				pa := spanAttrs(p)
				wantInt(t, pa, "dbrpc.step.rows", 25)
				if pa["dbrpc.step.segments_scanned"].AsInt64() == 0 {
					t.Errorf("%s scanned no segment", tc.pass)
				}
			}
			// Every phase drawn inside a pass's interval is that pass's child, not the server
			// span's. (Which phases are drawn at all depends on whether each ran in one
			// stretch this time; see tracing.phaseSpans.)
			for _, g := range rec.Ended()[before:] {
				if !strings.HasPrefix(g.Name(), "dbrpc.phase.") {
					continue
				}
				for _, st := range children {
					if strings.HasPrefix(st.Name(), "dbrpc.phase.") || g.StartTime().Before(st.StartTime()) || g.EndTime().After(st.EndTime()) {
						continue
					}
					if g.Parent().SpanID() != st.SpanContext().SpanID() {
						t.Errorf("%s lies inside %s but is not its child", g.Name(), st.Name())
					}
				}
			}
		})
	}
}
