package tracing

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/dbrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestResolveEndpoint(t *testing.T) {
	cases := []struct {
		in, want string
		wantErr  bool
	}{
		{in: "http://otel-collector:4318", want: "http://otel-collector:4318/v1/traces"},
		{in: "http://otel-collector:4318/", want: "http://otel-collector:4318/v1/traces"},
		{in: "https://otel.example.org/otlp", want: "https://otel.example.org/otlp/v1/traces"},
		{in: "http://otel-collector:4318/v1/traces", want: "http://otel-collector:4318/v1/traces"},
		{in: " http://otel-collector:4318 ", want: "http://otel-collector:4318/v1/traces"},
		{in: "otel-collector:4318", wantErr: true},
		{in: "grpc://otel-collector:4317", wantErr: true},
		{in: "http:///v1/traces", wantErr: true},
	}
	for _, tc := range cases {
		got, err := ResolveEndpoint(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ResolveEndpoint(%q) = %q, want an error", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("ResolveEndpoint(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}
}

// TestStartExports runs the provider Start builds against a stand-in collector: a sampled
// request is posted, on Shutdown, to <endpoint>/v1/traces under the daemon's resource, with
// no attribute naming the peer.
func TestStartExports(t *testing.T) {
	var (
		mu    sync.Mutex
		paths []string
		auths []string
		reqs  []*collectortrace.ExportTraceServiceRequest
	)
	coll := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req collectortrace.ExportTraceServiceRequest
		if err := proto.Unmarshal(body, &req); err != nil {
			t.Errorf("collector: %v", err)
		}
		mu.Lock()
		paths = append(paths, r.URL.Path)
		auths = append(auths, r.Header.Get("Authorization"))
		reqs = append(reqs, &req)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer coll.Close()

	p, err := Start(context.Background(), Config{Endpoint: coll.URL, ServiceVersion: "1.2.3", HostName: "db.example.org"})
	if err != nil {
		t.Fatal(err)
	}
	end := p.TraceRequest()(context.Background(), dbrpc.TracedRequest{
		Op:    "Query",
		Peer:  "alice@example.org",
		Trace: dbrpc.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}, Flags: 1},
	})
	if end == nil {
		t.Fatal("no finish function for a sampled request")
	}
	end(dbrpc.TraceResult{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 1 || paths[0] != "/v1/traces" {
		t.Fatalf("collector got %d exports at %v, want 1 at /v1/traces", len(reqs), paths)
	}
	if auths[0] != "" {
		t.Errorf("export without a token sent Authorization %q", auths[0])
	}
	rs := reqs[0].GetResourceSpans()
	if len(rs) != 1 {
		t.Fatalf("resource spans = %d, want 1", len(rs))
	}
	res := map[string]string{}
	for _, kv := range rs[0].GetResource().GetAttributes() {
		res[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	for k, v := range map[string]string{"service.name": ServiceName, "service.version": "1.2.3", "host.name": "db.example.org"} {
		if res[k] != v {
			t.Errorf("resource %s = %q, want %q", k, res[k], v)
		}
	}
	var spans int
	for _, ss := range rs[0].GetScopeSpans() {
		for _, s := range ss.GetSpans() {
			spans++
			if s.GetName() != "dbrpc.Query" {
				t.Errorf("span name = %q, want dbrpc.Query", s.GetName())
			}
			for _, kv := range s.GetAttributes() {
				k := kv.GetKey()
				if !strings.HasPrefix(k, "rpc.") && !strings.HasPrefix(k, "dbrpc.") && k != "db.collection.name" {
					t.Errorf("unexpected span attribute %s = %v", k, kv.GetValue())
				}
				if kv.GetValue().GetStringValue() == "alice@example.org" {
					t.Errorf("span attribute %s carries the peer", k)
				}
			}
		}
	}
	if spans != 1 {
		t.Errorf("exported spans = %d, want 1", spans)
	}
}

func TestStartRefusesBadEndpoint(t *testing.T) {
	if _, err := Start(context.Background(), Config{Endpoint: "otel-collector:4318"}); err == nil {
		t.Error("Start accepted an endpoint without a scheme")
	}
	if _, err := Start(context.Background(), Config{}); err == nil {
		t.Error("Start accepted an empty endpoint")
	}
}

// TestFinishSpan covers the result mapping the server tests cannot reach on demand: each
// status, and the scan and column blocks, which are reported only when measured.
func TestFinishSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(Sampler()))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	hook := Hook(tp)
	run := func(res dbrpc.TraceResult) (sdktrace.ReadOnlySpan, map[attribute.Key]attribute.Value) {
		t.Helper()
		end := hook(context.Background(), dbrpc.TracedRequest{
			Op:    "Query",
			Trace: dbrpc.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}, Flags: 1},
		})
		end(res)
		ended := rec.Ended()
		s := ended[len(ended)-1]
		a := map[attribute.Key]attribute.Value{}
		for _, kv := range s.Attributes() {
			a[kv.Key] = kv.Value
		}
		return s, a
	}

	for _, tc := range []struct {
		status dbrpc.TraceStatus
		code   codes.Code
	}{
		{dbrpc.TraceOK, codes.Unset},
		{dbrpc.TraceError, codes.Error},
		{dbrpc.TraceBadRequest, codes.Error},
		{dbrpc.TraceMissing, codes.Unset},
		{dbrpc.TraceConflict, codes.Unset},
	} {
		s, a := run(dbrpc.TraceResult{Status: tc.status, Frames: 1, Bytes: 9})
		if s.Status().Code != tc.code {
			t.Errorf("%s: status code = %v, want %v", tc.status, s.Status().Code, tc.code)
		}
		if tc.code == codes.Error && s.Status().Description != tc.status.String() {
			t.Errorf("%s: status description = %q, want the status name", tc.status, s.Status().Description)
		}
		if got := a["dbrpc.status"].AsString(); got != tc.status.String() {
			t.Errorf("%s: dbrpc.status = %q", tc.status, got)
		}
		if _, ok := a["db.collection.name"]; ok {
			t.Errorf("%s: query attributes on a result without a query", tc.status)
		}
	}

	// A query with no scan or column measurements: the blocks are left out.
	_, a := run(dbrpc.TraceResult{HasQuery: true, Query: dbrpc.TracedQuery{Table: "history", Rows: 4, Limit: 5, Projection: 2}})
	if a["db.collection.name"].AsString() != "history" || a["dbrpc.query.rows"].AsInt64() != 4 ||
		a["dbrpc.query.limit"].AsInt64() != 5 || a["dbrpc.query.projection"].AsInt64() != 2 {
		t.Errorf("query attributes = %v", a)
	}
	for k := range a {
		if strings.HasPrefix(string(k), "dbrpc.scan.") || strings.HasPrefix(string(k), "dbrpc.columns.") {
			t.Errorf("unmeasured counter %s reported", k)
		}
	}

	// Measured: every counter is reported.
	q := dbrpc.TracedQuery{Table: "history", Rows: 1}
	q.Scan.SegmentsTotal, q.Scan.SegmentsPruned, q.Scan.SegmentsScanned, q.Scan.SegmentsIndexed = 10, 6, 4, 3
	q.Scan.RecordsVisited, q.Scan.RecordsReassembled, q.Scan.RecordsColumnDecided, q.Scan.RowsMatched = 100, 7, 90, 1
	q.Scan.RecordsConjunctRejected, q.Scan.RecordsNarrowMatched, q.Scan.RecordsClosureReassembled = 11, 12, 13
	q.Scan.SegmentsIndexSkipped, q.Scan.SegmentsUnindexed, q.Scan.IndexCandidates = 14, 15, 16
	q.Scan.SegmentsOrderSkipped = 17
	q.Scan.Tier = collections.TierIndex
	q.Columns.Rows, q.Columns.VectorBlocks, q.Columns.ScopeBlocks, q.Columns.PrunedBlocks, q.Columns.RowWindows = 1, 2, 1, 5, 1
	q.Columns.ChurnBlocks, q.Columns.EmptyBlocks, q.Columns.PrunedSegs = 21, 22, 23
	q.Columns.ColumnCells, q.Columns.RecordCells, q.Columns.RecordReads = 24, 25, 26
	_, a = run(dbrpc.TraceResult{HasQuery: true, Query: q, WriteBlocked: 1500 * time.Microsecond})
	for k, want := range map[attribute.Key]int64{
		"dbrpc.scan.segments_total": 10, "dbrpc.scan.segments_pruned": 6, "dbrpc.scan.segments_scanned": 4,
		"dbrpc.scan.segments_indexed": 3, "dbrpc.scan.records_visited": 100, "dbrpc.scan.records_reassembled": 7,
		"dbrpc.scan.records_column_decided": 90, "dbrpc.scan.rows_matched": 1,
		"dbrpc.scan.records_conjunct_rejected": 11, "dbrpc.scan.records_narrow_matched": 12,
		"dbrpc.scan.records_closure_reassembled": 13, "dbrpc.scan.segments_index_skipped": 14,
		"dbrpc.scan.segments_unindexed": 15, "dbrpc.scan.index_candidates": 16,
		"dbrpc.scan.segments_order_skipped": 17, "dbrpc.columns.vector_blocks": 2, "dbrpc.columns.scope_blocks": 1,
		"dbrpc.columns.pruned_blocks": 5, "dbrpc.columns.row_windows": 1, "dbrpc.columns.churn_blocks": 21, "dbrpc.columns.empty_blocks": 22,
		"dbrpc.columns.pruned_segments": 23, "dbrpc.columns.column_cells": 24, "dbrpc.columns.record_cells": 25,
		"dbrpc.columns.record_reads": 26,
	} {
		if got, ok := a[k]; !ok || got.AsInt64() != want {
			t.Errorf("%s = %v (present %v), want %d", k, got.AsInterface(), ok, want)
		}
	}
	if got := a["dbrpc.scan.tier"].AsString(); got != collections.TierIndex.String() {
		t.Errorf("dbrpc.scan.tier = %q, want %q", got, collections.TierIndex.String())
	}
	// An unreported tier is left out rather than reported as "unreported".
	q.Scan.Tier = collections.TierUnreported
	_, a2 := run(dbrpc.TraceResult{HasQuery: true, Query: q})
	if v, ok := a2["dbrpc.scan.tier"]; ok {
		t.Errorf("unreported tier reported as %v", v.AsInterface())
	}
	if got := a["dbrpc.write_blocked_ms"].AsFloat64(); got != 1.5 {
		t.Errorf("dbrpc.write_blocked_ms = %v, want 1.5", got)
	}
}

// exportAuthorization exports one span through a provider built from cfg (its Endpoint
// replaced by a stand-in collector) and returns the Authorization header the collector got.
func exportAuthorization(t *testing.T, cfg Config) string {
	t.Helper()
	var (
		mu    sync.Mutex
		auths []string
	)
	coll := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-protobuf")
	}))
	defer coll.Close()
	cfg.Endpoint = coll.URL
	p, err := Start(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	p.TraceRequest()(context.Background(), dbrpc.TracedRequest{
		Op:    "Query",
		Trace: dbrpc.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}, Flags: 1},
	})(dbrpc.TraceResult{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(auths) != 1 {
		t.Fatalf("collector got %d exports, want 1", len(auths))
	}
	return auths[0]
}

func writeTokenFile(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "otel-token")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	// Chmod after the write: WriteFile's mode is filtered by the umask.
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestStartSendsBearerToken: a 0600 token file is trimmed and sent on every export exactly
// as "Authorization: Bearer <token>", the form the collector's bearertokenauth expects.
func TestStartSendsBearerToken(t *testing.T) {
	tok, err := ReadTokenFile(writeTokenFile(t, "  s3cret.token-value\n\n", 0o600))
	if err != nil {
		t.Fatal(err)
	}
	if got := exportAuthorization(t, Config{Token: tok}); got != "Bearer s3cret.token-value" {
		t.Errorf("Authorization = %q, want %q", got, "Bearer s3cret.token-value")
	}
	if got := exportAuthorization(t, Config{}); got != "" {
		t.Errorf("Authorization without a token = %q, want none", got)
	}
}

// TestReadTokenFileRefuses: a token file anyone but its owner can read or write is refused,
// as are a missing or empty file and a token that cannot go in a header. No error carries
// the token.
func TestReadTokenFileRefuses(t *testing.T) {
	const secret = "s3cret.token-value"
	cases := []struct {
		name string
		path string
		want string
	}{
		{"world-readable", writeTokenFile(t, secret, 0o644), "0600 or stricter"},
		{"group-readable", writeTokenFile(t, secret, 0o640), "0600 or stricter"},
		{"group-writable", writeTokenFile(t, secret, 0o620), "0600 or stricter"},
		{"other-writable", writeTokenFile(t, secret, 0o602), "0600 or stricter"},
		{"missing", filepath.Join(t.TempDir(), "absent"), "no such file"},
		{"empty", writeTokenFile(t, " \n", 0o600), "empty"},
		{"inner whitespace", writeTokenFile(t, "s3cret token", 0o600), "whitespace or control"},
		{"directory", t.TempDir(), "not a regular file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tok, err := ReadTokenFile(tc.path)
			if err == nil {
				t.Fatalf("ReadTokenFile accepted it (token %d bytes)", len(tok))
			}
			if !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), tc.path) {
				t.Errorf("err = %q, want it to name the path and say %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "s3cret") {
				t.Errorf("err carries the token: %q", err)
			}
		})
	}
	// 0400 is stricter than 0600 and is accepted.
	if _, err := ReadTokenFile(writeTokenFile(t, secret, 0o400)); err != nil {
		t.Errorf("0400 refused: %v", err)
	}
}

// fakeInfo is an os.FileInfo for the owner check, which a test cannot exercise with a real
// file without chown privileges.
type fakeInfo struct {
	mode os.FileMode
	uid  uint32
}

func (f fakeInfo) Name() string       { return "otel-token" }
func (f fakeInfo) Size() int64        { return 1 }
func (f fakeInfo) Mode() os.FileMode  { return f.mode }
func (f fakeInfo) ModTime() time.Time { return time.Time{} }
func (f fakeInfo) IsDir() bool        { return false }
func (f fakeInfo) Sys() any           { return &syscall.Stat_t{Uid: f.uid} }

func TestCheckTokenFileOwner(t *testing.T) {
	const daemon = 501
	cases := []struct {
		owner int // the uid the file must be owned by
		uid   uint32
		ok    bool
		name  string
	}{
		// A process that can become root reads as root, so only root may own the credential.
		{0, 0, true, "privileged: root-owned"},
		{0, daemon, false, "privileged: owned by the daemon's uid"},
		{0, 1000, false, "privileged: owned by another user"},
		// A process that cannot become root reads as itself, so only it may own the credential.
		{daemon, daemon, true, "unprivileged: owned by its own uid"},
		{daemon, 0, false, "unprivileged: root-owned"},
		{daemon, 1000, false, "unprivileged: owned by another user"},
	}
	for _, tc := range cases {
		err := checkTokenFileInfo(fakeInfo{mode: 0o600, uid: tc.uid}, tc.owner)
		if (err == nil) != tc.ok {
			t.Errorf("%s (uid %d): err = %v, want ok=%v", tc.name, tc.uid, err, tc.ok)
		}
	}
}

// The owner a credential needs follows who can read it: root for any process that can become
// root -- including the condor_master case, real uid 0 with the effective uid lowered -- and
// the process itself only when it cannot become root at all.
func TestRequiredOwner(t *testing.T) {
	cases := []struct {
		ruid, euid, want int
		name             string
	}{
		{0, 0, 0, "running as root"},
		{0, 1000, 0, "under condor_master: real root, effective condor"},
		{1000, 0, 0, "effective root"},
		{1000, 1000, 1000, "unprivileged process"},
	}
	for _, tc := range cases {
		if got := requiredOwner(tc.ruid, tc.euid); got != tc.want {
			t.Errorf("%s: requiredOwner(%d, %d) = %d, want %d", tc.name, tc.ruid, tc.euid, got, tc.want)
		}
	}
}

// TestPhaseSpans: a query's phases become span attributes, all of them, in milliseconds; only the
// sequential ones that ran in one stretch also become child spans, placed at the times they ran.
// An interleaved phase is never drawn, however long it took.
func TestPhaseSpans(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(Sampler()))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	hook := Hook(tp)

	start := time.Now().Add(-time.Second)
	var q dbrpc.TracedQuery
	q.Table, q.Duration = "history", 100*time.Millisecond
	p := &q.Phases
	p.Start = start
	at := func(ph collections.Phase, from, to time.Duration) { p.Add(ph, start.Add(from), start.Add(to)) }
	// Plan ran once, in one stretch: drawn. Records is interleaved: never drawn, however long.
	// Encode is sequential by kind but ran in two stretches with a write between them, so it is
	// not one bar either.
	at(collections.PhasePlan, 1*time.Millisecond, 3*time.Millisecond)
	at(collections.PhaseRecords, 3*time.Millisecond, 40*time.Millisecond)
	at(collections.PhaseWrite, 40*time.Millisecond, 50*time.Millisecond)
	at(collections.PhaseRecords, 50*time.Millisecond, 83*time.Millisecond)
	at(collections.PhaseEncode, 83*time.Millisecond, 85*time.Millisecond)
	at(collections.PhaseWrite, 85*time.Millisecond, 90*time.Millisecond)
	at(collections.PhaseEncode, 90*time.Millisecond, 93*time.Millisecond)
	p.Workers, p.WorkerBusy = 4, 250*time.Millisecond

	end := hook(context.Background(), dbrpc.TracedRequest{
		Op:    "QueryRawWireRefsStream",
		Trace: dbrpc.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}, Flags: 1},
	})
	end(dbrpc.TraceResult{HasQuery: true, Query: q})

	ended := rec.Ended()
	server := ended[len(ended)-1]
	if server.Name() != "dbrpc.QueryRawWireRefsStream" {
		t.Fatalf("last span = %q, want the server span", server.Name())
	}
	var children []sdktrace.ReadOnlySpan
	for _, s := range ended[:len(ended)-1] {
		if s.Parent().SpanID() == server.SpanContext().SpanID() {
			children = append(children, s)
		}
	}
	if len(children) != 1 || children[0].Name() != "dbrpc.phase.plan" {
		names := []string{}
		for _, c := range children {
			names = append(names, c.Name())
		}
		t.Fatalf("child spans = %v, want only dbrpc.phase.plan", names)
	}
	if c := children[0]; !c.StartTime().Equal(start.Add(time.Millisecond)) || !c.EndTime().Equal(start.Add(3*time.Millisecond)) {
		t.Errorf("plan span [%v, %v], want [%v, %v]", c.StartTime(), c.EndTime(), start.Add(time.Millisecond), start.Add(3*time.Millisecond))
	}

	a := map[attribute.Key]attribute.Value{}
	for _, kv := range server.Attributes() {
		a[kv.Key] = kv.Value
	}
	for k, want := range map[attribute.Key]float64{
		"dbrpc.phase.plan_ms": 2, "dbrpc.phase.records_ms": 70, "dbrpc.phase.encode_ms": 5, "dbrpc.phase.write_ms": 15,
		"dbrpc.query.duration_ms": 100, "dbrpc.phase.unaccounted_ms": 8, "dbrpc.phase.worker_busy_ms": 250,
	} {
		if v, ok := a[k]; !ok || v.Type() != attribute.FLOAT64 || v.AsFloat64() != want {
			t.Errorf("%s = %v (present %v), want %v", k, v.AsInterface(), ok, want)
		}
	}
	if v := a["dbrpc.phase.workers"]; v.AsInt64() != 4 {
		t.Errorf("dbrpc.phase.workers = %v, want 4", v.AsInterface())
	}
	if _, ok := a["dbrpc.phase.parse_ms"]; ok {
		t.Error("a phase that took no time is reported")
	}

	// A query whose phases were not measured reports none of them, and draws nothing.
	before := len(rec.Ended())
	end = hook(context.Background(), dbrpc.TracedRequest{
		Op:    "Query",
		Trace: dbrpc.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}, Flags: 1},
	})
	end(dbrpc.TraceResult{HasQuery: true, Query: dbrpc.TracedQuery{Table: "jobs", Duration: time.Millisecond}})
	ended = rec.Ended()
	if len(ended) != before+1 {
		t.Fatalf("%d spans for an unmeasured query, want only the server span", len(ended)-before)
	}
	for _, kv := range ended[len(ended)-1].Attributes() {
		if strings.HasPrefix(string(kv.Key), "dbrpc.phase.") {
			t.Errorf("unmeasured query reports %s", kv.Key)
		}
	}
}

// TestStepSpans: a query that reports steps draws a span per step under the server span, at the
// times it ran and with its counts, and each sequential phase under the step that holds it. A top-K
// also reports its ORDER BY on the server span.
func TestStepSpans(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(Sampler()))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	hook := Hook(tp)

	start := time.Now().Add(-time.Second)
	var q dbrpc.TracedQuery
	q.Op, q.Table, q.Limit, q.Rows, q.Duration = "TopK", "history", 50, 50, 100*time.Millisecond
	q.OrderAttr, q.Desc = "EnteredHistoryTime", true
	p := &q.Phases
	p.Start = start
	at := func(ph collections.Phase, from, to time.Duration) { p.Add(ph, start.Add(from), start.Add(to)) }
	step := func(s collections.Step, o collections.StepOutcome, from, to time.Duration, rows, scanned, skipped int32) {
		p.Steps[p.NSteps] = collections.StepSpan{Step: s, Outcome: o, First: from, End: to, Rows: rows,
			SegmentsScanned: scanned, SegmentsSkipped: skipped}
		p.NSteps++
	}
	at(collections.PhaseParse, 0, 1*time.Millisecond) // before any step: under the server span
	step(collections.StepTopKCutoff, collections.OutcomeDeclined, 1*time.Millisecond, 2*time.Millisecond, 0, 0, 0)
	step(collections.StepTopKZoneWalk, collections.OutcomeNone, 2*time.Millisecond, 90*time.Millisecond, 50, 3, 40)
	at(collections.PhasePlan, 2*time.Millisecond, 4*time.Millisecond)
	at(collections.PhaseRecords, 4*time.Millisecond, 90*time.Millisecond)
	step(collections.StepEncode, collections.OutcomeNone, 90*time.Millisecond, 99*time.Millisecond, 50, 0, 0)
	at(collections.PhaseEncode, 90*time.Millisecond, 99*time.Millisecond)

	end := hook(context.Background(), dbrpc.TracedRequest{
		Op:    "TopK",
		Trace: dbrpc.TraceContext{TraceID: [16]byte{1}, SpanID: [8]byte{2}, Flags: 1},
	})
	end(dbrpc.TraceResult{HasQuery: true, Query: q})

	ended := rec.Ended()
	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range ended {
		byName[s.Name()] = s
	}
	server := byName["dbrpc.TopK"]
	if server == nil {
		t.Fatalf("no server span among %d", len(ended))
	}
	parentOf := map[string]string{
		"dbrpc.phase.parse":    "dbrpc.TopK",
		"dbrpc.topk.cutoff":    "dbrpc.TopK",
		"dbrpc.topk.zone_walk": "dbrpc.TopK",
		"dbrpc.encode":         "dbrpc.TopK",
		"dbrpc.phase.plan":     "dbrpc.topk.zone_walk",
		"dbrpc.phase.encode":   "dbrpc.encode",
	}
	if len(ended) != len(parentOf)+1 {
		names := []string{}
		for _, s := range ended {
			names = append(names, s.Name())
		}
		t.Errorf("spans %v, want the server span and %d children", names, len(parentOf))
	}
	for name, parent := range parentOf {
		s, ps := byName[name], byName[parent]
		if s == nil || ps == nil {
			t.Errorf("span %s or its parent %s missing", name, parent)
			continue
		}
		if s.Parent().SpanID() != ps.SpanContext().SpanID() {
			t.Errorf("%s is not a child of %s", name, parent)
		}
	}
	walk := byName["dbrpc.topk.zone_walk"]
	if walk != nil {
		if !walk.StartTime().Equal(start.Add(2*time.Millisecond)) || !walk.EndTime().Equal(start.Add(90*time.Millisecond)) {
			t.Errorf("zone walk span [%v, %v], want [2ms, 90ms] from the start", walk.StartTime().Sub(start), walk.EndTime().Sub(start))
		}
		a := map[attribute.Key]attribute.Value{}
		for _, kv := range walk.Attributes() {
			a[kv.Key] = kv.Value
		}
		for k, want := range map[attribute.Key]int64{"dbrpc.step.rows": 50, "dbrpc.step.segments_scanned": 3, "dbrpc.step.segments_skipped": 40} {
			if a[k].AsInt64() != want {
				t.Errorf("zone walk %s = %v, want %d", k, a[k].AsInterface(), want)
			}
		}
		if _, ok := a["dbrpc.step.outcome"]; ok {
			t.Error("a step with no outcome reports one")
		}
	}
	if cut := byName["dbrpc.topk.cutoff"]; cut != nil {
		found := false
		for _, kv := range cut.Attributes() {
			found = found || (kv.Key == "dbrpc.step.outcome" && kv.Value.AsString() == "declined")
		}
		if !found {
			t.Error("cutoff span does not say it declined")
		}
	}
	a := map[attribute.Key]attribute.Value{}
	for _, kv := range server.Attributes() {
		a[kv.Key] = kv.Value
	}
	if a["dbrpc.query.order_attr"].AsString() != "EnteredHistoryTime" || !a["dbrpc.query.order_desc"].AsBool() || a["dbrpc.query.limit"].AsInt64() != 50 {
		t.Errorf("server span order_attr=%v order_desc=%v limit=%v, want EnteredHistoryTime, true, 50",
			a["dbrpc.query.order_attr"].AsInterface(), a["dbrpc.query.order_desc"].AsInterface(), a["dbrpc.query.limit"].AsInterface())
	}
}
