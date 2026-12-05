// Package tracing records the dbrpc requests a caller traced as OpenTelemetry server spans.
//
// htcondordb never starts a trace of its own. A dbrpc client attaches its span's context
// to a request only when that span is sampled, and the server calls the TraceRequest hook
// only for a request that carries one, so the spans recorded here are exactly the requests
// a caller chose to trace. The sampler is ParentBased(NeverSample) to keep it that way.
//
// A span carries the operation, its outcome and response size, and for a query the table,
// row counts, scan counters, a top-K's ORDER BY, and where the query's time went: the passes
// it ran (its steps) and its phases. It never carries the constraint, which can name private
// attributes and their values, or the peer identity: spans are exported off the host.
package tracing

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/PelicanPlatform/classad/collections"
	"github.com/PelicanPlatform/classad/dbrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// ServiceName is the service.name resource attribute of every span this daemon exports.
const ServiceName = "htcondordb"

// tracerName is the instrumentation scope of the dbrpc server spans.
const tracerName = "github.com/htcondor/htcondordb/tracing"

// tracesPath is the OTLP/HTTP traces path, appended to a base endpoint URL.
const tracesPath = "/v1/traces"

// Config configures the exporter. Start is only called when Endpoint is set.
type Config struct {
	// Endpoint is the OTLP/HTTP base URL of a collector, e.g. http://otel-collector:4318.
	// Spans are posted to <Endpoint>/v1/traces; a URL that already ends in /v1/traces is
	// used as given.
	Endpoint string
	// ServiceVersion is the service.version resource attribute; empty omits it.
	ServiceVersion string
	// HostName is the host.name resource attribute; empty takes os.Hostname.
	HostName string
	// OnError, when set, receives the SDK's errors (a failed export, a full queue) in place
	// of OpenTelemetry's default handler, which writes to stderr.
	OnError func(error)
	// Token, when set, is sent as "Authorization: Bearer <Token>" on every export. Read it
	// with ReadTokenFile.
	Token string
}

// Provider is a running TracerProvider exporting to an OTLP/HTTP collector.
type Provider struct {
	tp *sdktrace.TracerProvider
	// TracesURL is the URL spans are posted to.
	TracesURL string
	hook      func(context.Context, dbrpc.TracedRequest) func(dbrpc.TraceResult)
}

// ResolveEndpoint resolves a configured endpoint to the URL spans are posted to. It refuses
// anything but an absolute http or https URL.
func ResolveEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(endpoint))
	if err != nil {
		return "", fmt.Errorf("tracing: endpoint %q: %w", endpoint, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("tracing: endpoint %q: want an http:// or https:// URL with a host", endpoint)
	}
	if !strings.HasSuffix(u.Path, tracesPath) {
		u.Path = strings.TrimSuffix(u.Path, "/") + tracesPath
	}
	return u.String(), nil
}

// Start builds a TracerProvider that batches spans to cfg.Endpoint and installs it as the
// process's global provider. The caller must Shutdown the returned Provider on exit, which
// flushes what is still batched.
func Start(ctx context.Context, cfg Config) (*Provider, error) {
	if cfg.Endpoint == "" {
		return nil, errors.New("tracing: no endpoint")
	}
	tracesURL, err := ResolveEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	expOpts := []otlptracehttp.Option{otlptracehttp.WithEndpointURL(tracesURL)}
	if cfg.Token != "" {
		expOpts = append(expOpts, otlptracehttp.WithHeaders(map[string]string{"Authorization": "Bearer " + cfg.Token}))
	}
	exp, err := otlptracehttp.New(ctx, expOpts...)
	if err != nil {
		return nil, fmt.Errorf("tracing: OTLP exporter: %w", err)
	}
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(resourceAttrs(cfg)...))
	if err != nil {
		_ = exp.Shutdown(ctx)
		return nil, fmt.Errorf("tracing: resource: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(Sampler()),
	)
	if cfg.OnError != nil {
		otel.SetErrorHandler(otel.ErrorHandlerFunc(cfg.OnError))
	}
	otel.SetTracerProvider(tp)
	return &Provider{tp: tp, TracesURL: tracesURL, hook: Hook(tp)}, nil
}

// resourceAttrs is the resource the daemon's spans are reported under.
func resourceAttrs(cfg Config) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String("service.name", ServiceName)}
	if cfg.ServiceVersion != "" {
		attrs = append(attrs, attribute.String("service.version", cfg.ServiceVersion))
	}
	host := cfg.HostName
	if host == "" {
		host, _ = os.Hostname()
	}
	if host != "" {
		attrs = append(attrs, attribute.String("host.name", host))
	}
	return attrs
}

// Sampler records a span only when its remote parent was sampled: the daemon never roots a
// trace of its own.
func Sampler() sdktrace.Sampler { return sdktrace.ParentBased(sdktrace.NeverSample()) }

// TraceRequest is the dbrpc.ServeOptions.TraceRequest hook for this provider.
func (p *Provider) TraceRequest() func(context.Context, dbrpc.TracedRequest) func(dbrpc.TraceResult) {
	return p.hook
}

// Shutdown flushes batched spans and stops the exporter. ctx bounds how long it waits.
func (p *Provider) Shutdown(ctx context.Context) error { return p.tp.Shutdown(ctx) }

// rpcSystem is the rpc.system attribute of every dbrpc span.
var rpcSystem = attribute.String("rpc.system", "dbrpc")

// opSpan is what a span for one opcode is started with, built once per opcode name.
type opSpan struct {
	name string
	opts []trace.SpanStartOption
}

// Hook returns a dbrpc.ServeOptions.TraceRequest function that records each traced request
// as a server span from tp, named dbrpc.<Op>, under the caller's span.
//
// The span is a sibling of the handler's work rather than its parent: dbrpc does not let
// the hook replace the handler's context. Nothing in dbrpc starts spans of its own today.
func Hook(tp trace.TracerProvider) func(context.Context, dbrpc.TracedRequest) func(dbrpc.TraceResult) {
	tracer := tp.Tracer(tracerName)
	var ops sync.Map // op name -> *opSpan
	return func(ctx context.Context, req dbrpc.TracedRequest) func(dbrpc.TraceResult) {
		// dbrpc clients send only sampled contexts; another client could send an unsampled
		// one, which the sampler would drop anyway. Skip building a span for it.
		if req.Trace.Flags&byte(trace.FlagsSampled) == 0 {
			return nil
		}
		s, ok := ops.Load(req.Op)
		if !ok {
			s, _ = ops.LoadOrStore(req.Op, &opSpan{
				name: "dbrpc." + req.Op,
				opts: []trace.SpanStartOption{
					trace.WithSpanKind(trace.SpanKindServer),
					trace.WithAttributes(rpcSystem, attribute.String("rpc.method", req.Op)),
				},
			})
		}
		op := s.(*opSpan)
		parent := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID:    trace.TraceID(req.Trace.TraceID),
			SpanID:     trace.SpanID(req.Trace.SpanID),
			TraceFlags: trace.TraceFlags(req.Trace.Flags),
			Remote:     true,
		})
		_, span := tracer.Start(trace.ContextWithRemoteSpanContext(ctx, parent), op.name, op.opts...)
		return func(res dbrpc.TraceResult) {
			if res.HasQuery {
				childSpans(tracer, span, &res.Query.Phases)
			}
			finishSpan(span, res)
		}
	}
}

// phaseAttrKeys are the span attributes of the query phases, dbrpc.phase.<name>_ms.
//
// Milliseconds as a float, the unit dbrpc.write_blocked_ms already uses on the same span, so the
// two can be read side by side (write_blocked_ms equals phase.write_ms) and a dashboard needs one
// conversion, not two. A float64 of milliseconds carries nanoseconds exactly up to days, so
// nothing is lost against an integer of nanoseconds.
var phaseAttrKeys = func() (keys [collections.NumPhases]attribute.Key) {
	for p := range collections.NumPhases {
		keys[p] = attribute.Key("dbrpc.phase." + p.Name() + "_ms")
	}
	return keys
}()

// phaseSpanNames are the names of the child spans drawn for sequential phases, dbrpc.phase.<name>.
var phaseSpanNames = func() (names [collections.NumPhases]string) {
	for p := range collections.NumPhases {
		names[p] = "dbrpc.phase." + p.Name()
	}
	return names
}()

func millis(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// stepSpanNames are the names of the spans drawn for a query's steps, dbrpc.<name>: for example
// dbrpc.topk.cutoff.
var stepSpanNames = func() (names [collections.NumSteps]string) {
	for s := range collections.NumSteps {
		names[s] = "dbrpc." + s.Name()
	}
	return names
}()

// childSpans draws what ran inside a traced query under its server span: a span per step (each
// pass of a multi-pass query, such as a top-K's cutoff scan, its projection and its encode), and
// the sequential phases, each under the step it ran in or, outside every step, under span.
func childSpans(tracer trace.Tracer, span trace.Span, p *collections.QueryPhases) {
	if !span.IsRecording() {
		return
	}
	steps := p.RecordedSteps()
	if len(steps) == 0 {
		phaseSpans(tracer, span, p, nil, nil)
		return
	}
	ctx := trace.ContextWithSpan(context.Background(), span)
	stepSpans := make([]trace.Span, len(steps))
	for i, st := range steps {
		attrs := make([]attribute.KeyValue, 0, 4)
		attrs = append(attrs,
			attribute.Int("dbrpc.step.rows", int(st.Rows)),
			attribute.Int("dbrpc.step.segments_scanned", int(st.SegmentsScanned)),
			attribute.Int("dbrpc.step.segments_skipped", int(st.SegmentsSkipped)),
		)
		if o := st.Outcome.Name(); o != "" {
			attrs = append(attrs, attribute.String("dbrpc.step.outcome", o))
		}
		_, stepSpans[i] = tracer.Start(ctx, stepSpanNames[st.Step],
			trace.WithTimestamp(p.Start.Add(st.First)), trace.WithSpanKind(trace.SpanKindInternal),
			trace.WithAttributes(attrs...))
	}
	phaseSpans(tracer, span, p, steps, stepSpans)
	for i, st := range steps {
		stepSpans[i].End(trace.WithTimestamp(p.Start.Add(st.End)))
	}
}

// phaseSpans draws the query's sequential phases as child spans, at the times they ran: each
// under the step (steps[i], drawn as stepSpans[i]) whose interval holds it, else under span.
//
// Only a phase that is sequential by kind (collections.Phase.Sequential: planning, the declined
// aggregate strategies, encoding a finished answer) AND ran in one unbroken stretch this time
// (QueryPhases.Contiguous) is drawn. Everything else -- the record walk, snapshots, index probes,
// waiting on workers or the connection -- is a sum over many short stretches interleaved with each
// other, and drawing it as one bar would show a waterfall that never happened. Those are span
// attributes (see phaseAttrs), with the sequential ones repeated there so the attributes alone add
// up.
//
// The times come from the phases' own offsets from the handler's start, so a child is placed
// where the server spent it rather than where this hook happened to run.
func phaseSpans(tracer trace.Tracer, span trace.Span, p *collections.QueryPhases, steps []collections.StepSpan, stepSpans []trace.Span) {
	if !span.IsRecording() || p.Accounted() == 0 {
		return
	}
	for ph := range collections.NumPhases {
		if !ph.Sequential() || !p.Contiguous(ph) {
			continue
		}
		parent := span
		first, end := p.First[ph], p.First[ph]+p.Dur[ph]
		for i, st := range steps {
			if st.First <= first && end <= st.End {
				parent = stepSpans[i]
				break
			}
		}
		start := p.Start.Add(first)
		_, child := tracer.Start(trace.ContextWithSpan(context.Background(), parent), phaseSpanNames[ph],
			trace.WithTimestamp(start), trace.WithSpanKind(trace.SpanKindInternal))
		child.End(trace.WithTimestamp(start.Add(p.Dur[ph])))
	}
}

// phaseAttrs appends the query's phases to attrs: every phase that took time, the time no phase
// claimed, and the parallel workers' summed time, which runs beside the query's wall time and is
// not part of it. Nothing is appended for a query whose phases were not measured.
func phaseAttrs(attrs []attribute.KeyValue, q *dbrpc.TracedQuery) []attribute.KeyValue {
	p := &q.Phases
	acc := p.Accounted()
	if acc == 0 {
		return attrs
	}
	for ph := range collections.NumPhases {
		if d := p.Dur[ph]; d > 0 {
			attrs = append(attrs, attribute.Float64(string(phaseAttrKeys[ph]), millis(d)))
		}
	}
	attrs = append(attrs,
		attribute.Float64("dbrpc.query.duration_ms", millis(q.Duration)),
		attribute.Float64("dbrpc.phase.unaccounted_ms", millis(max(q.Duration-acc, 0))),
	)
	if p.Workers > 0 {
		attrs = append(attrs,
			attribute.Int("dbrpc.phase.workers", p.Workers),
			attribute.Float64("dbrpc.phase.worker_busy_ms", millis(p.WorkerBusy)),
		)
	}
	return attrs
}

// finishSpan records what the request did on span and ends it.
//
// Error and bad-request outcomes set the span's status, described by the status name alone,
// never an error message: a message can quote the request. A missing key and a commit
// conflict are answers, so they are reported as dbrpc.status only.
//
// Scan and column counters are zero when the query path did not measure them, so a zero
// block is left out rather than reported as a scan that touched nothing.
func finishSpan(span trace.Span, res dbrpc.TraceResult) {
	if !span.IsRecording() {
		span.End()
		return
	}
	status := res.Status.String()
	switch res.Status {
	case dbrpc.TraceError, dbrpc.TraceBadRequest:
		span.SetStatus(codes.Error, status)
	}
	attrs := make([]attribute.KeyValue, 0, 56)
	attrs = append(attrs,
		attribute.String("dbrpc.status", status),
		attribute.Int("dbrpc.response.frames", res.Frames),
		attribute.Int64("dbrpc.response.bytes", res.Bytes),
		attribute.Float64("dbrpc.write_blocked_ms", float64(res.WriteBlocked)/float64(time.Millisecond)),
	)
	if res.HasQuery {
		q := res.Query
		attrs = append(attrs,
			attribute.String("db.collection.name", q.Table),
			attribute.Int("dbrpc.query.rows", q.Rows),
			attribute.Int("dbrpc.query.limit", q.Limit),
			attribute.Int("dbrpc.query.projection", q.Projection),
		)
		if q.OrderAttr != "" {
			// A top-K's ORDER BY: an attribute name, never a value. dbrpc.query.limit is its k.
			attrs = append(attrs,
				attribute.String("dbrpc.query.order_attr", q.OrderAttr),
				attribute.Bool("dbrpc.query.order_desc", q.Desc),
			)
		}
		if sc := q.Scan; sc.SegmentsTotal > 0 {
			attrs = append(attrs,
				attribute.Int("dbrpc.scan.segments_total", sc.SegmentsTotal),
				attribute.Int("dbrpc.scan.segments_pruned", sc.SegmentsPruned),
				attribute.Int("dbrpc.scan.segments_scanned", sc.SegmentsScanned),
				attribute.Int("dbrpc.scan.segments_order_skipped", sc.SegmentsOrderSkipped),
				attribute.Int("dbrpc.scan.segments_indexed", sc.SegmentsIndexed),
				attribute.Int("dbrpc.scan.records_visited", sc.RecordsVisited),
				attribute.Int("dbrpc.scan.records_reassembled", sc.RecordsReassembled),
				attribute.Int("dbrpc.scan.records_column_decided", sc.RecordsColumnDecided),
				attribute.Int("dbrpc.scan.rows_matched", sc.RowsMatched),
				// Why records were or were not reassembled: decided by one conjunct
				// from the columns, matched on a narrowed record, or rebuilt only
				// because the projection reaches outside itself (closure).
				attribute.Int("dbrpc.scan.records_conjunct_rejected", sc.RecordsConjunctRejected),
				attribute.Int("dbrpc.scan.records_narrow_matched", sc.RecordsNarrowMatched),
				attribute.Int("dbrpc.scan.records_closure_reassembled", sc.RecordsClosureReassembled),
				// How the index probe went: segments answered from postings (above),
				// proved empty by their index, or walked because no index covered them.
				attribute.Int("dbrpc.scan.segments_index_skipped", sc.SegmentsIndexSkipped),
				attribute.Int("dbrpc.scan.segments_unindexed", sc.SegmentsUnindexed),
				attribute.Int("dbrpc.scan.index_candidates", sc.IndexCandidates),
			)
			// The strategy that answered, where the read path reports one.
			if sc.Tier != collections.TierUnreported {
				attrs = append(attrs, attribute.String("dbrpc.scan.tier", sc.Tier.String()))
			}
		}
		if cs := q.Columns; cs.Rows > 0 {
			attrs = append(attrs,
				attribute.Int("dbrpc.columns.vector_blocks", cs.VectorBlocks),
				attribute.Int("dbrpc.columns.scope_blocks", cs.ScopeBlocks),
				attribute.Int("dbrpc.columns.pruned_blocks", cs.PrunedBlocks),
				attribute.Int("dbrpc.columns.row_windows", cs.RowWindows),
				attribute.Int("dbrpc.columns.churn_blocks", cs.ChurnBlocks),
				attribute.Int("dbrpc.columns.empty_blocks", cs.EmptyBlocks),
				attribute.Int("dbrpc.columns.pruned_segments", cs.PrunedSegs),
				// Where the cells came from: the blocks' columns, or the records'
				// own wire form (and how many record reads that took).
				attribute.Int("dbrpc.columns.column_cells", cs.ColumnCells),
				attribute.Int("dbrpc.columns.record_cells", cs.RecordCells),
				attribute.Int("dbrpc.columns.record_reads", cs.RecordReads),
			)
		}
		attrs = phaseAttrs(attrs, &res.Query)
	}
	span.SetAttributes(attrs...)
	span.End()
}
