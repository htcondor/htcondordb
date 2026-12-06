package server

import (
	"context"
	"fmt"
	"testing"

	"github.com/PelicanPlatform/classad/db"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// BenchmarkTracedRequests is one top-K and one projected query against a history archive, from
// a caller that did not sample its span (what every untraced request costs) and from one that did,
// recorded through the daemon's hook into an in-memory recorder.
func BenchmarkTracedRequests(b *testing.B) {
	rec := tracetest.NewSpanRecorder()
	svc := newTracedServiceIn(b, rec, b.TempDir())
	a, err := svc.Catalog().CreateArchiveTable("history", db.ArchiveConfig{SegmentSize: 1 << 14, ZoneAttrs: []string{"EnteredHistoryTime"}})
	if err != nil {
		b.Fatal(err)
	}
	for i := range 20000 {
		ad := fmt.Sprintf("ClusterId = %d\nProcId = 0\nOwner = \"user%d\"\nJobStatus = %d\nEnteredHistoryTime = %d\n",
			i, i%7, 3+i%2, 1700000000+i)
		if err := a.AppendOld(ad); err != nil {
			b.Fatal(err)
		}
	}
	if err := a.Flush(); err != nil {
		b.Fatal(err)
	}
	a.BuildAndEnableSchemaScan(2000, 4)
	c := dialTraced(b, svc, LevelRead)
	proj := []string{"ClusterId", "ProcId", "Owner", "EnteredHistoryTime"}
	discard := func(string) bool { return true }
	topK := func(ctx context.Context) error {
		_, err := c.TopK(ctx, "history", `Owner == "user3"`, proj, "EnteredHistoryTime", true, 50)
		return err
	}
	query := func(ctx context.Context) error {
		return c.QueryRawProjectStream(ctx, "history", "ClusterId >= 1000 && ClusterId < 1500", proj, 0, discard)
	}
	for _, call := range []struct {
		name string
		run  func(context.Context) error
	}{{"topk", topK}, {"query", query}} {
		for _, mode := range []struct {
			name  string
			flags trace.TraceFlags
		}{{"unsampled", 0}, {"sampled", trace.FlagsSampled}} {
			b.Run(call.name+"/"+mode.name, func(b *testing.B) {
				ctx := callerContext(mode.flags)
				b.ReportAllocs()
				for b.Loop() {
					if err := call.run(ctx); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
