package schedule

import (
	"context"
	"fmt"
	"net"
	"slices"

	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/repl"
)

// LoopbackRunner runs each statement through srv over an in-process connection served with
// opts, so a run takes the same server-side INSERT ... SELECT path a client's statement takes
// and is refused by the same gates (a table an in-process writer owns, a read-only node).
//
// opts is the authority every run has. The daemon passes WRITE-level options: enough for an
// INSERT ... SELECT and nothing more -- no private attributes, no administrative or DAEMON-only
// requests. A run does not depend on the credential of whoever created the schedule, and its
// output lands in a table any reader may read.
//
// The runner executes st, the statement the scheduler parsed and checked, and refuses anything
// but INSERT ... SELECT even so.
//
// ONCE SENT, THE REQUEST IS WAITED FOR, unless the daemon is shutting down and the server's
// work stops with the connection. The server-side INSERT ... SELECT does not stop when its
// client gives up -- a unary dbrpc call sends no cancel, and the write follows the reduce -- so a
// runner that returned on cancel would report a run finished whose rows were still about to
// land, and the scheduler's hold on the target, which lasts as long as the runner, would end
// early. So a cancel from DROP or a step-down (ctx) is honoured only before the request is sent.
//
// Shutdown (ShutdownContext) differs by source. A reduce over a mutable table or a view stops
// when its connection closes, which is what returning here does; waiting for it would hold the
// daemon's shutdown for a whole run the server would have stopped. A reduce over an archive has
// no such stop, and its write lands whatever happens: that one is waited for, as the server's
// own shutdown would wait for it.
func LoopbackRunner(srv *dbrpc.Server, opts dbrpc.ServeOptions) Runner {
	return func(ctx context.Context, def Definition, st *repl.Statement) (int, error) {
		if st == nil || st.Kind != repl.StmtInsert || st.Source == nil {
			return 0, fmt.Errorf("schedule %s: only INSERT ... SELECT is run", def.Name)
		}
		attrs, missing := loopbackPeerAttrs()
		if len(missing) > 0 {
			return 0, fmt.Errorf("dbrpc advertises no %v, which a client asks for", missing)
		}
		cc, sc := net.Pipe()
		connOpts := opts
		connOpts.Peer = "schedule " + def.Name
		go func() { _ = srv.ServeConnOpts(dbrpc.NewStreamConn(sc), connOpts) }()
		client := dbrpc.NewClient(dbrpc.NewStreamConn(cc), dbrpc.WithPeerSessionAttrs(attrs))
		defer func() { _ = client.Close() }()

		ex := repl.NewExecutor(client, repl.ExecConfig{})
		d, err := repl.ParseDialect(def.Dialect)
		if err != nil {
			return 0, err
		}
		ex.SetDialect(d)
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		inflight := context.WithoutCancel(ctx)
		if sd := ShutdownContext(ctx); sd != nil {
			archives, err := client.ArchiveTables(ctx)
			if err != nil {
				return 0, err
			}
			// Table names are matched exactly, as the catalog matches them: a mutable table whose
			// name differs from an archive's only in case is not an archive.
			if !slices.Contains(archives, st.Source.Table) {
				inflight = sd
			}
		}
		restore := ex.SetOpContext(inflight)
		defer restore()
		res, err := ex.Exec(st)
		if err != nil {
			return 0, err
		}
		return res.Affected, nil
	}
}

type shutdownKey struct{}

// WithShutdown attaches to a run's ctx the context that is cancelled only when the scheduler
// shuts down. The scheduler does this for every run; see LoopbackRunner for what a runner does
// with it.
func WithShutdown(ctx, shutdown context.Context) context.Context {
	return context.WithValue(ctx, shutdownKey{}, shutdown)
}

// ShutdownContext is the shutdown context WithShutdown attached, or nil.
func ShutdownContext(ctx context.Context) context.Context {
	sd, _ := ctx.Value(shutdownKey{}).(context.Context)
	return sd
}

// loopbackPeerAttrs is the advertisement a loopback client reads its server from: the build's
// features (dbrpc.ServerSessionAttrs). A server may serve fewer -- a consistent node with a
// text-only propose hook refuses wire-form NewClassAd writes -- but a schedule's INSERT ... SELECT
// uses none of those. A client attribute the build does not advertise would read as unknown, and
// is reported instead.
func loopbackPeerAttrs() (map[string]string, []string) {
	attrs := dbrpc.ServerSessionAttrs()
	var missing []string
	for _, name := range dbrpc.ClientSessionAttrNames() {
		if _, ok := attrs[name]; !ok {
			missing = append(missing, name)
		}
	}
	return attrs, missing
}
