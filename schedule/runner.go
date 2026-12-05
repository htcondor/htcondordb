package schedule

import (
	"context"
	"fmt"
	"net"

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
// ONCE SENT, THE REQUEST IS WAITED FOR, cancelled or not. The server-side INSERT ... SELECT does
// not stop when its client gives up -- a unary dbrpc call sends no cancel, and the write follows
// the reduce unconditionally -- so a runner that returned on cancel would report a run finished
// whose rows were still about to land. The scheduler's hold on the target lasts as long as the
// runner, so the runner lasts as long as the server's work. ctx is honoured only before the
// request is sent.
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
		restore := ex.SetOpContext(context.WithoutCancel(ctx))
		defer restore()
		res, err := ex.Exec(st)
		if err != nil {
			return 0, err
		}
		return res.Affected, nil
	}
}

// loopbackPeerAttrs is the advertisement a loopback client reads its server from. The peer is
// this process, so what it advertises is dbrpc.ServerSessionAttrs() exactly; a client attribute
// the server does not advertise would read as unknown, and is reported instead.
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
