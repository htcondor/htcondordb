package main

import (
	"context"

	cedaraudit "github.com/htcondor/cedar/audit"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/audit"
	"github.com/htcondor/golang-htcondor/authz"
)

// serveAudit records srv's audit events in the daemon's journal j and serves j over AUDIT_READ,
// to the identities ALLOW_AUDIT in policy names or, while it is unset, those holding DAEMON, as
// daemon.Authz.Serve does for a daemon on its serve loop. This daemon keeps its
// own authorizer and cedar's accept loop, so it installs the two itself. A hook srv already had
// still receives every event. Without a journal (HTCONDORDB_AUDIT_LOG set empty, or one that
// could not be opened) it does nothing, and AUDIT_READ is not registered.
func serveAudit(srv *cedarserver.Server, j *audit.Journal, policy func() *authz.Policy) {
	if j == nil {
		return
	}
	next := srv.Audit
	if next == nil && srv.SecurityConfig != nil {
		next = srv.SecurityConfig.Audit
	}
	srv.Audit = func(ctx context.Context, e cedaraudit.Event) {
		j.Record(ctx, e)
		if next != nil {
			next(ctx, e)
		}
	}
	audit.NewReadServer(j, audit.DefaultMaxReaders).Register(srv, policy)
}
