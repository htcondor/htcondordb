package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	"github.com/htcondor/golang-htcondor/audit"
	"github.com/htcondor/golang-htcondor/authz"
	"github.com/htcondor/golang-htcondor/config"
	"github.com/htcondor/golang-htcondor/daemon"
	"github.com/htcondor/golang-htcondor/logging"

	"github.com/htcondor/htcondordb/command"
)

// The daemon keeps its audit journal where daemon.New opens it, records its command socket's
// security events there, and serves the journal over AUDIT_READ to DAEMON, with ALLOW_AUDIT unset -- without
// taking DBScheduleControl's place on the same server.
func TestAuditJournalWrittenAndServed(t *testing.T) {
	logDir := t.TempDir()
	cfg, err := config.NewFromReaderWithOptions(strings.NewReader("LOG = "+logDir+"\nAUDIT_FLUSH_INTERVAL = 0\n"),
		config.ConfigOptions{Subsystem: "HTCONDORDB"})
	if err != nil {
		t.Fatal(err)
	}
	logger, err := logging.New(&logging.Config{OutputPath: "stderr", SkipGlobalInstall: true})
	if err != nil {
		t.Fatal(err)
	}
	d, err := daemon.New(daemon.Options{Subsys: "HTCONDORDB", Config: cfg, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	if d.Audit() == nil {
		t.Fatal("daemon.New opened no audit journal")
	}
	// The default the configuration docs name.
	if _, err := os.Stat(filepath.Join(logDir, "HtcondordbAuditLog")); err != nil {
		t.Fatalf("journal file: %v", err)
	}

	h := newSCHarness(t, "READ", "WRITE", "ADMINISTRATOR", "DAEMON")
	serveAudit(h.srv, d.Audit(), auditPolicy(t, ""))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- d.Serve(ctx, ln, h.srv.Serve) }()
	t.Cleanup(func() {
		cancel()
		<-served
	})

	// DBScheduleControl still reaches its own handler.
	resp, err := h.exchange(createRequest("hourly"))
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		msg, _ := resp.EvaluateAttrString("Error")
		t.Fatalf("create: %s", msg)
	}

	// The journal holds that ADMINISTRATOR command, read back over AUDIT_READ.
	addr := "<" + ln.Addr().String() + ">"
	errFound := errors.New("found")
	rctx, rcancel := context.WithTimeout(ctx, 20*time.Second)
	defer rcancel()
	err = audit.ReadRemote(rctx, addr, h.clientSecurity(addr), audit.ReadRequest{Follow: true}, audit.ReadCallbacks{
		Line: func(raw []byte) error {
			ad, perr := classad.Parse(strings.TrimSpace(string(raw)))
			if perr != nil {
				return nil
			}
			if n, ok := ad.EvaluateAttrInt(audit.AttrCommand); ok && n == command.DBScheduleControl {
				return errFound
			}
			return nil
		},
	})
	if !errors.Is(err, errFound) {
		t.Fatalf("no DBScheduleControl record read over AUDIT_READ: %v", err)
	}
}

// auditPolicy is a policy whose only setting is ALLOW_AUDIT.
func auditPolicy(t *testing.T, allow string) func() *authz.Policy {
	t.Helper()
	cfg, err := config.NewFromReaderWithOptions(strings.NewReader("ALLOW_AUDIT = "+allow+"\n"),
		config.ConfigOptions{Subsystem: "HTCONDORDB"})
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPolicy(cfg, "HTCONDORDB")
	if err != nil {
		t.Fatal(err)
	}
	return func() *authz.Policy { return p }
}

// ALLOW_AUDIT decides who reads the journal, and holding DAEMON does while it is unset.
func TestAuditReadAccess(t *testing.T) {
	for _, tc := range []struct {
		name       string
		allowAudit string
		granted    []string
		want       bool
	}{
		{"DAEMON, ALLOW_AUDIT unset", "", []string{"READ", "WRITE", "DAEMON"}, true},
		{"ADMINISTRATOR, ALLOW_AUDIT unset", "", []string{"READ", "WRITE", "ADMINISTRATOR"}, false},
		{"READ, in ALLOW_AUDIT", scIdentity, []string{"READ"}, true},
		{"DAEMON, not in ALLOW_AUDIT", "other@example.org", []string{"READ", "WRITE", "DAEMON"}, false},
		{"in ALLOW_AUDIT, without READ", scIdentity, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j, err := audit.Open(audit.Options{Path: filepath.Join(t.TempDir(), "HtcondordbAuditLog"), Subsys: "HTCONDORDB"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = j.Close() })

			h := newSCHarness(t, tc.granted...)
			serveAudit(h.srv, j, auditPolicy(t, tc.allowAudit))
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			served := make(chan struct{})
			go func() {
				defer close(served)
				_ = h.srv.Serve(ctx, ln)
			}()
			t.Cleanup(func() {
				cancel()
				<-served
			})

			addr := "<" + ln.Addr().String() + ">"
			err = audit.ReadRemote(ctx, addr, h.clientSecurity(addr), audit.ReadRequest{}, audit.ReadCallbacks{})
			if (err == nil) != tc.want {
				t.Fatalf("AUDIT_READ: %v, want admitted = %v", err, tc.want)
			}
		})
	}
}

// Without a journal nothing is registered at AUDIT_READ.
func TestServeAuditWithoutJournal(t *testing.T) {
	h := newSCHarness(t, "READ")
	serveAudit(h.srv, nil, auditPolicy(t, ""))
	if h.srv.Audit != nil {
		t.Fatal("a hook was installed without a journal")
	}
	if perms := h.srv.CommandPerms(commands.AUDIT_READ); perms != nil {
		t.Fatalf("AUDIT_READ registered at %v without a journal", perms)
	}
}

// clientSecurity is the harness identity's client configuration for a TCP connection to addr.
func (h *scHarness) clientSecurity(addr string) *security.SecurityConfig {
	h.t.Helper()
	now := time.Now().Unix()
	tok, err := security.GenerateJWT(h.keyDir, "POOL", scIdentity, scTrustDomain, now, now+3600, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthToken},
		Authentication: security.SecurityRequired,
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityRequired,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Token:          tok,
		TrustDomain:    scTrustDomain,
		IssuerKeys:     []string{"POOL"},
		PeerName:       addr,
	}
}
