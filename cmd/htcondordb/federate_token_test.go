package main

import (
	"strings"
	"testing"

	"github.com/htcondor/cedar/security"
	"github.com/htcondor/golang-htcondor/config"
)

func TestOnlyToken(t *testing.T) {
	sec := &security.SecurityConfig{TokenDir: "/etc/condor/tokens.d", TokenFile: "/other"}
	onlyToken(sec, "")
	if sec.TokenDir != "/etc/condor/tokens.d" || sec.TokenFile != "/other" {
		t.Fatalf("empty token file changed the config: dir=%q file=%q", sec.TokenDir, sec.TokenFile)
	}
	onlyToken(sec, "/etc/htcondordb/federate/hub.token")
	if sec.TokenFile != "/etc/htcondordb/federate/hub.token" {
		t.Fatalf("TokenFile = %q", sec.TokenFile)
	}
	if sec.TokenDir != "" {
		t.Fatalf("TokenDir = %q; the federation token must be the only one offered", sec.TokenDir)
	}
}

func TestFederateTokenFile(t *testing.T) {
	if got := federateTokenFile(nil); got != "" {
		t.Fatalf("nil config: %q", got)
	}
	cfg, err := config.NewFromReaderWithOptions(strings.NewReader("HTCONDORDB_FEDERATE_TOKEN_FILE =   /etc/htcondordb/federate/hub.token  \n"), config.ConfigOptions{Subsystem: "HTCONDORDB"})
	if err != nil {
		t.Fatal(err)
	}
	if got := federateTokenFile(cfg); got != "/etc/htcondordb/federate/hub.token" {
		t.Fatalf("got %q", got)
	}
	empty, err := config.NewFromReaderWithOptions(strings.NewReader(""), config.ConfigOptions{Subsystem: "HTCONDORDB"})
	if err != nil {
		t.Fatal(err)
	}
	if got := federateTokenFile(empty); got != "" {
		t.Fatalf("unset: %q", got)
	}
}
