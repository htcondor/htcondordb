package main

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/htcondor/htcondordb/auditsync"
)

func TestResolveAuditSettings(t *testing.T) {
	s, bad, err := resolveAuditSettings(mkSyncCfg(t, "COLLECTOR_HOST = cm.example.org\n"))
	if err != nil || s.enabled || len(bad) != 0 {
		t.Fatalf("unset: %+v %v %v", s, bad, err)
	}

	s, bad, err = resolveAuditSettings(mkSyncCfg(t, `
HTCONDORDB_AUDIT_COLLECT = true
COLLECTOR_HOST = cm.example.org
HTCONDORDB_DIR = /var/lib/db
HTCONDORDB_AUDIT_SOURCES = ap9, cm2
HTCONDORDB_AUDIT_SOURCE_AP9_ADDRESS = <10.0.0.9:9618>
HTCONDORDB_AUDIT_SOURCE_AP9_SUBSYS = schedd
HTCONDORDB_AUDIT_SOURCE_AP9_DAEMON_NAME = ap9.example.org
HTCONDORDB_AUDIT_SOURCE_CM2_ADDRESS = <10.0.0.2:9618>
HTCONDORDB_AUDIT_SOURCE_CM2_HOST = cm2.example.org
HTCONDORDB_ARCHIVE_MAX_BYTES = 2 GB
HTCONDORDB_AUDIT_MAX_AGE = 90d
HTCONDORDB_AUDIT_STATE_INTERVAL = bogus
`))
	if err != nil {
		t.Fatal(err)
	}
	if !s.enabled || s.constraint != auditsync.DefaultConstraint || s.pool != "cm.example.org" {
		t.Errorf("discovery: enabled %t constraint %q pool %q", s.enabled, s.constraint, s.pool)
	}
	want := []auditsync.Source{
		{Name: "ap9", Address: "<10.0.0.9:9618>", Host: "10.0.0.9", Subsys: "SCHEDD", DaemonName: "ap9.example.org", Static: true},
		{Name: "cm2", Address: "<10.0.0.2:9618>", Host: "cm2.example.org", DaemonName: "cm2", Static: true},
	}
	if !slices.Equal(s.static, want) {
		t.Errorf("static sources %+v, want %+v", s.static, want)
	}
	if s.archive.MaxBytes != 2_000_000_000 || s.archive.MaxAge != 90*86400 {
		t.Errorf("retention %+v", s.archive)
	}
	if len(bad) != 1 || !strings.HasPrefix(bad[0], "HTCONDORDB_AUDIT_STATE_INTERVAL") || s.stateInterval != auditsync.DefaultStateInterval {
		t.Errorf("bad %v, state interval %v", bad, s.stateInterval)
	}

	// Static only: discovery off by "false", or by having no collector.
	for _, body := range []string{
		"HTCONDORDB_AUDIT_SOURCES_CONSTRAINT = false\nCOLLECTOR_HOST = cm.example.org\n",
		"",
	} {
		s, _, err = resolveAuditSettings(mkSyncCfg(t, "HTCONDORDB_AUDIT_COLLECT = true\nHTCONDORDB_AUDIT_SOURCES = a\nHTCONDORDB_AUDIT_SOURCE_A_ADDRESS = <10.0.0.1:1>\n"+body))
		if err != nil || s.constraint != "" || len(s.static) != 1 {
			t.Errorf("static only (%q): constraint %q, %d static, %v", body, s.constraint, len(s.static), err)
		}
	}

	for _, body := range []string{
		"HTCONDORDB_AUDIT_COLLECT = true\n", // nothing to collect
		"HTCONDORDB_AUDIT_COLLECT = true\nHTCONDORDB_AUDIT_SOURCES_CONSTRAINT = Name == \"x\"\n", // a constraint and no collector
		"HTCONDORDB_AUDIT_COLLECT = true\nCOLLECTOR_HOST = cm\nHTCONDORDB_AUDIT_SOURCES = a\n",   // no address
	} {
		if _, _, err := resolveAuditSettings(mkSyncCfg(t, body)); err == nil {
			t.Errorf("accepted %q", body)
		}
	}
}

// TestAuditOwnershipFollowsReconfig: audit and audit_sources are owned exactly while collection is
// on, and released when it is turned off or stopped.
func TestAuditOwnershipFollowsReconfig(t *testing.T) {
	svc := newOwnerTestService(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newAuditManager(ctx, svc.Catalog(), svc.Owners(), slog.Default())
	defer m.Stop()
	on := "HTCONDORDB_AUDIT_COLLECT = true\nHTCONDORDB_DIR = " + t.TempDir() + "\n" +
		"HTCONDORDB_AUDIT_SOURCES = a\nHTCONDORDB_AUDIT_SOURCE_A_ADDRESS = <127.0.0.1:1>\n"
	if err := m.apply(mkSyncCfg(t, on)); err != nil {
		t.Fatal(err)
	}
	if got := ownedSet(svc.Owners(), auditsync.Tables()...); !slices.Equal(got, auditsync.Tables()) {
		t.Errorf("owned %v while collecting", got)
	}
	if o := svc.Owners().Owners(auditsync.TableAudit); !slices.Equal(o, []string{ownerAudit}) {
		t.Errorf("audit owners %v", o)
	}
	if err := m.apply(mkSyncCfg(t, "")); err != nil {
		t.Fatal(err)
	}
	if got := ownedSet(svc.Owners(), auditsync.Tables()...); len(got) != 0 {
		t.Errorf("owned %v after collection was turned off", got)
	}
	if err := m.apply(mkSyncCfg(t, on)); err != nil {
		t.Fatal(err)
	}
	m.Stop()
	if got := ownedSet(svc.Owners(), auditsync.Tables()...); len(got) != 0 {
		t.Errorf("owned %v after Stop", got)
	}
}
