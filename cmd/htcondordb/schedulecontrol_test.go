package main

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/cedar/message"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/cedar/stream"

	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/repl"
	"github.com/htcondor/htcondordb/schedule"
	"github.com/htcondor/htcondordb/server"
)

// Creating a schedule is a standing job the daemon runs with its own authority, so who reaches
// the command is asked over a real CEDAR handshake, as the user-function tests ask it.

const (
	scTrustDomain = "schedule.test"
	scServerAddr  = "<127.0.0.1:9618>"
	scIdentity    = "admin@" + scTrustDomain
)

type scHarness struct {
	t      *testing.T
	keyDir string
	srv    *cedarserver.Server
	sched  *schedule.Scheduler
}

func newSCHarness(t *testing.T, granted ...string) *scHarness {
	t.Helper()
	keyDir := t.TempDir()
	key := []byte("schedule_control_test_pool_key!!")
	if err := os.WriteFile(filepath.Join(keyDir, "POOL"), key, 0o600); err != nil {
		t.Fatal(err)
	}
	cat, err := db.OpenCatalog("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	if _, err := cat.CreateTable("jobs"); err != nil {
		t.Fatal(err)
	}
	daily, err := cat.CreateTable("daily")
	if err != nil {
		t.Fatal(err)
	}
	if err := daily.SetPrimaryKey([]string{"Owner"}); err != nil {
		t.Fatal(err)
	}
	sched := schedule.New(schedule.Config{
		Catalog: cat,
		Run:     func(context.Context, schedule.Definition, *repl.Statement) (int, error) { return 0, nil },
	})
	t.Cleanup(sched.Close)

	srv := cedarserver.New(&security.SecurityConfig{
		AuthMethods:             []security.AuthMethod{security.AuthToken},
		Authentication:          security.SecurityRequired,
		Encryption:              security.SecurityRequired,
		Integrity:               security.SecurityRequired,
		CryptoMethods:           []security.CryptoMethod{security.CryptoAES},
		TrustDomain:             scTrustDomain,
		TokenPoolSigningKeyFile: filepath.Join(keyDir, "POOL"),
		TokenSigningKeyDir:      keyDir,
	})
	srv.Authorizer = func(perm, _, user string) bool {
		return user == scIdentity && slices.Contains(granted, perm)
	}
	registerScheduleControl(srv, &scheduleController{sched: sched})
	return &scHarness{t: t, keyDir: keyDir, srv: srv, sched: sched}
}

func (h *scHarness) exchange(req *classad.ClassAd) (*classad.ClassAd, error) {
	h.t.Helper()
	now := time.Now().Unix()
	tok, err := security.GenerateJWT(h.keyDir, "POOL", scIdentity, scTrustDomain, now, now+3600, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	serverConn, clientConn := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.srv.ServeConn(ctx, serverConn) }()
	defer func() {
		_ = clientConn.Close()
		<-done
	}()
	st := stream.NewStream(clientConn)
	st.SetPeerAddr(scServerAddr)
	cfg := &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthToken},
		Authentication: security.SecurityRequired,
		Encryption:     security.SecurityRequired,
		Integrity:      security.SecurityRequired,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Token:          tok,
		TrustDomain:    scTrustDomain,
		IssuerKeys:     []string{"POOL"},
		Command:        command.DBScheduleControl,
		PeerName:       scServerAddr,
	}
	if _, err := security.NewAuthenticator(cfg, st).ClientHandshake(ctx); err != nil {
		return nil, err
	}
	out := message.NewMessageForStream(st)
	if err := out.PutClassAd(ctx, req); err != nil {
		return nil, err
	}
	if err := out.FinishMessage(ctx); err != nil {
		return nil, err
	}
	return message.NewMessageFromStream(st).GetClassAd(ctx)
}

func createRequest(name string) *classad.ClassAd {
	req := classad.New()
	req.InsertAttrString("Action", "create")
	req.InsertAttrString("Name", name)
	req.InsertAttrString("Every", "1h")
	req.InsertAttrString("Statement", "INSERT INTO daily SELECT Owner, COUNT(*) AS Jobs FROM jobs GROUP BY Owner")
	return req
}

// READ, WRITE and DAEMON alone are refused: creating a schedule is the administrator's act.
func TestScheduleControlRefusesNonAdministrators(t *testing.T) {
	for _, level := range []string{"WRITE", "DAEMON"} {
		t.Run(level, func(t *testing.T) {
			h := newSCHarness(t, "READ", level)
			if _, err := h.exchange(createRequest("refused")); err == nil {
				t.Fatalf("a %s-authorized peer created a schedule", level)
			}
			if n := len(h.sched.Snapshots()); n != 0 {
				t.Fatalf("a %s-authorized peer left %d schedules", level, n)
			}
		})
	}
}

func TestScheduleControlAdmitsAdministrator(t *testing.T) {
	h := newSCHarness(t, "READ", "WRITE", "ADMINISTRATOR")
	resp, err := h.exchange(createRequest("hourly"))
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		msg, _ := resp.EvaluateAttrString("Error")
		t.Fatalf("create: %s", msg)
	}
	snaps := h.sched.Snapshots()
	if len(snaps) != 1 || snaps[0].CreatedBy != scIdentity || snaps[0].Target != "daily" {
		t.Fatalf("stored: %+v", snaps)
	}

	// A refusal comes back as Ok=false with the reason, not as a dropped connection.
	resp, err = h.exchange(createRequest("hourly"))
	if err != nil {
		t.Fatal(err)
	}
	if ok, _ := resp.EvaluateAttrBool("Ok"); ok {
		t.Fatal("a duplicate name was accepted")
	}
	if msg, _ := resp.EvaluateAttrString("Error"); !strings.Contains(msg, "already exists") {
		t.Fatalf("duplicate refusal: %q", msg)
	}

	drop := classad.New()
	drop.InsertAttrString("Action", "drop")
	drop.InsertAttrString("Name", "hourly")
	if resp, err = h.exchange(drop); err != nil {
		t.Fatal(err)
	}
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		t.Fatal("drop refused")
	}
	if n := len(h.sched.Snapshots()); n != 0 {
		t.Fatalf("%d schedules after drop", n)
	}
}

// A row in the schedules table is a statement the daemon runs with its own authority, so no
// session writes the table, DAEMON included.
func TestScheduleTableIsOwnedByTheDaemon(t *testing.T) {
	owners := server.NewTableOwners()
	if err := claimScheduleTable(owners); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{repl.ScheduleTable, strings.ToUpper(repl.ScheduleTable), schedule.MetaTable} {
		if owners.Writable(name, "") {
			t.Errorf("%s is writable by a remote session", name)
		}
	}
}

// Schedules run where writes are accepted and replicate: standalone, and the leader in
// leader-follower. Never in consistent mode, where they would not reach the other nodes.
func TestSchedulesRunWhereWritesAreAccepted(t *testing.T) {
	cases := []struct {
		h    *haRuntime
		want bool
	}{
		{&haRuntime{mode: modeStandalone}, true},
		{&haRuntime{mode: modeLeaderFollower, role: "leader"}, true},
		{&haRuntime{mode: modeLeaderFollower, role: "follower", forceReadOnly: true}, false},
		{&haRuntime{mode: modeConsistent}, false},
	}
	for _, c := range cases {
		if got := c.h.runsSchedules(); got != c.want {
			t.Errorf("%s/%s: runsSchedules = %v, want %v", c.h.mode, c.h.role, got, c.want)
		}
	}
}

// In consistent mode CREATE SCHEDULE is refused, saying why, rather than accepted and never run.
func TestConsistentModeRefusesSchedules(t *testing.T) {
	cat, err := db.OpenCatalog("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	h := &haRuntime{mode: modeConsistent}
	sched := schedule.New(schedule.Config{Catalog: cat, Active: func() bool { return true },
		Run: func(context.Context, schedule.Definition, *repl.Statement) (int, error) { return 0, nil }})
	t.Cleanup(sched.Close)
	h.restrictSchedules(sched)
	_, err = sched.Create(schedule.Request{Name: "x", EveryText: "1h",
		Statement: "INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a"}, "admin")
	if err == nil || !strings.Contains(err.Error(), "consistent HA mode") {
		t.Fatalf("CREATE SCHEDULE in consistent mode: %v", err)
	}
}

// The scheduler's leadership check reads nothing the HA start-up writes: in consistent mode
// startConsistent assigns h.coord while the scheduler may already be asking. Run with -race.
func TestRunsSchedulesDoesNotReadCoordinator(t *testing.T) {
	h := &haRuntime{mode: modeConsistent}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			_ = h.runsSchedules()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			h.coord = nil // stands in for startConsistent's assignment
		}
	}()
	wg.Wait()
}

// The daemon's runner, end to end: the run goes through the service's own dbrpc server at the
// options the daemon builds, writes the roll-up, and reads without private attributes.
func TestDaemonSchedulerRunsThroughTheService(t *testing.T) {
	svc, err := server.New(server.Config{
		Dir:            t.TempDir(),
		Authorize:      func(string, string, string) bool { return true },
		PoolKeys:       []db.KEK{{ID: "POOL", Material: []byte("schedule-control-test-key-material")}},
		EncryptedAttrs: []string{"Secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	cat := svc.Catalog()
	jobs, err := cat.CreateTable("jobs")
	if err != nil {
		t.Fatal(err)
	}
	for i, owner := range []string{"alice", "alice", "bob"} {
		a := classad.New()
		a.InsertAttrString("Owner", owner)
		a.InsertAttrString("Secret", "s3cr3t")
		tx := jobs.Begin()
		tx.NewClassAd(string(rune('a'+i)), a)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	daily, err := cat.CreateTable("daily")
	if err != nil {
		t.Fatal(err)
	}
	if err := daily.SetPrimaryKey([]string{"Owner"}); err != nil {
		t.Fatal(err)
	}
	sched := newScheduler(svc, nil, func() bool { return true }, nil)
	t.Cleanup(sched.Close)
	if _, err := sched.Create(schedule.Request{Name: "by_owner", EveryText: "1h",
		Statement: "INSERT INTO daily SELECT Owner, COUNT(*) AS Jobs, COUNT(Secret) AS Secrets FROM jobs GROUP BY Owner"},
		scIdentity); err != nil {
		t.Fatal(err)
	}
	sched.Tick(time.Now())
	sched.Wait()
	s := sched.Snapshots()[0]
	if s.LastError != "" || s.LastRows != 2 {
		t.Fatalf("run: %+v", s.Status)
	}
	for _, k := range daily.Keys() {
		a, ok := daily.LookupClassAd(k)
		if !ok || db.IsSystemKey(k) {
			continue
		}
		owner, _ := a.EvaluateAttrString("Owner")
		jobs, _ := a.EvaluateAttrInt("Jobs")
		secrets, _ := a.EvaluateAttrInt("Secrets")
		if (owner == "alice" && jobs != 2) || (owner == "bob" && jobs != 1) {
			t.Errorf("%s: %d jobs", owner, jobs)
		}
		if secrets != 0 {
			t.Errorf("%s: the run counted %d private values; it must read without them", owner, secrets)
		}
	}
}

// A schedules table the daemon cannot own disables schedules rather than stopping the daemon:
// another writer holding the name, or a pre-existing table of rows the scheduler did not write
// (left unclaimed, so its users keep writing it).
func TestScheduleTableConflictDisablesSchedules(t *testing.T) {
	newSched := func(t *testing.T) (*schedule.Scheduler, *db.Catalog) {
		cat, err := db.OpenCatalog("")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cat.Close() })
		s := schedule.New(schedule.Config{Catalog: cat,
			Run: func(context.Context, schedule.Definition, *repl.Statement) (int, error) { return 0, nil }})
		t.Cleanup(s.Close)
		return s, cat
	}
	t.Run("held by another writer", func(t *testing.T) {
		sched, _ := newSched(t)
		owners := server.NewTableOwners()
		if err := owners.Claim("replication", []string{repl.ScheduleTable}); err != nil {
			t.Fatal(err)
		}
		adoptSchedules(sched, owners)
		if _, err := sched.Create(schedule.Request{Name: "x", EveryText: "1h", Statement: "INSERT INTO t SELECT a, COUNT(*) AS n FROM u GROUP BY a"}, "a"); err == nil || !strings.Contains(err.Error(), "disabled") {
			t.Fatalf("CREATE with the table held elsewhere: %v", err)
		}
	})
	t.Run("pre-existing user table", func(t *testing.T) {
		sched, cat := newSched(t)
		tbl, err := cat.CreateTable(repl.ScheduleTable)
		if err != nil {
			t.Fatal(err)
		}
		a := classad.New()
		a.InsertAttrString("Meeting", "standup")
		tx := tbl.Begin()
		tx.NewClassAd("m1", a)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		owners := server.NewTableOwners()
		adoptSchedules(sched, owners)
		if owners.Owned(repl.ScheduleTable) {
			t.Error("the daemon claimed a table of someone else's rows")
		}
		// The record of which schedules table the scheduler created is owned from start-up
		// whatever happens, so no client can write it and have its own table adopted.
		if owners.Writable(schedule.MetaTable, "") {
			t.Errorf("%s is writable while the schedules table is someone else's", schedule.MetaTable)
		}
		if _, err := sched.Drop("x"); err == nil || !strings.Contains(err.Error(), "drop or rename") {
			t.Fatalf("DROP on a foreign table: %v", err)
		}
	})
}

// Runs are served at WRITE: an INSERT ... SELECT needs no more, and a schedule must not carry
// the ADMINISTRATOR or DAEMON surface or see private attributes.
func TestSchedulesRunAtWriteLevel(t *testing.T) {
	svc, err := server.New(server.Config{Dir: t.TempDir(), Authorize: func(string, string, string) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	opts := scheduleServeOptions(svc)
	if opts.Privileged || opts.Administrator || opts.IncludePrivate || opts.ReadOnly {
		t.Fatalf("runs are served with %+v; want WRITE: not privileged, not administrator, no private "+
			"attributes, writable", opts)
	}
	if opts.TableWritable == nil || !opts.TableWritable("daily") {
		t.Fatal("runs are not served with the owner gate")
	}
	owners := svc.Owners()
	if err := owners.Claim("test", []string{"mirror"}); err != nil {
		t.Fatal(err)
	}
	if opts.TableWritable("mirror") {
		t.Fatal("a run could write a table an in-process writer owns")
	}
}

// The metrics adapter counts unusable rows by class, reporting every class so an alert has a
// series to watch before anything breaks.
func TestScheduleMetricsCountUnusableRows(t *testing.T) {
	cat, err := db.OpenCatalog("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	trust := schedule.NewTrustStore(t.TempDir())
	if err := trust.Set("fedcba9876543210fedcba9876543210"); err != nil {
		t.Fatal(err)
	}
	sched := schedule.New(schedule.Config{Catalog: cat, Trust: trust,
		Run: func(context.Context, schedule.Definition, *repl.Statement) (int, error) { return 0, nil }})
	t.Cleanup(sched.Close)
	adoptSchedules(sched, server.NewTableOwners())
	tbl, err := cat.CreateTable(repl.ScheduleTable)
	if err != nil {
		t.Fatal(err)
	}
	for key, stmt := range map[string]string{"a": "DELETE FROM jobs", "b": "UPDATE jobs SET x = 1"} {
		a := classad.New()
		a.InsertAttr(schedule.AttrFormat, 1)
		a.InsertAttrString(schedule.AttrName, key)
		a.InsertAttr(schedule.AttrEvery, 3600)
		a.InsertAttrString(schedule.AttrStatement, stmt)
		tx := tbl.Begin()
		tx.NewClassAd(key, a)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := cat.CreateTable(schedule.MetaTable)
	if err != nil {
		t.Fatal(err)
	}
	rec := classad.New()
	rec.InsertAttrString(schedule.AttrToken, "fedcba9876543210fedcba9876543210")
	tx := meta.Begin()
	tx.NewClassAd("schedules", rec)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	got := scheduleMetrics(sched)().Unusable
	if got[schedule.UnusableStatement] != 2 {
		t.Fatalf("unusable by class: %v, want statement=2", got)
	}
	for _, class := range schedule.UnusableClasses() {
		if _, ok := got[class]; !ok {
			t.Errorf("class %s is not reported", class)
		}
	}
}

// After an upgrade from v0.33/v0.34 the schedules table is held, not run: claimed so no session
// can change it, and reported on /metrics. ADOPT SCHEDULES over the control command takes it.
func TestUpgradedSchedulesAreHeldAndAdoptable(t *testing.T) {
	cat, err := db.OpenCatalog("")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	tbl, err := cat.CreateTable(repl.ScheduleTable)
	if err != nil {
		t.Fatal(err)
	}
	a := classad.New()
	a.InsertAttr(schedule.AttrFormat, 1)
	a.InsertAttrString(schedule.AttrName, "daily")
	a.InsertAttr(schedule.AttrEvery, 3600)
	a.InsertAttrString(schedule.AttrStatement, "INSERT INTO d SELECT Owner, COUNT(*) AS n FROM jobs GROUP BY Owner")
	tx := tbl.Begin()
	tx.NewClassAd("daily", a)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	meta, err := cat.CreateTable(schedule.MetaTable)
	if err != nil {
		t.Fatal(err)
	}
	m := classad.New()
	m.InsertAttr(schedule.AttrFormat, 1)
	m.InsertAttrString("Table", repl.ScheduleTable)
	tx = meta.Begin()
	tx.NewClassAd("schedules", m)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	owners := server.NewTableOwners()
	sched := schedule.New(schedule.Config{Catalog: cat, Trust: schedule.NewTrustStore(t.TempDir()),
		Claim: func() error { return claimScheduleTable(owners) },
		Run:   func(context.Context, schedule.Definition, *repl.Statement) (int, error) { return 0, nil }})
	t.Cleanup(sched.Close)
	adoptSchedules(sched, owners)
	if owners.Writable(repl.ScheduleTable, "") {
		t.Error("the held schedules table is writable by sessions")
	}
	st := scheduleMetrics(sched)()
	if st.NotAdopted[schedule.NotAdoptedNoToken] != 1 {
		t.Errorf("not_adopted = %v, want no_token=1", st.NotAdopted)
	}

	sc := &scheduleController{sched: sched}
	req := classad.New()
	req.InsertAttrString("Action", "adopt")
	resp := sc.handle(req, scIdentity)
	if ok, _ := resp.EvaluateAttrBool("Ok"); !ok {
		msg, _ := resp.EvaluateAttrString("Error")
		t.Fatalf("adopt: %s", msg)
	}
	if got := scheduleMetrics(sched)(); got.NotAdopted[schedule.NotAdoptedNoToken] != 0 || len(got.Schedules) != 1 {
		t.Fatalf("after adopt: not_adopted=%v schedules=%d", got.NotAdopted, len(got.Schedules))
	}
}
