package auditsync

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
	"github.com/htcondor/cedar/commands"
	"github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/audit"
)

const auditReader = "reader@pool"

// journalServer is a daemon's audit journal served over AUDIT_READ at DAEMON, as a Go daemon
// serves it, reachable as auditReader through a session the server issued.
type journalServer struct {
	t     *testing.T
	j     *audit.Journal
	addr  string
	cache *security.SessionCache
}

func startJournalServer(t *testing.T) *journalServer {
	t.Helper()
	j, err := audit.Open(audit.Options{
		Path:    filepath.Join(t.TempDir(), "TestdAuditLog"),
		MaxSize: 8 << 10, // rotate every few dozen records
		MaxNum:  20,
		Host:    "claimed.example.org", Subsys: "TESTD", DaemonName: "claimed",
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	js := &journalServer{t: t, j: j, cache: security.NewSessionCache()}
	srv := cedarserver.New(&security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthFS},
		Authentication: security.SecurityOptional,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityOptional,
		Integrity:      security.SecurityOptional,
		SessionCache:   js.cache,
	})
	srv.Authorizer = func(perm, _, user string) bool { return user == auditReader && perm == "DAEMON" }
	rs := audit.NewReadServer(j, 0)
	rs.SetKeepalive(100 * time.Millisecond)
	srv.Handle(commands.AUDIT_READ, rs.Handle, "DAEMON")
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	js.addr = ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.Serve(ctx, ln)
	}()
	t.Cleanup(func() {
		_ = j.Close()
		cancel()
		_ = ln.Close()
		<-served
	})
	return js
}

// sec resumes a session the server attributes to auditReader.
func (js *journalServer) sec() (*security.SecurityConfig, error) {
	minted, err := security.MintClaimSession(js.cache, security.MintClaimOptions{Sinful: "<127.0.0.1:1>", PeerFQU: auditReader})
	if err != nil {
		return nil, err
	}
	cc := security.NewSessionCache()
	sid, err := security.ImportClaimSession(cc, minted.ClaimID(), security.ClaimSessionOptions{PeerFQU: "testd@pool"})
	if err != nil {
		return nil, err
	}
	return &security.SecurityConfig{
		AuthMethods:    []security.AuthMethod{security.AuthToken},
		Authentication: security.SecurityOptional,
		CryptoMethods:  []security.CryptoMethod{security.CryptoAES},
		Encryption:     security.SecurityOptional,
		Integrity:      security.SecurityOptional,
		SessionID:      sid,
		SessionCache:   cc,
	}, nil
}

func (js *journalServer) read(ctx context.Context, addr string, req audit.ReadRequest, cb audit.ReadCallbacks) error {
	sec, err := js.sec()
	if err != nil {
		return err
	}
	return audit.ReadRemote(ctx, addr, sec, req, cb)
}

// record writes n application events and syncs them.
func (js *journalServer) record(n int) {
	js.t.Helper()
	for i := 0; i < n; i++ {
		e := audit.NewAppEvent("test", "alice@pool")
		e.Subject = fmt.Sprintf("job-%d", i)
		e.Details = map[string]any{"Padding": "padding-padding-padding-padding-padding-padding"}
		js.j.RecordApp(context.Background(), e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := js.j.Flush(ctx); err != nil {
		js.t.Fatal(err)
	}
}

// following runs a Service over the source until stop is called.
type following struct {
	svc  *Service
	stop func()
}

func follow(t *testing.T, cat *db.Catalog, cursorDir string, js *journalServer) *following {
	t.Helper()
	svc, err := New(Config{
		Catalog: cat,
		Discovery: &Discovery{Static: []Source{{Name: "testd", Address: js.addr,
			Host: "verified.example.org", Subsys: "TESTD", DaemonName: "testd@verified.example.org"}}},
		Read:             js.read,
		CursorDir:        cursorDir,
		DiscoverInterval: time.Hour,
		StateInterval:    20 * time.Millisecond,
		FlushInterval:    20 * time.Millisecond,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- svc.Run(ctx) }()
	f := &following{svc: svc}
	f.stop = func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	}
	t.Cleanup(func() {
		if ctx.Err() == nil {
			f.stop()
		}
	})
	return f
}

// eventually waits for cond, failing with what describe says when it never holds.
func eventually(t *testing.T, cond func() bool, describe func() string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", describe())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func sourceRowOf(cat *db.Catalog) *classad.ClassAd {
	t, ok := cat.Table(TableSources)
	if !ok {
		return nil
	}
	ad, _ := t.LookupClassAd("testd")
	return ad
}

// caughtUp waits for the source's row to show every record the journal holds applied, lag 0.
func caughtUp(t *testing.T, cat *db.Catalog, js *journalServer) {
	t.Helper()
	head := js.j.Stats().Seq
	eventually(t, func() bool {
		ad := sourceRowOf(cat)
		if ad == nil {
			return false
		}
		applied, _ := ad.EvaluateAttrInt("AppliedSeq")
		lag, _ := ad.EvaluateAttrInt("LagRecords")
		state, _ := ad.EvaluateAttrString("State")
		return applied == head && lag == 0 && state == StateFollowing
	}, func() string { return fmt.Sprintf("head %d; audit_sources row %v", head, sourceRowOf(cat)) })
}

// archiveRows returns the audit table's rows by Seq, record rows only, and counts the check rows.
func archiveRows(t *testing.T, cat *db.Catalog, stream string) (bySeq map[int64]int, checks int, sample *classad.ClassAd) {
	t.Helper()
	a, ok := cat.ArchiveTable(TableAudit)
	if !ok {
		t.Fatal("no audit archive")
	}
	rows, err := a.Query(fmt.Sprintf("StreamId == %s", stringLit(stream)))
	if err != nil {
		t.Fatal(err)
	}
	bySeq = map[int64]int{}
	for ad := range rows {
		typ, _ := ad.EvaluateAttrString(audit.AttrType)
		if typ == TypeChainBreak || typ == TypeGap || typ == TypeStreamChanged {
			checks++
			continue
		}
		seq, _ := ad.EvaluateAttrInt(audit.AttrSeq)
		bySeq[seq]++
		sample = ad
	}
	return bySeq, checks, sample
}

func checkComplete(t *testing.T, cat *db.Catalog, js *journalServer) {
	t.Helper()
	st := js.j.Stats()
	bySeq, checks, sample := archiveRows(t, cat, st.StreamID)
	if checks != 0 {
		t.Errorf("%d check rows from a journal that verifies", checks)
	}
	for seq := int64(1); seq <= st.Seq; seq++ {
		if bySeq[seq] != 1 {
			t.Fatalf("Seq %d stored %d times (journal head %d, %d Seq stored)", seq, bySeq[seq], st.Seq, len(bySeq))
		}
	}
	if int64(len(bySeq)) != st.Seq {
		t.Errorf("%d Seq stored, journal head %d", len(bySeq), st.Seq)
	}
	host, _ := sample.EvaluateAttrString(audit.AttrHost)
	name, _ := sample.EvaluateAttrString(audit.AttrDaemonName)
	if host != "verified.example.org" || name != "testd@verified.example.org" {
		t.Errorf("row identity Host %q DaemonName %q; want the verified identity", host, name)
	}
	if lh, _ := sample.EvaluateAttrString(AttrLineHash); len(lh) != 64 {
		t.Errorf("LineHash %q", lh)
	}
}

// TestFollowJournal follows a real journal over AUDIT_READ: rows arrive, across rotations; a
// restart resumes from the cursor without duplicates; a lost cursor replays without duplicates;
// lag reaches 0 each time.
func TestFollowJournal(t *testing.T) {
	js := startJournalServer(t)
	cat, err := db.OpenCatalog(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cat.Close() })
	cursorDir := t.TempDir()

	js.record(20)
	f := follow(t, cat, cursorDir, js)
	caughtUp(t, cat, js)

	// Live records, forcing rotations.
	startRot := js.j.Stats().RotationSeq
	for js.j.Stats().RotationSeq < startRot+2 {
		js.record(10)
	}
	caughtUp(t, cat, js)
	checkComplete(t, cat, js)
	if rot, _ := sourceRowOf(cat).EvaluateAttrInt("RotationSeq"); rot < startRot+2 {
		t.Errorf("audit_sources RotationSeq %d, journal rotated to %d", rot, js.j.Stats().RotationSeq)
	}
	if breaks, _ := sourceRowOf(cat).EvaluateAttrInt("ChainBreaks"); breaks != 0 {
		t.Errorf("ChainBreaks %d", breaks)
	}

	// Restart: records written while stopped arrive once.
	f.stop()
	js.record(15)
	f = follow(t, cat, cursorDir, js)
	caughtUp(t, cat, js)
	checkComplete(t, cat, js)

	// A lost cursor replays the whole journal; the archive skips what it holds.
	f.stop()
	ents, err := os.ReadDir(cursorDir)
	if err != nil || len(ents) == 0 {
		t.Fatalf("cursor dir: %v, %d entries", err, len(ents))
	}
	for _, e := range ents {
		if err := os.Remove(filepath.Join(cursorDir, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
	js.record(5)
	follow(t, cat, cursorDir, js)
	caughtUp(t, cat, js)
	checkComplete(t, cat, js)
}
