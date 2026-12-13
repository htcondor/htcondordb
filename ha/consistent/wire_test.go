package consistent

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/collections/wire"
	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
	"github.com/htcondor/cedar/stream"
)

// multiLine is a value old-ClassAd text cannot hold: its parser ends the attribute at the newline.
const multiLine = "Transfer input files failure:\nplugin exited 1"

func multiLineAd(t *testing.T) *classad.ClassAd {
	t.Helper()
	ad := classad.New()
	ad.InsertAttrString("Owner", "alice")
	ad.InsertAttrString("HoldReason", multiLine)
	return ad
}

// A NewClassAd op carrying a wire record survives the raft log's JSON encoding, and the FSM
// applies the record rather than the text beside it.
func TestFSMAppliesWireRecord(t *testing.T) {
	ad := multiLineAd(t)
	rec := wire.EncodeInline(nil, ad.AST())
	data, err := NewBatch().NewClassAdWireIn("ads", "1.0", ad.MarshalOld(), rec).Encode()
	if err != nil {
		t.Fatal(err)
	}
	b, err := DecodeBatch(data)
	if err != nil {
		t.Fatal(err)
	}
	cat := newCat(t)
	defer func() { _ = cat.Close() }()
	if err := NewFSM(cat, "ads").applyBatch(b, 0); err != nil {
		t.Fatal(err)
	}
	got, ok := tbl(t, cat, "ads").LookupClassAd("1.0")
	if !ok {
		t.Fatal("the wire-form ad was not applied")
	}
	if s, _ := got.EvaluateAttrString("HoldReason"); s != multiLine {
		t.Fatalf("HoldReason = %q, want %q", s, multiLine)
	}
}

// A log entry written before Op.Wire existed has no "w" and applies from its text, as before.
func TestFSMAppliesTextEntryWithoutWire(t *testing.T) {
	b, err := DecodeBatch([]byte(`{"ops":[{"k":0,"t":"ads","key":"1.0","v":"Owner = \"alice\"\n"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cat := newCat(t)
	defer func() { _ = cat.Close() }()
	if err := NewFSM(cat, "ads").applyBatch(b, 0); err != nil {
		t.Fatal(err)
	}
	got, ok := tbl(t, cat, "ads").LookupClassAd("1.0")
	if !ok {
		t.Fatal("the text entry was not applied")
	}
	if s, _ := got.EvaluateAttrString("Owner"); s != "alice" {
		t.Fatalf("Owner = %q", s)
	}
}

// singleNode starts a one-node raft cluster over cat and a dbrpc server routing writes through it,
// with the propose hook installed as the daemon installs it. It returns a client told what the
// server advertises, as a CEDAR client is.
func singleNode(t *testing.T, cat *db.Catalog, textOnly bool) *dbrpc.Client {
	t.Helper()
	noDial := func(context.Context, string, time.Duration) (*stream.Stream, error) {
		return nil, errors.New("single-node")
	}
	c, err := NewCoordinator(CoordinatorConfig{
		NodeID: "n1", Advertise: "127.0.0.1:1", Catalog: cat, Dial: noDial,
		DataDir: t.TempDir(), Bootstrap: true, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	srv := dbrpc.NewServerCatalog(cat)
	InstallProposeHook(srv, c, textOnly)
	cconn, sconn := net.Pipe()
	go func() { _ = srv.ServeConn(dbrpc.NewStreamConn(sconn)) }()
	client := dbrpc.NewClient(dbrpc.NewStreamConn(cconn), dbrpc.WithPeerSessionAttrs(srv.SessionAttrs()))
	t.Cleanup(func() { _ = client.Close(); srv.Close() })
	return client
}

// A wire-form NewClassAd goes through raft as its wire record and lands exactly.
func TestClientWireWriteThroughRaft(t *testing.T) {
	cat := newCat(t)
	defer func() { _ = cat.Close() }()
	if _, err := cat.CreateTable("ads"); err != nil {
		t.Fatal(err)
	}
	client := singleNode(t, cat, false)
	if got := client.Supports(dbrpc.FeatWireWrites); got != dbrpc.SupportYes {
		t.Fatalf("Supports(FeatWireWrites) = %v, want yes", got)
	}
	ctx := context.Background()
	tx, err := client.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.NewClassAdWire(ctx, "1.0", multiLineAd(t)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	got, ok := tbl(t, cat, "ads").LookupClassAd("1.0")
	if !ok {
		t.Fatal("the wire-form write did not reach the catalog through raft")
	}
	if s, _ := got.EvaluateAttrString("HoldReason"); s != multiLine {
		t.Fatalf("HoldReason = %q, want %q", s, multiLine)
	}
}

// Installed text-only, the server neither advertises nor accepts a wire-form NewClassAd, so none
// is acknowledged and then replicated as text.
func TestTextOnlyHookRefusesWireWrites(t *testing.T) {
	cat := newCat(t)
	defer func() { _ = cat.Close() }()
	if _, err := cat.CreateTable("ads"); err != nil {
		t.Fatal(err)
	}
	client := singleNode(t, cat, true)
	if got := client.Supports(dbrpc.FeatWireWrites); got != dbrpc.SupportNo {
		t.Fatalf("Supports(FeatWireWrites) = %v, want no", got)
	}
	ctx := context.Background()
	tx, err := client.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Abort(ctx) }()
	if err := tx.NewClassAdWire(ctx, "1.0", multiLineAd(t)); !errors.Is(err, dbrpc.ErrWireWritesUnsupported) {
		t.Fatalf("NewClassAdWire = %v, want ErrWireWritesUnsupported", err)
	}
	// Text writes still go through.
	if err := tx.NewClassAd(ctx, "2.0", `Owner = "bob"`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := tbl(t, cat, "ads").LookupClassAd("2.0"); !ok {
		t.Fatal("the text write did not reach the catalog")
	}
}

// A DBControl apply batch carries ads as text only: one carrying a wire record is refused whole,
// since nothing on that path checks the record.
func TestControlApplyRefusesWireRecord(t *testing.T) {
	cat := newCat(t)
	defer func() { _ = cat.Close() }()
	noDial := func(context.Context, string, time.Duration) (*stream.Stream, error) {
		return nil, errors.New("no peers")
	}
	c, err := NewCoordinator(CoordinatorConfig{
		NodeID: "n1", Advertise: "127.0.0.1:1", Catalog: cat, Dial: noDial,
		DataDir: t.TempDir(), Bootstrap: true, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.WaitForLeader(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	ad := multiLineAd(t)
	req, err := BuildApplyRequest(NewBatch().
		NewClassAdIn("ads", "2.0", `Owner = "bob"`).
		NewClassAdWireIn("ads", "1.0", ad.MarshalOld(), wire.EncodeInline(nil, ad.AST())))
	if err != nil {
		t.Fatal(err)
	}
	resp := c.HandleControl(req)
	if ok, _ := resp.EvaluateAttr(AttrResult).BoolValue(); ok {
		t.Fatal("apply of a batch carrying a wire record succeeded")
	}
	if d, ok := cat.Table("ads"); ok {
		if _, found := d.LookupClassAd("2.0"); found {
			t.Fatal("part of the refused batch was applied")
		}
	}
}
