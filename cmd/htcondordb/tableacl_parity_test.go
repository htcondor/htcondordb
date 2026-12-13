package main

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/ha/leaderfollower"
	"github.com/htcondor/htcondordb/server"
)

// parityNode is a daemon with nothing configured, wired as main wires it: table_acls made, the
// session hooks set. Its tables: unowned (rows with a private attribute), mirror (an in-process
// writer's), an archive and a view.
func parityNode(t *testing.T) *aclNode {
	t.Helper()
	n := newACLNode(t, t.TempDir(), true)
	n.svc.SetSessionHook(n.ctl.members.sessionHook)
	cat := n.svc.Catalog()
	for i := 0; i < 3; i++ {
		writeRow(t, n.svc, "unowned", fmt.Sprintf("u%d", i), fmt.Sprintf("Owner = \"alice\"\nN = %d\nClaimId = \"c%d\"", i, i))
	}
	writeRow(t, n.svc, "mirror", "m0", "Owner = \"bob\"")
	n.svc.Owners().Set("schedd-sync", []string{"mirror"})
	a, err := cat.CreateArchiveTable("hist", db.ArchiveConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.AppendOld("Owner = \"alice\"\nN = 1"); err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateView("byowner", db.ViewSpec{BaseTable: "unowned", Groups: []db.ViewGroupCol{{Attr: "Owner"}},
		Metrics: []db.ViewMetric{{Func: db.ViewCount, Arg: "*", Alias: "n"}}, Cardinality: 100}); err != nil {
		t.Fatal(err)
	}
	return n
}

// legacyClient serves n as a connection was served before table ACLs: the level's options and the
// owner gate, no per-table decisions, no catalog tables, no hooks.
func (n *aclNode) legacyClient(t *testing.T, level server.Level, peer server.Peer) *dbrpc.Client {
	t.Helper()
	opts := n.svc.ServeOptionsFor(level, peer)
	opts.TableAccess, opts.Virtual, opts.OnRead = nil, nil, nil
	opts.TableWritable = n.svc.Owners().WriteGate(peer)
	cp, sp := net.Pipe()
	go func() { _ = n.svc.RPC().ServeConnOpts(dbrpc.NewStreamConn(sp), opts) }()
	c := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(dbrpc.ServerSessionAttrs()))
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestACLParityWireNothingConfigured: with nothing configured, what a client sees over the wire at
// each level -- table, view and archive listings, query results, watch events -- is what it saw
// before table ACLs. table_acls, which did not exist then, is listed to DAEMON alone.
func TestACLParityWireNothingConfigured(t *testing.T) {
	n := parityNode(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	without := func(names []string) []string {
		return slices.DeleteFunc(slices.Clone(names), func(s string) bool { return s == server.TableACLsTable })
	}
	for _, level := range []server.Level{server.LevelRead, server.LevelWrite, server.LevelAdministrator, server.LevelDaemon} {
		peer := peerOf(aclBob)
		cur, old := n.sessionClient(t, level, peer), n.legacyClient(t, level, peer)
		for _, list := range []struct {
			name string
			f    func(*dbrpc.Client, context.Context) ([]string, error)
		}{{"Tables", (*dbrpc.Client).Tables}, {"ListViews", (*dbrpc.Client).ListViews}, {"ArchiveTables", (*dbrpc.Client).ArchiveTables}} {
			got, err := list.f(cur, ctx)
			if err != nil {
				t.Fatal(err)
			}
			want, err := list.f(old, ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(without(got), without(want)) {
				t.Errorf("%s %s = %v, before table ACLs %v", level, list.name, got, want)
			}
			if list.name == "Tables" && slices.Contains(got, server.TableACLsTable) != (level == server.LevelDaemon) {
				t.Errorf("%s Tables = %v: table_acls listed %v", level, got, level != server.LevelDaemon)
			}
		}
		for _, table := range []string{"unowned", "mirror", "hist", "byowner"} {
			got, gerr := cur.QueryTable(ctx, table, "true", 0)
			want, werr := old.QueryTable(ctx, table, "true", 0)
			slices.Sort(got)
			slices.Sort(want)
			if (gerr == nil) != (werr == nil) || !slices.Equal(got, want) {
				t.Errorf("%s query %s = %v, %v; before table ACLs %v, %v", level, table, got, gerr, want, werr)
			}
		}

		// The same watch events, private attributes stripped or not as before.
		wc, stopC, err := cur.WatchTable(ctx, "unowned", nil)
		if err != nil {
			t.Fatal(err)
		}
		wo, stopO, err := old.WatchTable(ctx, "unowned", nil)
		if err != nil {
			t.Fatal(err)
		}
		key := "w-" + level.String()
		writeRow(t, n.svc, "unowned", key, "Owner = \"carol\"\nClaimId = \"secret\"")
		next := func(ch <-chan dbrpc.WatchEvent) dbrpc.WatchEvent {
			for {
				select {
				case ev, ok := <-ch:
					if !ok {
						t.Fatalf("%s: watch ended", level)
					}
					if ev.Key == key {
						return ev
					}
				case <-ctx.Done():
					t.Fatalf("%s: no watch event", level)
				}
			}
		}
		if ec, eo := next(wc), next(wo); ec.Kind != eo.Kind || ec.AdText != eo.AdText {
			t.Errorf("%s watch event = %+v, before table ACLs %+v", level, ec, eo)
		}
		stopC()
		stopO()
	}
}

// TestACLParityReplicationNothingConfigured: with nothing configured a follower replicates every
// table the leader holds, row for row, over one session, and enforces only defaults.
func TestACLParityReplicationNothingConfigured(t *testing.T) {
	leader := parityNode(t)
	follower := newACLNode(t, t.TempDir(), false)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go follower.store.run(ctx)
	h := &haRuntime{aclStore: follower.store}
	var dials atomic.Int64
	r, err := leaderfollower.NewReplicator(followerConfig(follower, h, func(context.Context) (*dbrpc.Client, error) {
		dials.Add(1)
		leader.announceFrom(t, h)
		return leader.sessionClient(t, server.LevelDaemon, peerOf(aclDmn)), nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = r.Run(ctx) }()
	same := func(table string) bool {
		ld, _ := leader.svc.Catalog().Table(table)
		fd, ok := follower.svc.Catalog().Table(table)
		if !ok {
			return false
		}
		lk, fk := ld.Keys(), fd.Keys()
		slices.Sort(lk)
		slices.Sort(fk)
		return slices.Equal(lk, fk)
	}
	aclWaitUntil(t, 20*time.Second, "every table replicates", func() bool {
		return same("unowned") && same("mirror") && same(server.TableACLsTable)
	})
	writeRow(t, leader.svc, "unowned", "late", "Owner = \"dave\"")
	aclWaitUntil(t, 20*time.Second, "a later row replicates", func() bool { return same("unowned") })
	if n := dials.Load(); n != 1 {
		t.Errorf("dialled %d times, want 1", n)
	}
	if adopted, problem := follower.svc.ACLs().Adoption(); !adopted {
		t.Errorf("follower did not adopt the leader's table_acls: %s", problem)
	}
	for _, table := range []string{"unowned", "mirror"} {
		if follower.svc.ACLs().Record(table) != nil {
			t.Errorf("a record for %s exists with nothing configured", table)
		}
		if acc := follower.svc.ACLs().AccessFor(server.LevelRead, peerOf(aclBob))(table); !acc.Select || acc.Decrypt {
			t.Errorf("follower READ access to %s = %+v, want the default", table, acc)
		}
	}
}
