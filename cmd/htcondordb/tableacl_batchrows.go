package main

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"

	"github.com/htcondor/htcondordb/ha/consistent"
	"github.com/htcondor/htcondordb/server"
)

// batchRowsTimeout and batchRowsPerOp bound checkBatchRows, which only talks to this process: they
// are there so a fault cannot hold the connection for good, and allow far more than a write takes.
const (
	batchRowsTimeout = 30 * time.Second
	batchRowsPerOp   = 5 * time.Millisecond
)

// judgingCatalog is the daemon's catalog with an empty table in place of each one a batch writes
// that does not exist yet. Applying the batch creates it, and until then no row of it is stored.
type judgingCatalog struct {
	*db.Catalog
	missing map[string]*db.DB
}

func (c *judgingCatalog) Table(name string) (*db.DB, bool) {
	if d, ok := c.Catalog.Table(name); ok {
		return d, true
	}
	d, ok := c.missing[name]
	return d, ok
}

// checkBatchRows judges b's writes to the tables subject names by their row-level security.
//
// The policies are dbrpc's to apply, so the writes are put through a dbrpc session with this
// client's own options and committed there, and the answer is the one the client would get writing
// over dbrpc. Nothing is written: a server with a propose hook hands a commit it has admitted to the
// hook instead of the store, and this one's discards it. That server must not be closed -- closing it
// stops the maintenance of the daemon's catalog, which it shares -- and holds nothing once its
// connection ends.
//
// As with the privileges, a row another writer changes between this check and the batch's apply is
// judged as it was here.
func checkBatchRows(svc *server.Service, level server.Level, peer server.Peer, b *consistent.Batch, subject func(table string) bool) error {
	var tables []string
	ops := map[string][]consistent.Op{}
	for _, op := range b.Ops {
		table := op.Table
		if table == "" {
			table = dbrpc.DefaultTable
		}
		if _, seen := ops[table]; !seen {
			if !subject(table) {
				continue
			}
			tables = append(tables, table)
		}
		ops[table] = append(ops[table], op)
	}
	if len(tables) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), batchRowsTimeout+time.Duration(len(b.Ops))*batchRowsPerOp)
	defer cancel()
	// The advertisement is this build's own. An attribute a client asks for and the build does not
	// advertise would read as unknown, so it is reported instead.
	attrs := dbrpc.ServerSessionAttrs()
	for _, name := range dbrpc.ClientSessionAttrNames() {
		if _, ok := attrs[name]; !ok {
			return fmt.Errorf("dbrpc advertises no %s, which a client asks for", name)
		}
	}
	cat := &judgingCatalog{Catalog: svc.Catalog(), missing: map[string]*db.DB{}}
	defer func() {
		for _, d := range cat.missing {
			_ = d.Close()
		}
	}()
	for _, table := range tables {
		if _, ok := svc.Catalog().Table(table); ok {
			continue
		}
		d, err := db.Open("") // in memory
		if err != nil {
			return err
		}
		cat.missing[table] = d
	}
	srv := dbrpc.NewServerCatalog(cat)
	srv.SetProposeHook(func(string, []dbrpc.WriteOp) error { return nil })
	cp, sp := net.Pipe()
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = srv.ServeConnOpts(dbrpc.NewStreamConn(sp), svc.ServeOptionsFor(level, peer))
	}()
	client := dbrpc.NewClient(dbrpc.NewStreamConn(cp), dbrpc.WithPeerSessionAttrs(attrs))
	defer func() {
		_ = client.Close()
		<-served // before the stand-in tables close
	}()
	for _, table := range tables {
		if err := checkTableRows(ctx, client, table, ops[table]); err != nil {
			return err
		}
	}
	return nil
}

// checkTableRows makes ops on table in one transaction of client and commits it.
func checkTableRows(ctx context.Context, client *dbrpc.Client, table string, ops []consistent.Op) error {
	tx, err := client.BeginTable(ctx, table)
	if err != nil {
		return err
	}
	for _, op := range ops {
		switch op.Kind {
		case consistent.OpNewClassAd:
			err = tx.NewClassAd(ctx, op.Key, op.Value)
		case consistent.OpDestroyClassAd:
			err = tx.DestroyClassAd(ctx, op.Key)
		case consistent.OpSetAttribute:
			err = tx.SetAttribute(ctx, op.Key, op.Name, op.Value)
		case consistent.OpDeleteAttribute:
			err = tx.DeleteAttribute(ctx, op.Key, op.Name)
		default:
			err = fmt.Errorf("unknown op kind %d", op.Kind)
		}
		if err != nil {
			_ = tx.Abort(ctx)
			return err
		}
	}
	return tx.Commit(ctx)
}
