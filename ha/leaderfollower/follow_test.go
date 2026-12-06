package leaderfollower

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/PelicanPlatform/classad/db"
	"github.com/PelicanPlatform/classad/dbrpc"
)

// follower is a replicator following a leader catalog over an in-memory dbrpc server.
type follower struct {
	cat     *db.Catalog
	r       *Replicator
	stop    func() // stops replication and waits for it; idempotent
	servers []*dbrpc.Server
}

// follow starts a replicator from lcat into a new follower catalog, with fast test defaults for
// anything cfg leaves unset.
//
// Teardown runs in dependency order: replication stopped and waited for, then every dbrpc server
// (Server.Close waits for in-flight requests), then the catalogs. A server or replicator still
// writing into a closed catalog panics inside the store.
func follow(t *testing.T, lcat *db.Catalog, cfg ReplicatorConfig) *follower {
	t.Helper()
	ls := dbrpc.NewServerCatalog(lcat)
	f := &follower{cat: newCat(t)}
	cfg.Catalog = f.cat
	cfg.Dial = pipeDialer(ls)
	if cfg.ReconnectMin == 0 {
		cfg.ReconnectMin = 20 * time.Millisecond
	}
	if cfg.DiscoverInterval == 0 {
		cfg.DiscoverInterval = 50 * time.Millisecond
	}
	r, err := NewReplicator(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.r = r
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = r.Run(ctx)
	}()
	var once sync.Once
	f.stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(func() {
		f.stop()
		for _, srv := range f.servers {
			srv.Close()
		}
		ls.Close()
		_ = f.cat.Close()
		_ = lcat.Close()
	})
	return f
}

// server is a dbrpc server over the follower's catalog, closed before it at teardown.
func (f *follower) server() *dbrpc.Server {
	srv := dbrpc.NewServerCatalog(f.cat)
	f.servers = append(f.servers, srv)
	return srv
}
