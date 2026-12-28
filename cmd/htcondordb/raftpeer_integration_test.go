//go:build unix

package main

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	cedarclient "github.com/htcondor/cedar/client"
	"github.com/htcondor/cedar/message"
	htcondor "github.com/htcondor/golang-htcondor"

	"github.com/htcondor/htcondordb/command"
	"github.com/htcondor/htcondordb/ha/consistent"
)

// TestRaftPeerIntegration opens a raft connection to a real consistent-mode daemon. The peer has
// DAEMON authorization either way; only when HTCONDORDB_HA_MEMBERS names it may the connection stay
// open. Raft says nothing until it is spoken to, so an admitted connection is one that stays silent
// and a refused one is closed.
func TestRaftPeerIntegration(t *testing.T) {
	if os.Getenv("HTCONDORDB_HA_INTEGRATION") == "" {
		t.Skip("set HTCONDORDB_HA_INTEGRATION=1 to run the real-binary HA cluster test")
	}
	bin, me := htcondordbBinary(t), fsIdentity(t)
	for _, c := range []struct {
		name, members string
		admit         bool
	}{
		{"member", me, true},
		{"not a member", "htcondordb@other.example", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			addr := startNode(t, bin, dir, writeNodeConfig(t, dir, me,
				"HTCONDORDB_HA_MODE = consistent\nHTCONDORDB_RAFT_SIZE = 1\nHTCONDORDB_RAFT_BOOTSTRAP = true\n"+
					"HTCONDORDB_NODE_ID = n1\nHTCONDORDB_HA_MEMBERS = "+c.members+"\n"))
			sec, err := htcondor.GetSecurityConfig(clientConfig(t), command.DBRaft, "CLIENT")
			if err != nil {
				t.Fatal(err)
			}
			sec.Command = command.DBRaft
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			cl, err := cedarclient.ConnectAndAuthenticate(ctx, addr, sec)
			if err != nil {
				t.Fatalf("connecting: %v", err) // DAEMON authorization itself must succeed
			}
			defer func() { _ = cl.Close() }()
			closed := make(chan error, 1)
			go func() {
				_, err := message.NewMessageFromStream(cl.GetStream()).GetClassAd(ctx)
				closed <- err
			}()
			select {
			case err := <-closed:
				if c.admit {
					t.Errorf("the connection was closed: %v", err)
				}
			case <-time.After(3 * time.Second):
				if !c.admit {
					t.Error("the connection was left open to raft")
				}
			}
		})
	}
}

// TestMismatchedJoinerIntegration: a joiner whose HTCONDORDB_HA_MEMBERS leaves the leader out would,
// as a voter, refuse the leader's raft connections. The leader does not add it, and goes on writing.
func TestMismatchedJoinerIntegration(t *testing.T) {
	if os.Getenv("HTCONDORDB_HA_INTEGRATION") == "" {
		t.Skip("set HTCONDORDB_HA_INTEGRATION=1 to run the real-binary HA cluster test")
	}
	bin, me := htcondordbBinary(t), fsIdentity(t)
	start := func(name, members, extra string) string {
		dir := t.TempDir()
		return rawAddr(startNode(t, bin, dir, writeNodeConfig(t, dir, me, "HTCONDORDB_HA_MODE = consistent\nHTCONDORDB_RAFT_SIZE = 2\n"+
			"HTCONDORDB_NODE_ID = "+name+"\nHTCONDORDB_HA_MEMBERS = "+members+"\n"+extra)))
	}
	leader := start("n1", me, "HTCONDORDB_RAFT_BOOTSTRAP = true\n")
	cc := controlClient(t, clientConfig(t), leader)
	apply := func(key string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return cc.Apply(ctx, consistent.NewBatch().NewClassAd(key, "A = 1"))
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		err := apply("before")
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no write before the joiner: %v", err)
		}
	}
	joiner := start("n2", "htcondordb@other.example", "HTCONDORDB_RAFT_SEED = "+leader+"\n")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := cc.Register(ctx, "n2", joiner); err == nil || !strings.Contains(err.Error(), knobHAMembers) {
		t.Errorf("registering the mismatched joiner: got %v, want a refusal naming %s", err, knobHAMembers)
	}
	time.Sleep(3 * time.Second) // the joiner registers itself every second
	if err := apply("after"); err != nil {
		t.Errorf("a write after the joiner was refused: %v", err)
	}
}
