package main

import (
	"strings"
	"testing"
	"time"

	"github.com/htcondor/golang-htcondor/config"

	"github.com/htcondor/htcondordb/server"
)

// Only a member may open a raft connection. DAEMON authorization alone is not membership once
// HTCONDORDB_HA_MEMBERS names the members; unset, any DAEMON peer is one, as before.
func TestRaftPeerMustBeMember(t *testing.T) {
	const member, other = "htcondordb@ap.example", "condor@ep.example"
	named := &haRuntime{}
	named.members.Store(haMembersOf(t, member))
	unset := &haRuntime{}
	anonymous := server.NewPeer("", member, "192.0.2.9:9618", false)
	for _, c := range []struct {
		name  string
		h     *haRuntime
		level server.Level
		peer  server.Peer
		admit bool
	}{
		{"member", named, server.LevelDaemon, peerOf(member), true},
		{"another DAEMON peer", named, server.LevelDaemon, peerOf(other), false},
		{"member below DAEMON", named, server.LevelWrite, peerOf(member), false},
		{"member's name, not authenticated", named, server.LevelDaemon, anonymous, false},
		{"any DAEMON peer, members unset", unset, server.LevelDaemon, peerOf(other), true},
		{"below DAEMON, members unset", unset, server.LevelAdministrator, peerOf(other), false},
	} {
		if err := c.h.admitRaftPeer(c.level, c.peer); (err == nil) != c.admit {
			t.Errorf("%s: err = %v, want admitted = %v", c.name, err, c.admit)
		}
	}
}

// HTCONDORDB_HA_MEMBERS follows a reconfigure.
func TestReloadMembers(t *testing.T) {
	const before, after = "htcondordb@old.example", "htcondordb@new.example"
	h := &haRuntime{}
	h.members.Store(haMembersOf(t, before))
	load := func(value string) error {
		cfg, err := config.NewFromReader(strings.NewReader("HTCONDORDB_HA_MEMBERS = " + value + "\n"))
		if err != nil {
			t.Fatal(err)
		}
		return h.reloadMembers(cfg)
	}
	admits := func(who string) bool { return h.admitRaftPeer(server.LevelDaemon, peerOf(who)) == nil }
	if err := load(after); err != nil {
		t.Fatal(err)
	}
	if admits(before) || !admits(after) {
		t.Errorf("after a reconfigure: old admitted = %v, new admitted = %v", admits(before), admits(after))
	}
}

func TestRefusalLog(t *testing.T) {
	var r refusalLog
	now := time.Unix(1000, 0)
	if !r.due("a", now) || r.due("a", now.Add(time.Second)) || !r.due("b", now.Add(time.Second)) {
		t.Error("want each peer's refusal logged once in a minute")
	}
	if !r.due("a", now.Add(time.Minute)) {
		t.Error("want a refusal logged again a minute later")
	}
}
