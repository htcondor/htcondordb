package main

import (
	"os/user"
	"testing"

	cedarsecurity "github.com/htcondor/cedar/security"
	cedarserver "github.com/htcondor/cedar/server"
)

// TestACLLocalRootIsUIDZero: local root is an FS session from this host as root, and nothing
// else -- not the daemon's own account, not root over another method or from another host.
func TestACLLocalRootIsUIDZero(t *testing.T) {
	conn := func(user string, method cedarsecurity.AuthMethod, addr string) *cedarserver.Conn {
		return &cedarserver.Conn{RemoteAddr: addr, Negotiation: &cedarsecurity.SecurityNegotiation{
			User: user, Authentication: true, NegotiatedAuth: method}}
	}
	cases := []struct {
		name string
		c    *cedarserver.Conn
		want bool
	}{
		{"root over FS from loopback", conn("root@ap.example", cedarsecurity.AuthFS, "127.0.0.1:4000"), true},
		{"the daemon's account over FS", conn(daemonAccount(t)+"@ap.example", cedarsecurity.AuthFS, "127.0.0.1:4000"), daemonAccount(t) == "root"},
		{"condor over FS", conn("condor@ap.example", cedarsecurity.AuthFS, "127.0.0.1:4000"), false},
		{"root over IDTOKENS", conn("root@ap.example", cedarsecurity.AuthToken, "127.0.0.1:4000"), false},
		{"root over FS from another host", conn("root@ap.example", cedarsecurity.AuthFS, "192.0.2.9:4000"), false},
	}
	for _, c := range cases {
		if got := isLocalRoot(c.c); got != c.want {
			t.Errorf("%s: local root = %v, want %v", c.name, got, c.want)
		}
	}
}

func daemonAccount(t *testing.T) string {
	t.Helper()
	u, err := user.Current()
	if err != nil {
		t.Skip(err)
	}
	return u.Username
}
