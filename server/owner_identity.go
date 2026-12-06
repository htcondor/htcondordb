package server

import (
	"fmt"
	"slices"
	"strings"

	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/authz"
)

// Peer is who a client connection is: what the table-ownership gate (TableOwners.WriteGate)
// decides a write by.
type Peer struct {
	// SessionID is the CEDAR session the connection runs on ("" for none). It matters only for a
	// session granted to an out-of-process owner (TableOwners.GrantSession).
	SessionID string
	// User is the identity the connection was authorized as (Conn.AuthorizationUser).
	User string
	// Addr is the peer's "host:port", for an entry with a host part.
	Addr string
	// Authenticated is whether the peer proved User. A peer that did not authenticate matches
	// no identity owner, whatever the entries say.
	Authenticated bool
}

// PeerOf returns the Peer a CEDAR connection was authorized as.
func PeerOf(c *cedarserver.Conn) Peer {
	return Peer{
		SessionID:     peerSession(c),
		User:          c.AuthorizationUser(),
		Addr:          c.RemoteAddr,
		Authenticated: c.Negotiation != nil && c.Negotiation.Authentication,
	}
}

// identityMatcher decides whether a peer is one of a table's owning identities. The entries are
// matched as the user entries of ALLOW_WRITE: it is an authz.Policy whose only setting is
// ALLOW_WRITE = <entries>, asked about WRITE.
type identityMatcher struct {
	entries []string
	policy  *authz.Policy
	// anyHost is set when no entry has a host part, so the peer's address cannot change the
	// answer and is not passed: authz would otherwise resolve it in DNS for every peer the user
	// part does not match.
	anyHost bool
}

// onlyAllowWrite is an authz.ConfigGetter holding ALLOW_WRITE and nothing else, so no other level
// (DAEMON, ADMINISTRATOR, DEFAULT) implies WRITE through it.
type onlyAllowWrite string

func (v onlyAllowWrite) Get(key string) (string, bool) {
	if key == "ALLOW_WRITE" {
		return string(v), true
	}
	return "", false
}

func newIdentityMatcher(entries []string) (*identityMatcher, error) {
	p, err := authz.NewPolicy(onlyAllowWrite(strings.Join(entries, ", ")), "")
	if err != nil {
		return nil, fmt.Errorf("parsing identities %q: %w", strings.Join(entries, ", "), err)
	}
	anyHost := true
	for _, e := range entries {
		if e != "*" && (strings.Contains(e, "/") || !strings.Contains(e, "@")) {
			anyHost = false
		}
	}
	return &identityMatcher{entries: slices.Clone(entries), policy: p, anyHost: anyHost}, nil
}

// admits reports whether peer authenticated as an identity the entries name.
func (m *identityMatcher) admits(peer Peer) bool {
	// An unauthenticated peer is "unauthenticated@unmapped", which "*" and "*@unmapped" would
	// match; ownership is a claim about a proven identity, so it never counts.
	if !peer.Authenticated || peer.User == "" || peer.User == cedarserver.UnauthenticatedFQU {
		return false
	}
	addr := peer.Addr
	if m.anyHost {
		addr = ""
	}
	return m.policy.Authorize(string(authz.PermWrite), addr, peer.User)
}
