package server

import (
	"fmt"
	"slices"
	"strings"

	cedarserver "github.com/htcondor/cedar/server"
	"github.com/htcondor/golang-htcondor/authz"
)

// Identity is one authenticated (or not) user a connection speaks as.
type Identity struct {
	// User is the fully-qualified user ("user@domain").
	User string
	// Authenticated is whether the peer proved User. An identity that did not authenticate
	// matches no identity entry, whatever the entries say.
	Authenticated bool
}

// named reports whether id is a proven identity an entry may match.
func (id Identity) named() bool {
	return id.Authenticated && id.User != "" && id.User != cedarserver.UnauthenticatedFQU
}

// Peer is who a client connection is: what the table-ownership gate (TableOwners.WriteGate) and
// the table ACLs (TableACLs) decide a request by.
//
// A connection has two identities. Session is the one its CEDAR session authenticated (SQL's
// session_user). Acting is the one privileges are checked against (current_user); it equals
// Session until a connection can act for another user. Every ACL decision reads Acting.
type Peer struct {
	// SessionID is the CEDAR session the connection runs on ("" for none). It matters only for a
	// session granted to an out-of-process owner (TableOwners.GrantSession).
	SessionID string
	// Addr is the peer's "host:port", for an entry with a host part.
	Addr string
	// Session is the identity the connection was authorized as (Conn.AuthorizationUser).
	Session Identity
	// Acting is the identity the connection's requests run as; equal to Session.
	Acting Identity
}

// NewPeer returns a Peer whose acting identity is its session identity.
func NewPeer(sessionID, user, addr string, authenticated bool) Peer {
	id := Identity{User: user, Authenticated: authenticated}
	return Peer{SessionID: sessionID, Addr: addr, Session: id, Acting: id}
}

// PeerOf returns the Peer a CEDAR connection was authorized as.
func PeerOf(c *cedarserver.Conn) Peer {
	return NewPeer(peerSession(c), c.AuthorizationUser(), c.RemoteAddr,
		c.Negotiation != nil && c.Negotiation.Authentication)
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

// admits reports whether peer's acting identity is one the entries name.
func (m *identityMatcher) admits(peer Peer) bool {
	return m.admitsIdentity(peer.Acting, peer.Addr)
}

// admitsIdentity reports whether id, connecting from addr ("" when unknown), is one the entries
// name.
func (m *identityMatcher) admitsIdentity(id Identity, addr string) bool {
	// An unauthenticated peer is "unauthenticated@unmapped", which "*" and "*@unmapped" would
	// match; ownership is a claim about a proven identity, so it never counts.
	if !id.named() {
		return false
	}
	if m.anyHost {
		addr = ""
	}
	return m.policy.Authorize(string(authz.PermWrite), addr, id.User)
}

// Identities is a list of identity entries, matched as ALLOW_WRITE user entries are (see
// identityMatcher). The daemon's HA member list is one.
type Identities struct{ m *identityMatcher }

// ParseIdentities parses entries; none gives a list nothing matches.
func ParseIdentities(entries []string) (*Identities, error) {
	if len(entries) == 0 {
		return &Identities{}, nil
	}
	m, err := newIdentityMatcher(entries)
	if err != nil {
		return nil, err
	}
	return &Identities{m: m}, nil
}

// Empty reports whether the list names no one.
func (i *Identities) Empty() bool { return i == nil || i.m == nil }

// Admits reports whether peer's authenticated session identity is one the list names.
func (i *Identities) Admits(peer Peer) bool {
	if i.Empty() {
		return false
	}
	return i.m.admitsIdentity(peer.Session, peer.Addr)
}
