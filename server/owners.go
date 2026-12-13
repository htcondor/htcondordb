package server

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
)

// TableOwners records which tables belong to a writer running inside this daemon (schedd sync,
// cedar-sync replication, a managed history importer). An owned table is read-only to every
// remote peer, DAEMON included: the server hands dbrpc a TableWritable that consults this
// registry on every mutating request (see Service.ServeOptions), so a client can read and watch
// a mirror but cannot change it underneath the writer that maintains it.
//
// Ownership follows configuration: each manager calls Claim with the tables its CURRENT writers
// own on every (re)apply, and Set(owner, nil) when it is disabled or stopped, so a table stops
// being owned the moment its writer goes away. Claim refuses a table another owner holds, so two
// in-process writers can never both be configured onto one table -- whatever order a reconfigure
// applies the managers in.
//
// A writer that runs out of process (the history importer) reaches the daemon over a minted
// CEDAR session; GrantSession lets connections resumed from that session write the tables its
// owner holds, and nothing else does.
//
// A table may instead be owned by authenticated identities (ClaimIdentities): a writer outside
// the daemon that connects as an ordinary client, such as an audit collector. Such a table is
// writable only from a connection whose authenticated identity matches one of its entries.
//
// Table names are matched case-insensitively. The catalog itself is case-sensitive, but a
// persistent table is a directory named after it, and on a case-insensitive filesystem (the
// macOS default) "History" opens the same files as "history" -- so a differently-cased name must
// not be a way around the gate.
//
// The zero value is not usable; use NewTableOwners. A nil *TableOwners owns nothing.
type TableOwners struct {
	mu       sync.Mutex
	byOwner  map[string][]string // owner -> the tables it holds, as given
	sessions map[string]string   // CEDAR session id -> the owner it writes for
	// idents holds, for an owner registered with ClaimIdentities, the identities that may write
	// each of its tables: owner -> folded table name -> matcher.
	idents map[string]map[string]*identityMatcher

	snap atomic.Pointer[ownersSnapshot] // read lock-free from request goroutines
}

type ownersSnapshot struct {
	tables   map[string][]string // folded table name -> sorted owners
	sessions map[string]string
	idents   map[string]*identityMatcher // folded table name -> the identities that may write it
	// inproc holds, per folded table name, the sorted owners that are writers inside the daemon
	// (every owner not registered with ClaimIdentities).
	inproc map[string][]string
}

// NewTableOwners returns an empty registry.
func NewTableOwners() *TableOwners {
	o := &TableOwners{byOwner: map[string][]string{}, sessions: map[string]string{}, idents: map[string]map[string]*identityMatcher{}}
	o.snap.Store(&ownersSnapshot{tables: map[string][]string{}, sessions: map[string]string{}, idents: map[string]*identityMatcher{}, inproc: map[string][]string{}})
	return o
}

func foldTable(name string) string { return strings.ToLower(name) }

// Set replaces the set of tables owner holds. An empty list releases all of them.
func (o *TableOwners) Set(owner string, tables []string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(tables) == 0 {
		delete(o.byOwner, owner)
	} else {
		o.byOwner[owner] = slices.Clone(tables)
	}
	delete(o.idents, owner)
	o.publish()
}

// ErrTableClaimed is returned (wrapped) by Claim when a table is held by a different owner.
var ErrTableClaimed = errors.New("table is already maintained by another writer in this daemon")

// Claim is Set, refusing: when any of tables is held by an owner other than owner it changes
// nothing and returns an error wrapping ErrTableClaimed that names the table and its holder. A
// manager claims before its writers start, so a refusal leaves the other writer alone and starts
// nothing.
func (o *TableOwners) Claim(owner string, tables []string) error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.conflictLocked(owner, tables); err != nil {
		return err
	}
	if len(tables) == 0 {
		delete(o.byOwner, owner)
	} else {
		o.byOwner[owner] = slices.Clone(tables)
	}
	delete(o.idents, owner)
	o.publish()
	return nil
}

// conflictLocked returns the ErrTableClaimed refusal for the first of tables held by an owner
// other than owner, or nil. Caller holds o.mu.
func (o *TableOwners) conflictLocked(owner string, tables []string) error {
	for other, held := range o.byOwner {
		if other == owner {
			continue
		}
		for _, t := range tables {
			if slices.ContainsFunc(held, func(h string) bool { return foldTable(h) == foldTable(t) }) {
				return fmt.Errorf("%w: %q is held by %s", ErrTableClaimed, t, other)
			}
		}
	}
	return nil
}

// ClaimIdentities is Claim for tables owned by authenticated identities rather than by a writer
// inside the daemon: tables maps each table owner holds to the identity entries that may write
// it. An entry is matched as a user entry of ALLOW_WRITE is (user@domain globs, an optional
// /host part); a connection that did not authenticate matches no entry, "*" included. A table
// with no entries is not claimed. It refuses, changing nothing, exactly as Claim does, and an
// entry list that cannot be parsed is an error that also changes nothing.
func (o *TableOwners) ClaimIdentities(owner string, tables map[string][]string) error {
	if o == nil {
		return nil
	}
	names := make([]string, 0, len(tables))
	matchers := make(map[string]*identityMatcher, len(tables))
	for t, entries := range tables {
		if len(entries) == 0 {
			continue
		}
		m, err := newIdentityMatcher(entries)
		if err != nil {
			return fmt.Errorf("owner of table %q: %w", t, err)
		}
		names = append(names, t)
		matchers[foldTable(t)] = m
	}
	slices.Sort(names)
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.conflictLocked(owner, names); err != nil {
		return err
	}
	if len(names) == 0 {
		delete(o.byOwner, owner)
		delete(o.idents, owner)
	} else {
		o.byOwner[owner] = names
		o.idents[owner] = matchers
	}
	o.publish()
	return nil
}

// Identities returns the identity entries that may write table, as given to ClaimIdentities;
// nil when no identity owns it.
func (o *TableOwners) Identities(table string) []string {
	if o == nil {
		return nil
	}
	if m := o.snap.Load().idents[foldTable(table)]; m != nil {
		return slices.Clone(m.entries)
	}
	return nil
}

// Held returns the tables owner holds, as given to Set or Claim.
func (o *TableOwners) Held(owner string) []string {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.byOwner[owner])
}

// GrantSession lets connections on CEDAR session id write the tables owner holds. Used for an
// out-of-process writer the daemon launches with a minted session.
func (o *TableOwners) GrantSession(id, owner string) {
	if o == nil || id == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.sessions[id] = owner
	o.publish()
}

// RevokeSession withdraws a GrantSession. A connection still open on the session loses the
// grant for its next write.
func (o *TableOwners) RevokeSession(id string) {
	if o == nil || id == "" {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.sessions, id)
	o.publish()
}

// publish rebuilds the read snapshot. Caller holds o.mu.
func (o *TableOwners) publish() {
	s := &ownersSnapshot{tables: map[string][]string{}, sessions: make(map[string]string, len(o.sessions))}
	for owner, tables := range o.byOwner {
		for _, t := range tables {
			k := foldTable(t)
			if !slices.Contains(s.tables[k], owner) {
				s.tables[k] = append(s.tables[k], owner)
			}
		}
	}
	s.inproc = map[string][]string{}
	for k := range s.tables {
		slices.Sort(s.tables[k])
		for _, owner := range s.tables[k] {
			if _, ident := o.idents[owner]; !ident {
				s.inproc[k] = append(s.inproc[k], owner)
			}
		}
	}
	for id, owner := range o.sessions {
		s.sessions[id] = owner
	}
	s.idents = map[string]*identityMatcher{}
	for _, byTable := range o.idents {
		for k, m := range byTable {
			s.idents[k] = m
		}
	}
	o.snap.Store(s)
}

// Owners returns the owners of table, sorted; nil when it is not owned.
func (o *TableOwners) Owners(table string) []string {
	if o == nil {
		return nil
	}
	return slices.Clone(o.snap.Load().tables[foldTable(table)])
}

// InProcess returns the owners of table that are writers inside the daemon (not identity owners),
// sorted; nil when there are none.
func (o *TableOwners) InProcess(table string) []string {
	if o == nil {
		return nil
	}
	return slices.Clone(o.snap.Load().inproc[foldTable(table)])
}

// sessionGranted reports whether a connection on CEDAR session id may write table for one of
// its in-process owners (GrantSession).
func (s *ownersSnapshot) sessionGranted(k, id string) bool {
	if id == "" {
		return false
	}
	grantee, ok := s.sessions[id]
	return ok && slices.Contains(s.tables[k], grantee)
}

// Owned reports whether any in-process writer owns table.
func (o *TableOwners) Owned(table string) bool {
	if o == nil {
		return false
	}
	return len(o.snap.Load().tables[foldTable(table)]) > 0
}

// Writable reports whether a remote connection on CEDAR session sessionID, with no authenticated
// identity, may modify table: an unowned table always, an owned one only from a session granted
// to one of its owners. Safe for concurrent use and never blocks.
func (o *TableOwners) Writable(table, sessionID string) bool {
	return o.writable(table, Peer{SessionID: sessionID}, nil)
}

// WriteGate returns the dbrpc TableWritable for one connection from peer: an unowned table is
// writable, an owned one only from a session granted to one of its owners or, for a table owned
// by identities (ClaimIdentities), from a peer whose authenticated identity matches one of them.
// The answer follows the registry as it changes. Safe for concurrent use.
//
// The identity match is remembered per connection for each registration, because matching an
// entry with a host part may resolve the peer's address; a reconfigure that changes the entries
// registers new matchers, which are matched afresh.
func (o *TableOwners) WriteGate(peer Peer) func(table string) bool {
	var mu sync.Mutex
	seen := map[*identityMatcher]bool{}
	return func(table string) bool {
		return o.writable(table, peer, func(m *identityMatcher) bool {
			mu.Lock()
			ok, found := seen[m]
			mu.Unlock()
			if found {
				return ok
			}
			ok = m.admits(peer)
			mu.Lock()
			seen[m] = ok
			mu.Unlock()
			return ok
		})
	}
}

// writable is Writable for peer; admits, when non-nil, decides an identity match (else the
// identity owners admit nobody).
func (o *TableOwners) writable(table string, peer Peer, admits func(*identityMatcher) bool) bool {
	if o == nil {
		return true
	}
	s := o.snap.Load()
	k := foldTable(table)
	owners := s.tables[k]
	if len(owners) == 0 {
		return true
	}
	if peer.SessionID != "" {
		if grantee, ok := s.sessions[peer.SessionID]; ok && slices.Contains(owners, grantee) {
			return true
		}
	}
	if m := s.idents[k]; m != nil && admits != nil {
		return admits(m)
	}
	return false
}
