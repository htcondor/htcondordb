package schedule

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/PelicanPlatform/classad/classad"
	"github.com/PelicanPlatform/classad/db"
)

// AttrToken is the attribute of the MetaTable record holding the token TrustStore matches.
const AttrToken = "AdoptionToken"

// trustFile is the TrustStore's file in its directory.
const trustFile = "schedule_meta.trust"

// TrustStore records which MetaTable record this daemon trusts as the scheduler's own, outside
// the catalog.
//
// The record says the scheduler created the schedules table, and the daemon owns MetaTable from
// start-up so that no session can write it. That ownership does not cover a MetaTable a client
// created before the daemon began claiming the name: such a record looks the same as the
// scheduler's. So the record carries a random token, and it is trusted only when its token is
// the one this store holds -- which only the daemon writes: when the scheduler writes the record
// itself, when the record arrives from the leader by replication, and when an administrator's
// restore at start-up brings it back.
//
// The store keeps the token in a file under the database directory, or in memory when there is
// none (an in-memory catalog starts empty, so it holds nothing written by anyone else).
type TrustStore struct {
	path string // "" keeps the token in memory

	mu     sync.Mutex
	loaded bool
	token  string
}

// NewTrustStore returns a store keeping its token in dir, or in memory when dir is "".
func NewTrustStore(dir string) *TrustStore {
	t := &TrustStore{}
	if dir != "" {
		t.path = filepath.Join(dir, trustFile)
	}
	return t
}

// Token is the trusted token, "" when there is none.
func (t *TrustStore) Token() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.loadLocked()
	return t.token
}

func (t *TrustStore) loadLocked() {
	if t.loaded {
		return
	}
	t.loaded = true
	if t.path == "" {
		return
	}
	b, err := os.ReadFile(t.path)
	if err == nil {
		t.token = strings.TrimSpace(string(b))
	}
}

// Set makes tok the trusted token, writing it to the file first.
func (t *TrustStore) Set(tok string) error {
	if tok == "" {
		return errors.New("schedule: an empty adoption token cannot be trusted")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.loadLocked()
	if tok == t.token {
		return nil
	}
	if t.path != "" {
		tmp := t.path + ".tmp"
		if err := os.WriteFile(tmp, []byte(tok+"\n"), 0o600); err != nil {
			return fmt.Errorf("writing %s: %w", tmp, err)
		}
		if err := os.Rename(tmp, t.path); err != nil {
			return fmt.Errorf("writing %s: %w", t.path, err)
		}
	}
	t.token = tok
	return nil
}

// Trusts reports whether a is a MetaTable record this store trusts.
func (t *TrustStore) Trusts(a *classad.ClassAd) bool {
	if a == nil {
		return false
	}
	tok, _ := a.EvaluateAttrString(AttrToken)
	return tok != "" && tok == t.Token()
}

// ObserveReplicated trusts the MetaTable record a follower's replicator has just written. The
// record came from the leader, where only its daemon writes it. Wire it to the replicator's
// upsert hook; it ignores every other table and key.
func (t *TrustStore) ObserveReplicated(table, key string, a *classad.ClassAd) error {
	if table != MetaTable || key != metaKey || a == nil {
		return nil
	}
	tok, _ := a.EvaluateAttrString(AttrToken)
	if tok == "" {
		return nil // a record from a leader that wrote no token is not trusted anywhere
	}
	return t.Set(tok)
}

// VouchRestored trusts the MetaTable record a restore at start-up brought back: the
// administrator chose that snapshot. A record from before tokens existed is given one. It does
// nothing when there is no record.
func VouchRestored(cat *db.Catalog, t *TrustStore) error {
	meta, ok := cat.Table(MetaTable)
	if !ok {
		return nil
	}
	a, ok := meta.LookupClassAd(metaKey)
	if !ok {
		return nil
	}
	tok, _ := a.EvaluateAttrString(AttrToken)
	if tok == "" {
		var err error
		if tok, err = newToken(); err != nil {
			return err
		}
		a.InsertAttrString(AttrToken, tok)
		tx := meta.Begin()
		tx.NewClassAd(metaKey, a)
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("recording the restored %s: %w", MetaTable, err)
		}
	}
	return t.Set(tok)
}

func newToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
