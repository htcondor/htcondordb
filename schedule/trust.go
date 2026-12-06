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
	"time"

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
	// problem is why the file could not supply a token: missing, unreadable, or not a token.
	// Empty when it did, or when there is no file.
	problem string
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
	switch {
	case errors.Is(err, os.ErrNotExist):
		t.problem = fmt.Sprintf("%s does not exist", t.path)
	case err != nil:
		t.problem = fmt.Sprintf("%s cannot be read: %v", t.path, err)
	case !validToken(strings.TrimSpace(string(b))):
		t.problem = fmt.Sprintf("%s does not hold a token (32 hex digits)", t.path)
	default:
		t.token = strings.TrimSpace(string(b))
	}
}

// Problem is why the store's file supplied no token, or "" when it did (or there is no file).
func (t *TrustStore) Problem() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.loadLocked()
	return t.problem
}

// Path is the store's file, or "" for a store kept in memory.
func (t *TrustStore) Path() string { return t.path }

// validToken reports whether tok is a token newToken could have made.
func validToken(tok string) bool {
	if len(tok) != 32 {
		return false
	}
	_, err := hex.DecodeString(tok)
	return err == nil
}

// Set makes tok the trusted token, writing it to the file first.
func (t *TrustStore) Set(tok string) error {
	if !validToken(tok) {
		return fmt.Errorf("schedule: %q is not an adoption token (32 hex digits)", tok)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.loadLocked()
	if tok == t.token {
		return nil
	}
	if t.path != "" {
		if err := writeDurably(t.path, []byte(tok+"\n")); err != nil {
			return err
		}
	}
	t.token, t.problem = tok, ""
	return nil
}

// writeDurably replaces path with b: written to a temporary file and synced, renamed over path,
// and the directory synced, so a crash leaves either the old file or the new one.
func writeDurably(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600) //nolint:gosec // under the database directory
	if err != nil {
		return fmt.Errorf("writing %s: %w", tmp, err)
	}
	_, werr := f.Write(b)
	if werr == nil {
		werr = f.Sync()
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("writing %s: %w", tmp, werr)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("writing %s: %w", path, err)
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return fmt.Errorf("syncing %s: %w", filepath.Dir(path), err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", filepath.Dir(path), err)
	}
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

// TakeMetaForRestore removes the MetaTable record before a restore and returns it (nil when there
// is none), so that a record present afterwards can only have come from the snapshot. Hand what it
// returns to VouchRestored after the restore, whether or not the restore happened.
func TakeMetaForRestore(cat *db.Catalog) (*classad.ClassAd, error) {
	meta, ok := cat.Table(MetaTable)
	if !ok {
		return nil, nil
	}
	a, ok := meta.LookupClassAd(metaKey)
	if !ok {
		return nil, nil
	}
	held, err := classad.Parse(a.String()) // a copy: the lookup's ad is not to be kept
	if err != nil {
		return nil, fmt.Errorf("setting the %s record aside for the restore: %w", MetaTable, err)
	}
	tx := meta.Begin()
	tx.DestroyClassAd(metaKey)
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("setting the %s record aside for the restore: %w", MetaTable, err)
	}
	return held, nil
}

// VouchRestored finishes a restore at start-up. A MetaTable record present now came from the
// snapshot the administrator chose, so the daemon trusts it, giving one written before tokens
// existed a token. Otherwise the record TakeMetaForRestore set aside (held) is put back as it
// was, trusted or not.
func VouchRestored(cat *db.Catalog, t *TrustStore, held *classad.ClassAd) error {
	if meta, ok := cat.Table(MetaTable); ok {
		if a, ok := meta.LookupClassAd(metaKey); ok {
			if tok, _ := a.EvaluateAttrString(AttrToken); validToken(tok) {
				return t.Set(tok)
			}
			return stampMeta(meta, t, time.Now())
		}
	}
	if held == nil {
		return nil
	}
	meta, err := cat.CreateTable(MetaTable)
	if err != nil {
		return err
	}
	tx := meta.Begin()
	tx.NewClassAd(metaKey, held)
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("putting the %s record back after the restore: %w", MetaTable, err)
	}
	return nil
}

func newToken() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
