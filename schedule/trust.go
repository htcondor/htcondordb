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
	// table and key name the record whose token the store trusts (MetaTable's record for the
	// scheduler); ObserveReplicated looks for it.
	table, key string

	mu     sync.Mutex
	loaded bool
	token  string
	// problem is why the file could not supply a token: missing, unreadable, or not a token.
	// Empty when it did, or when there is no file.
	problem string
	// held is the MetaTable record set aside for a restore (SetAsideForRestore), as text.
	held string
}

// NewTrustStore returns a store keeping its token in dir, or in memory when dir is "".
func NewTrustStore(dir string) *TrustStore {
	return NewTrustStoreFor(dir, trustFile, MetaTable, metaKey)
}

// NewTrustStoreFor returns a store keeping its token in file under dir (in memory when dir is
// ""), trusting the record key of table. Another daemon-owned table that must tell its own record
// from one a client wrote before the daemon claimed the name uses the same mechanism.
func NewTrustStoreFor(dir, file, table, key string) *TrustStore {
	t := &TrustStore{table: table, key: key}
	if dir != "" {
		t.path = filepath.Join(dir, file)
	}
	return t
}

// NewToken returns a fresh adoption token.
func NewToken() (string, error) { return newToken() }

// ValidToken reports whether tok has the form of an adoption token.
func ValidToken(tok string) bool { return validToken(tok) }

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
	if table != t.table || key != t.key || a == nil {
		return nil
	}
	tok, _ := a.EvaluateAttrString(AttrToken)
	if tok == "" {
		return nil // a record from a leader that wrote no token is not trusted anywhere
	}
	return t.Set(tok)
}

// heldFile is where SetAsideForRestore keeps the MetaTable record during a restore.
const heldFile = "schedule_meta.restore-held"

// SetAsideForRestore removes the MetaTable record before a restore at start-up, so that a record
// present afterwards can only have come from the snapshot. The record is first written durably
// next to the trust file (kept in memory when the store has no directory), so a daemon that
// stops during the restore puts it back at its next start (RecoverSetAside). Call FinishRestore
// after the restore, whether or not it succeeded.
func (t *TrustStore) SetAsideForRestore(cat *db.Catalog) error {
	meta, ok := cat.Table(MetaTable)
	if !ok {
		return nil
	}
	a, ok := meta.LookupClassAd(metaKey)
	if !ok {
		return nil
	}
	text := a.String()
	if _, err := classad.Parse(text); err != nil {
		return fmt.Errorf("setting the %s record aside for the restore: %w", MetaTable, err)
	}
	if t.path != "" {
		if err := writeDurably(t.heldPath(), []byte(text)); err != nil {
			return err
		}
	}
	t.mu.Lock()
	t.held = text
	t.mu.Unlock()
	tx := meta.Begin()
	tx.DestroyClassAd(metaKey)
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("setting the %s record aside for the restore: %w", MetaTable, err)
	}
	return nil
}

// FinishRestore completes a restore at start-up. A MetaTable record present now came from the
// snapshot the administrator chose, so the daemon trusts it (a record from before tokens existed
// is given one). Otherwise the record SetAsideForRestore kept is put back as it was.
func (t *TrustStore) FinishRestore(cat *db.Catalog) error {
	if meta, ok := cat.Table(MetaTable); ok {
		if a, ok := meta.LookupClassAd(metaKey); ok {
			var err error
			if tok, _ := a.EvaluateAttrString(AttrToken); validToken(tok) {
				err = t.Set(tok)
			} else {
				err = stampMeta(meta, t, time.Now())
			}
			if err != nil {
				return err
			}
			return t.dropHeld()
		}
	}
	return t.putBackHeld(cat)
}

// RecoverSetAside puts back a MetaTable record SetAsideForRestore kept, when the daemon stopped
// before FinishRestore. A record present now is left as it is: it came from the snapshot, and
// with the restore unconfirmed it is not vouched for (ADOPT SCHEDULES takes the table). Call it at
// start-up before anything reads MetaTable.
func (t *TrustStore) RecoverSetAside(cat *db.Catalog) error {
	if t.path == "" {
		return nil
	}
	b, err := os.ReadFile(t.heldPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading %s: %w", t.heldPath(), err)
	}
	t.mu.Lock()
	t.held = string(b)
	t.mu.Unlock()
	if meta, ok := cat.Table(MetaTable); ok {
		if _, ok := meta.LookupClassAd(metaKey); ok {
			return t.dropHeld()
		}
	}
	return t.putBackHeld(cat)
}

func (t *TrustStore) heldPath() string { return filepath.Join(filepath.Dir(t.path), heldFile) }

// putBackHeld writes the kept record back into MetaTable and forgets it.
func (t *TrustStore) putBackHeld(cat *db.Catalog) error {
	t.mu.Lock()
	text := t.held
	t.mu.Unlock()
	if text == "" {
		return nil
	}
	a, err := classad.Parse(text)
	if err != nil {
		return fmt.Errorf("putting the %s record back after the restore: %w", MetaTable, err)
	}
	meta, err := cat.CreateTable(MetaTable)
	if err != nil {
		return err
	}
	tx := meta.Begin()
	tx.NewClassAd(metaKey, a)
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("putting the %s record back after the restore: %w", MetaTable, err)
	}
	return t.dropHeld()
}

// dropHeld forgets the kept record, file included.
func (t *TrustStore) dropHeld() error {
	t.mu.Lock()
	t.held = ""
	t.mu.Unlock()
	if t.path == "" {
		return nil
	}
	if err := os.Remove(t.heldPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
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
