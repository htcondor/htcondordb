package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"sync"
)

// finalMarker is this node's record, outside the catalog, that table ACLs were finalized here and
// with which nonce: the nonce the meta row of the table_acls this node finalized carries. A
// table_acls without the matching meta row -- restored, replicated from a daemon that never
// finalized, or written while the daemon was older -- is not this node's.
//
// It lives in the database directory, written through an os.Root (no path outside the directory,
// no symbolic link followed out of it) by an exclusively created temporary file that is synced
// and renamed into place. On load it must be a regular file, owned by the daemon's user, and
// neither readable nor writable by anyone else. With no directory (an in-memory catalog, which
// starts empty) it is kept in memory.
type finalMarker struct {
	dir  string
	name string

	mu  sync.Mutex
	mem string // the nonce, when dir is ""
}

// markerVersion is the format of the marker file.
const markerVersion = 1

type markerFile struct {
	Version int    `json:"version"`
	Nonce   string `json:"nonce"`
}

func newFinalMarker(dir, name string) *finalMarker { return &finalMarker{dir: dir, name: name} }

// newNonce is a fresh finalization nonce: 16 random bytes in hex.
func newNonce() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func validNonce(n string) bool {
	if len(n) != 32 {
		return false
	}
	_, err := hex.DecodeString(n)
	return err == nil
}

// load returns the recorded nonce, "" when there is none, and a problem when a file is there but
// cannot be used.
func (m *finalMarker) load() (nonce, problem string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dir == "" {
		return m.mem, ""
	}
	root, err := os.OpenRoot(m.dir)
	if err != nil {
		return "", fmt.Sprintf("opening %s: %v", m.dir, err)
	}
	defer func() { _ = root.Close() }()
	// Opened without following a link or waiting on a FIFO, then judged by what was opened: a
	// file swapped in between a check and an open is the file checked.
	f, err := root.OpenFile(m.name, os.O_RDONLY|markerOpenFlags, 0)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "", ""
	case err != nil:
		return "", fmt.Sprintf("%s: %v", m.name, err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	switch {
	case err != nil:
		return "", fmt.Sprintf("%s: %v", m.name, err)
	case !fi.Mode().IsRegular():
		return "", fmt.Sprintf("%s is not a regular file", m.name)
	}
	if why := unsafeFile(fi); why != "" {
		return "", m.name + " " + why
	}
	b, err := io.ReadAll(io.LimitReader(f, 4096))
	if err != nil {
		return "", fmt.Sprintf("%s: %v", m.name, err)
	}
	var mf markerFile
	if err := json.Unmarshal(b, &mf); err != nil || mf.Version != markerVersion || !validNonce(mf.Nonce) {
		return "", fmt.Sprintf("%s does not hold a finalization record", m.name)
	}
	return mf.Nonce, ""
}

// store records nonce, replacing any record.
func (m *finalMarker) store(nonce string) error {
	if !validNonce(nonce) {
		return fmt.Errorf("%q is not a finalization nonce", nonce)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dir == "" {
		m.mem = nonce
		return nil
	}
	b, err := json.Marshal(markerFile{Version: markerVersion, Nonce: nonce})
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(m.dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	suffix, err := newNonce()
	if err != nil {
		return err
	}
	tmp := m.name + ".tmp-" + suffix[:12]
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("writing %s: %w", m.name, err)
	}
	_, werr := f.Write(b)
	if werr == nil {
		werr = f.Sync()
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = root.Rename(tmp, m.name)
	}
	if werr != nil {
		_ = root.Remove(tmp)
		return fmt.Errorf("writing %s: %w", m.name, werr)
	}
	d, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("syncing %s: %w", m.dir, err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", m.dir, err)
	}
	return nil
}
