package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/htcondor/htcondordb/internal/markerfile"
)

// finalMarker is this node's record, outside the catalog, that table ACLs were finalized here and
// with which nonce: the nonce the meta row of the table_acls this node finalized carries. A
// table_acls without the matching meta row -- restored, replicated from a daemon that never
// finalized, or written while the daemon was older -- is not this node's.
//
// It lives in the database directory, kept by markerfile. With no directory (an in-memory catalog,
// which starts empty) it is kept in memory.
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
	b, problem := markerfile.File{Dir: m.dir, Name: m.name}.Load()
	if b == nil {
		return "", problem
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
	return markerfile.File{Dir: m.dir, Name: m.name}.Store(b)
}
