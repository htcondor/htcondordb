package main

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// TestFinalMarker: the marker round-trips; a file that is not a regular file, is open to other
// users, or holds something else is not taken as a record; a leftover temporary file does not
// stop a write.
func TestFinalMarker(t *testing.T) {
	dir := t.TempDir()
	m := newFinalMarker(dir, aclMarkerFile)
	if n, p := m.load(); n != "" || p != "" {
		t.Fatalf("empty dir: %q %q", n, p)
	}
	nonce, err := newNonce()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, aclMarkerFile+".tmp-000000000000"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.store(nonce); err != nil {
		t.Fatal(err)
	}
	if n, p := m.load(); n != nonce || p != "" {
		t.Fatalf("after store: %q %q", n, p)
	}
	if err := m.store("not-a-nonce"); err == nil {
		t.Error("stored an invalid nonce")
	}
	path := filepath.Join(dir, aclMarkerFile)
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
		if n, p := m.load(); n != "" || p == "" {
			t.Errorf("a marker readable by others was taken: %q %q", n, p)
		}
		if err := os.Chmod(path, 0o600); err != nil {
			t.Fatal(err)
		}
		other := filepath.Join(t.TempDir(), "elsewhere")
		if err := os.WriteFile(other, []byte(`{"version":1,"nonce":"`+nonce+`"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(other, path); err != nil {
			t.Fatal(err)
		}
		if n, p := m.load(); n != "" || p == "" {
			t.Errorf("a symbolic link was taken as the marker: %q %q", n, p)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(path, []byte("garbage"), 0o600); err != nil {
		t.Fatal(err)
	}
	if n, p := m.load(); n != "" || p == "" {
		t.Errorf("garbage was taken as the marker: %q %q", n, p)
	}
	mem := newFinalMarker("", aclMarkerFile)
	if err := mem.store(nonce); err != nil {
		t.Fatal(err)
	}
	if n, _ := mem.load(); n != nonce {
		t.Error("the in-memory marker lost its nonce")
	}
}
