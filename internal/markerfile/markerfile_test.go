package markerfile

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestStoreLoadRemove: a stored record loads back, a missing one loads as nil with no problem,
// and Remove deletes it (and is harmless when it is gone). No temporary file is left behind.
func TestStoreLoadRemove(t *testing.T) {
	dir := t.TempDir()
	f := File{Dir: dir, Name: "rec"}
	if b, p := f.Load(); b != nil || p != "" {
		t.Fatalf("missing file: %q, %q", b, p)
	}
	if err := f.Store([]byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := f.Store([]byte("two")); err != nil {
		t.Fatal(err)
	}
	if b, p := f.Load(); string(b) != "two" || p != "" {
		t.Fatalf("Load = %q, %q; want the last record stored", b, p)
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 1 || ents[0].Name() != "rec" {
		t.Errorf("directory holds %v; want only the record", ents)
	}
	for i := 0; i < 2; i++ {
		if err := f.Remove(); err != nil {
			t.Fatalf("Remove #%d: %v", i+1, err)
		}
	}
	if b, p := f.Load(); b != nil || p != "" {
		t.Fatalf("after Remove: %q, %q", b, p)
	}
}

// TestLoadIsBounded: Load reads at most maxSize bytes.
func TestLoadIsBounded(t *testing.T) {
	f := File{Dir: t.TempDir(), Name: "big"}
	if err := f.Store(bytes.Repeat([]byte("x"), maxSize+100)); err != nil {
		t.Fatal(err)
	}
	if b, _ := f.Load(); len(b) != maxSize {
		t.Errorf("Load read %d bytes, want %d", len(b), maxSize)
	}
}

// TestLoadStaysInDir: a name that leaves the directory, directly or through a link in it, is
// refused rather than read.
func TestLoadStaysInDir(t *testing.T) {
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "x"), []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "d")
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(dir, "sub", "esc")); err != nil {
		t.Skipf("symlinks: %v", err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(dir), "x"), []byte("parent"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"../x", "sub/esc/x"} {
		b, p := File{Dir: dir, Name: name}.Load()
		if b != nil || p == "" {
			t.Errorf("%s: Load = %q, %q; want refused", name, b, p)
		}
	}
}

// TestLoadRefusesDirectory: a directory where the record belongs is a problem, not a record.
func TestLoadRefusesDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "rec"), 0o700); err != nil {
		t.Fatal(err)
	}
	b, p := File{Dir: dir, Name: "rec"}.Load()
	if b != nil || !strings.Contains(p, "rec") {
		t.Errorf("Load = %q, %q; want a problem naming the file", b, p)
	}
}
