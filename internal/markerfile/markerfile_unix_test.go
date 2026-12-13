//go:build unix

package markerfile

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// loadWithin runs Load, failing the test if it has not returned within a bound.
func loadWithin(t *testing.T, f File) ([]byte, string) {
	t.Helper()
	type result struct {
		b []byte
		p string
	}
	done := make(chan result, 1)
	go func() {
		b, p := f.Load()
		done <- result{b, p}
	}()
	select {
	case r := <-done:
		return r.b, r.p
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: Load did not return", f.Name)
		return nil, ""
	}
}

// TestLoadRefusesWhatIsNotThisDaemonsFile: a symbolic link, a FIFO and a file other users can read
// are each refused, and none of them blocks Load.
func TestLoadRefusesWhatIsNotThisDaemonsFile(t *testing.T) {
	dir := t.TempDir()
	regular := filepath.Join(dir, "real")
	if err := os.WriteFile(regular, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(regular, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(dir, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "wide"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "wide"), 0o644); err != nil {
		t.Fatal(err)
	}
	if b, p := loadWithin(t, File{Dir: dir, Name: "real"}); string(b) != "x" || p != "" {
		t.Fatalf("real: %q, %q", b, p)
	}
	for _, name := range []string{"link", "fifo", "wide"} {
		if b, p := loadWithin(t, File{Dir: dir, Name: name}); b != nil || p == "" {
			t.Errorf("%s: Load = %q, %q; want refused", name, b, p)
		}
	}
}

// TestStoreIsPrivate: a stored record is open to the daemon's user only.
func TestStoreIsPrivate(t *testing.T) {
	dir := t.TempDir()
	if err := (File{Dir: dir, Name: "rec"}).Store([]byte("x")); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Lstat(filepath.Join(dir, "rec"))
	if err != nil {
		t.Fatal(err)
	}
	if !fi.Mode().IsRegular() || fi.Mode().Perm()&0o077 != 0 {
		t.Errorf("stored record mode %v", fi.Mode())
	}
}
