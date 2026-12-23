package dblock

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLockExcludesSecond: a second lock on the same directory is refused while the first
// is held, and succeeds again once the first is released.
func TestLockExcludesSecond(t *testing.T) {
	dir := t.TempDir()

	release1, err := Lock(dir)
	if err != nil {
		t.Fatalf("first lock should succeed: %v", err)
	}

	// A second acquirer (a would-be second daemon) is refused with a clear message.
	if _, err := Lock(dir); err == nil {
		t.Fatal("second lock on a held directory should fail")
	} else if !strings.Contains(err.Error(), "already using") {
		t.Errorf("error should explain the double-start; got %v", err)
	}

	// After release, the directory can be locked again (a clean restart).
	release1()
	release2, err := Lock(dir)
	if err != nil {
		t.Fatalf("lock after release should succeed: %v", err)
	}
	release2()

	// The lock file is created inside the directory.
	if _, err := os.Stat(filepath.Join(dir, LockName)); err != nil {
		t.Errorf("lock file %s should exist in the dir: %v", LockName, err)
	}
}

// TestLockInMemoryNoop: an empty dir (in-memory database) needs no lock and returns a
// usable no-op release.
func TestLockInMemoryNoop(t *testing.T) {
	release, err := Lock("")
	if err != nil {
		t.Fatalf("empty dir should be a no-op, got %v", err)
	}
	if release == nil {
		t.Fatal("release must be non-nil even for the no-op case")
	}
	release() // must not panic
}
