//go:build unix

package main

import (
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// TestFinalMarkerNotAFIFO: a FIFO in the marker's place is refused without being opened, so
// loading the marker does not wait on it.
func TestFinalMarkerNotAFIFO(t *testing.T) {
	dir := t.TempDir()
	if err := syscall.Mkfifo(filepath.Join(dir, aclMarkerFile), 0o600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	m := newFinalMarker(dir, aclMarkerFile)
	done := make(chan string, 1)
	go func() {
		n, p := m.load()
		if n != "" {
			p = "loaded " + n
		}
		done <- p
	}()
	select {
	case p := <-done:
		if p == "" {
			t.Error("a FIFO was taken as the marker")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("loading the marker waited on a FIFO")
	}
}
