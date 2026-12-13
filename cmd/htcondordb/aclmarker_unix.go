//go:build unix

package main

import (
	"io/fs"
	"os"
	"syscall"
)

// markerOpenFlags open the marker without following a symbolic link or waiting on a FIFO.
const markerOpenFlags = syscall.O_NOFOLLOW | syscall.O_NONBLOCK

// unsafeFile says why a marker file cannot be trusted, or "": it must belong to the daemon's user
// and be neither readable nor writable by anyone else.
func unsafeFile(fi fs.FileInfo) string {
	if fi.Mode().Perm()&0o077 != 0 {
		return "is readable or writable by other users"
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != os.Geteuid() {
		return "is not owned by the daemon's user"
	}
	return ""
}
