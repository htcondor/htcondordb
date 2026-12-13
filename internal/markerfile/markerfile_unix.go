//go:build unix

package markerfile

import (
	"io/fs"
	"os"
	"syscall"
)

// openFlags open the file without following a symbolic link or waiting on a FIFO.
const openFlags = syscall.O_NOFOLLOW | syscall.O_NONBLOCK

// unsafeFile says why a file cannot be trusted, or "": it must belong to the daemon's user and be
// neither readable nor writable by anyone else.
func unsafeFile(fi fs.FileInfo) string {
	if fi.Mode().Perm()&0o077 != 0 {
		return "is readable or writable by other users"
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && int(st.Uid) != os.Geteuid() {
		return "is not owned by the daemon's user"
	}
	return ""
}
