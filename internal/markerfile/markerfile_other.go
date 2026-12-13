//go:build !unix

package markerfile

import "io/fs"

// openFlags adds nothing here; the opened file's type is still checked.
const openFlags = 0

// unsafeFile has no ownership to check on this platform.
func unsafeFile(fs.FileInfo) string { return "" }
