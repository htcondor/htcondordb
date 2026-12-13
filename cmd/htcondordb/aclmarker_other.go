//go:build !unix

package main

import "io/fs"

// markerOpenFlags adds nothing here; the opened file's type is still checked.
const markerOpenFlags = 0

// unsafeFile has no ownership to check on this platform.
func unsafeFile(fs.FileInfo) string { return "" }
