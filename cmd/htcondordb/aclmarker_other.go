//go:build !unix

package main

import "io/fs"

// unsafeFile has no ownership to check on this platform.
func unsafeFile(fs.FileInfo) string { return "" }
