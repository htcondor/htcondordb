// Package markerfile keeps a small record in a file of a daemon's own directory, safely: written
// through an os.Root by an exclusively created temporary file that is synced and renamed into
// place, and read only when the file is a regular file owned by the daemon's user and open to no
// one else, judged on the file that was opened.
package markerfile

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
)

// maxSize bounds what Load reads.
const maxSize = 64 << 10

// File is one record file, name in dir.
type File struct {
	Dir  string
	Name string
}

// Load returns the file's contents; nil with no problem when it does not exist, and a problem
// when it exists but cannot be used.
func (f File) Load() (data []byte, problem string) {
	root, err := os.OpenRoot(f.Dir)
	if err != nil {
		return nil, fmt.Sprintf("opening %s: %v", f.Dir, err)
	}
	defer func() { _ = root.Close() }()
	// Opened without following a link or waiting on a FIFO, then judged by what was opened: a
	// file swapped in between a check and an open is the file checked.
	fh, err := root.OpenFile(f.Name, os.O_RDONLY|openFlags, 0)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, ""
	case err != nil:
		return nil, fmt.Sprintf("%s: %v", f.Name, err)
	}
	defer func() { _ = fh.Close() }()
	fi, err := fh.Stat()
	switch {
	case err != nil:
		return nil, fmt.Sprintf("%s: %v", f.Name, err)
	case !fi.Mode().IsRegular():
		return nil, fmt.Sprintf("%s is not a regular file", f.Name)
	}
	if why := unsafeFile(fi); why != "" {
		return nil, f.Name + " " + why
	}
	b, err := io.ReadAll(io.LimitReader(fh, maxSize))
	if err != nil {
		return nil, fmt.Sprintf("%s: %v", f.Name, err)
	}
	return b, ""
}

// Store replaces the file with data.
func (f File) Store(data []byte) error {
	root, err := os.OpenRoot(f.Dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	suffix := make([]byte, 6)
	if _, err := rand.Read(suffix); err != nil {
		return err
	}
	tmp := f.Name + ".tmp-" + hex.EncodeToString(suffix)
	fh, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("writing %s: %w", f.Name, err)
	}
	_, werr := fh.Write(data)
	if werr == nil {
		werr = fh.Sync()
	}
	if cerr := fh.Close(); werr == nil {
		werr = cerr
	}
	if werr == nil {
		werr = root.Rename(tmp, f.Name)
	}
	if werr != nil {
		_ = root.Remove(tmp)
		return fmt.Errorf("writing %s: %w", f.Name, werr)
	}
	return syncDir(root, f.Dir)
}

// Remove deletes the file, if it exists.
func (f File) Remove() error {
	root, err := os.OpenRoot(f.Dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	if err := root.Remove(f.Name); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return syncDir(root, f.Dir)
}

func syncDir(root *os.Root, dir string) error {
	d, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("syncing %s: %w", dir, err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("syncing %s: %w", dir, err)
	}
	return nil
}
