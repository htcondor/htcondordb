package tracing

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"syscall"

	"github.com/htcondor/golang-htcondor/droppriv"
)

// maxTokenBytes bounds the token file read; a bearer token is a few kilobytes at most.
const maxTokenBytes = 64 << 10

// ReadTokenFile reads the collector's bearer token from path with the checks HTCondor's
// read_secure_file applies to a credential (SECURE_FILE_VERIFY_OWNER | _ACCESS):
//
//   - no permission bits for group or other (mode 0600 or stricter);
//   - owned by the uid that read it. The file is opened as the daemon's own uid first and
//     re-opened as root only if that is refused, as golang-htcondor reads every credential
//     (droppriv.OpenMaybeAsRoot), so the reader is the daemon's uid or root and those are the
//     owners accepted. Anyone else owning the file could change its mode or contents.
//
// The mode and owner are taken from the open descriptor, so a file swapped after the check
// cannot be read in its place. Surrounding whitespace is trimmed; an empty token, or one with
// whitespace or control characters inside it (which cannot go in an HTTP header), is refused.
//
// Errors name the path and the problem and never include any of the file's contents.
func ReadTokenFile(path string) (string, error) {
	f, err := droppriv.OpenMaybeAsRoot(path)
	if err != nil {
		return "", fmt.Errorf("token file %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("token file %s: %w", path, err)
	}
	if err := checkTokenFileInfo(fi, os.Geteuid()); err != nil {
		return "", fmt.Errorf("token file %s: %w", path, err)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxTokenBytes+1))
	if err != nil {
		return "", fmt.Errorf("token file %s: %w", path, err)
	}
	if len(data) > maxTokenBytes {
		return "", fmt.Errorf("token file %s: larger than %d bytes", path, maxTokenBytes)
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" {
		return "", fmt.Errorf("token file %s: empty", path)
	}
	for i := 0; i < len(tok); i++ {
		if c := tok[i]; c <= ' ' || c == 0x7f {
			return "", fmt.Errorf("token file %s: token contains whitespace or control characters", path)
		}
	}
	return tok, nil
}

// checkTokenFileInfo applies the mode and owner rules of ReadTokenFile to fi for a daemon
// running as euid.
func checkTokenFileInfo(fi os.FileInfo, euid int) error {
	if !fi.Mode().IsRegular() {
		return errors.New("not a regular file")
	}
	if perm := fi.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("mode %#o grants group or other access; it must be 0600 or stricter", perm)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return errors.New("cannot determine the file's owner")
	}
	if owner := int(st.Uid); owner != euid && owner != 0 {
		return fmt.Errorf("owned by uid %d; it must be owned by root or the daemon's uid %d", owner, euid)
	}
	return nil
}
