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
//   - owned by the uid that read it.
//
// A credential is read as root, and only as root, whenever the process can become root: under
// condor_master the daemon runs with its effective uid lowered and root as its real and saved
// uid, and droppriv.OpenAsRoot raises the effective uid for the open alone. It never tries the
// daemon's own uid first. Only a process that cannot become root at all (an unprivileged
// container, a developer running the binary by hand) reads as itself, because there is no other
// identity to read as. The owner check follows the reader: root when the process can become
// root, the process's own uid otherwise. A token owned by the daemon's uid on a privileged host
// is refused -- the daemon itself could rewrite it.
//
// The mode and owner are taken from the open descriptor, so a file swapped after the check
// cannot be read in its place. Surrounding whitespace is trimmed; an empty token, or one with
// whitespace or control characters inside it (which cannot go in an HTTP header), is refused.
//
// Errors name the path and the problem and never include any of the file's contents.
func ReadTokenFile(path string) (string, error) {
	f, err := droppriv.OpenAsRoot(path)
	if err != nil {
		return "", fmt.Errorf("token file %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("token file %s: %w", path, err)
	}
	if err := checkTokenFileInfo(fi, requiredOwner(os.Getuid(), os.Geteuid())); err != nil {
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

// requiredOwner is the uid a credential must be owned by for a process with real uid ruid and
// effective uid euid: root if the process can become root (either uid is root -- under
// condor_master the real uid stays 0 while the effective uid is lowered), since OpenAsRoot then
// reads as root; otherwise the process's own effective uid, the only identity it can read as.
func requiredOwner(ruid, euid int) int {
	if ruid == 0 || euid == 0 {
		return 0
	}
	return euid
}

// checkTokenFileInfo applies the mode and owner rules of ReadTokenFile to fi; owner is the uid
// the file must be owned by (requiredOwner).
func checkTokenFileInfo(fi os.FileInfo, owner int) error {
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
	if got := int(st.Uid); got != owner {
		if owner == 0 {
			return fmt.Errorf("owned by uid %d; it must be owned by root, which reads it", got)
		}
		return fmt.Errorf("owned by uid %d; it must be owned by uid %d, which reads it", got, owner)
	}
	return nil
}
