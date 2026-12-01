//go:build darwin

package storesync

import (
	"os"

	"golang.org/x/sys/unix"
)

// stageFile makes dst a second name for the contents of src. On APFS a hard
// link is slow: the two names become sibling inodes whose metadata the
// filesystem keeps in step (see jsync/clone_darwin.go). A clone shares the
// data blocks copy-on-write and nothing else, which is all staging needs.
// On a volume that cannot clone, fall back to a hard link.
func stageFile(src, dst string) error {
	if err := unix.Clonefile(src, dst, 0); err == nil {
		return nil
	}
	return os.Link(src, dst)
}
