//go:build darwin

package storesync

import "golang.org/x/sys/unix"

func init() { reflink = clonefile }

// clonefile makes dst a copy-on-write clone of src: a new file that shares
// src's data blocks until either is written. It takes the same time whatever
// the size. APFS can do it; on a volume that cannot it fails, and
// snapshotFile copies.
func clonefile(src, dst string) error {
	return unix.Clonefile(src, dst, 0)
}
