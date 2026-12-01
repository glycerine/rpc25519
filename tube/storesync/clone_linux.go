//go:build linux

package storesync

import (
	"os"

	"golang.org/x/sys/unix"
)

func init() { reflink = ficlone }

// ficlone makes dst a copy-on-write clone of src: a new file that shares
// src's data blocks until either is written (the FICLONE ioctl). It takes
// the same time whatever the size. Only some filesystems can do it: btrfs,
// and XFS made with reflink=1. On the others (ext4, XFS made with reflink=0)
// it fails, and snapshotFile copies.
func ficlone(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm())
	if err != nil {
		return err
	}
	if err = unix.IoctlFileClone(int(out.Fd()), int(in.Fd())); err != nil {
		out.Close()
		os.Remove(dst)
		return err
	}
	return out.Close()
}
