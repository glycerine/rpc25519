//go:build linux || darwin || freebsd

package storesync

import "golang.org/x/sys/unix"

func init() { freeSpace = statfsFree }

// statfsFree is what a process without privileges may still write to the
// filesystem that holds dir.
func statfsFree(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}
