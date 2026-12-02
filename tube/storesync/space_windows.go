package storesync

import "golang.org/x/sys/windows"

func init() { freeSpace = diskFree }

// diskFree is what this process's user may still write to the volume that
// holds dir.
func diskFree(dir string) (int64, error) {
	path, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return 0, err
	}
	var free, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(path, &free, &total, &totalFree); err != nil {
		return 0, err
	}
	return int64(free), nil
}
