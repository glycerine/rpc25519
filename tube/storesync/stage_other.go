//go:build !darwin

package storesync

import "os"

// stageFile makes dst a second name for the contents of src: a hard link.
// (On macOS it is a clone instead; see stage_darwin.go.)
func stageFile(src, dst string) error {
	return os.Link(src, dst)
}
