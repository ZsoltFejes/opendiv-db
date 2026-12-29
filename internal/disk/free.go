//go:build !openbsd && !netbsd

package disk

import (
	"io/fs"
	"syscall"
)

// Free returns how many bytes this user can still write to files in a folder.
func (System) Free(folder string) (int64, error) {
	var found syscall.Statfs_t
	if err := syscall.Statfs(folder, &found); err != nil {
		return 0, &fs.PathError{Op: "statfs", Path: folder, Err: err}
	}
	return int64(found.Bavail) * int64(found.Bsize), nil
}
