package storage

import (
	"io/fs"
	"syscall"
	"testing"
)

// A program must be able to open a database on a full disk, because it can still read and delete documents.
func TestOnlyMissingPermissionsMatter(t *testing.T) {
	for cause, matters := range map[error]bool{
		syscall.EACCES: true, syscall.EPERM: true, syscall.EROFS: true, syscall.ENOSPC: false, syscall.EIO: false,
	} {
		if err := permissionError(&fs.PathError{Op: "open", Path: "database", Err: cause}); (err != nil) != matters {
			t.Errorf("permissionError(%v) returned %v", cause, err)
		}
	}
}
