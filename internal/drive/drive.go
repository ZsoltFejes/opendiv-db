// Package drive makes sure that changes to folders are on the drive.
package drive

import (
	"errors"
	"os"
	"runtime"
	"syscall"
)

// FlushFolder waits until the names in a folder are on the drive, so that a power failure cannot undo creating or renaming a
// file in it. It does nothing where folders cannot be flushed: on Windows and with some file systems.
func FlushFolder(folder string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	opened, err := os.Open(folder)
	if err != nil {
		return err
	}
	err = opened.Sync()
	if errors.Is(err, syscall.EINVAL) || errors.Is(err, errors.ErrUnsupported) {
		err = nil
	}
	return errors.Join(err, opened.Close())
}
