package identity

import (
	"errors"
	"os"
	"syscall"
)

// flushFolder waits until the names in a folder are on the drive, so that a power failure cannot undo creating or renaming a
// file in it. It does nothing on file systems that cannot flush folders.
func flushFolder(folder string) error {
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
