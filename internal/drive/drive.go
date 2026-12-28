// Package drive makes sure that changes to folders are on the drive.
package drive

import (
	"errors"
	"os"
	"runtime"
)

// FlushFolder waits until the names in a folder are on the drive, so that a power failure cannot undo creating or renaming a
// file in it. It does nothing on Windows, where folders cannot be flushed.
func FlushFolder(folder string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	opened, err := os.Open(folder)
	if err != nil {
		return err
	}
	return errors.Join(opened.Sync(), opened.Close())
}
