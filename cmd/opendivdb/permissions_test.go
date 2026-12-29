//go:build unix

package main

import (
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// Without this, every user of the computer could read a database without encryption. The certificate is for everybody.
func TestOnlyTheOwnerCanReadTheDatabase(t *testing.T) {
	t.Parallel()
	main := newSystem(t, strings.Replace(mainSettings, `"certificate"`, `"for/clients"`, 1))
	serving := main.start("serve")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	main.write(main.connectWith(serving, "for/clients"), "Fruits", "apple")
	serving.stop()
	copying.waitFor("nothing can be copied")
	copying.stop()

	private := func(entry fs.DirEntry) fs.FileMode {
		if entry.IsDir() {
			return 0o700
		}
		return 0o600
	}
	expectPermissions(t, main.data(), private, 4)
	expectPermissions(t, other.data(), private, 4)
	expectPermissions(t, filepath.Join(main.folder, "for"), func(entry fs.DirEntry) fs.FileMode {
		switch {
		case entry.IsDir():
			return 0o755
		case entry.Name() == keyFileName:
			return 0o600
		}
		return 0o644
	}, 4)
}

// expectPermissions looks at the folder and everything in it, which must be at least minimum files and folders.
func expectPermissions(t *testing.T, folder string, want func(entry fs.DirEntry) fs.FileMode, minimum int) {
	t.Helper()
	count := 0
	err := filepath.WalkDir(folder, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		information, err := entry.Info()
		if err != nil {
			return err
		}
		count++
		if got := information.Mode().Perm(); got != want(entry) {
			t.Errorf("%s has the permission %v, want %v", path, got, want(entry))
		}
		return nil
	})
	if err != nil || count < minimum {
		t.Errorf("found %d files and folders, %v, want at least %d", count, err, minimum)
	}
}
