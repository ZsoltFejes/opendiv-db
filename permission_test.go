package opendivdb_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

func TestDatabaseFolderWithoutPermission(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read and write everywhere")
	}
	for name, mode := range map[string]fs.FileMode{"no writing": 0o555, "no reading": 0o300, "nothing": 0} {
		for kind, openFolder := range map[string]func(config opendivdb.Config) error{
			"Open":        func(config opendivdb.Config) error { _, err := opendivdb.Open(config); return err },
			"OpenReplica": func(config opendivdb.Config) error { _, err := opendivdb.OpenReplica(config); return err },
		} {
			folder := t.TempDir()
			if err := os.Chmod(folder, mode); err != nil {
				t.Fatal(err)
			}
			err := openFolder(opendivdb.Config{Path: folder})
			if !errors.Is(err, fs.ErrPermission) || !strings.Contains(err.Error(), folder) {
				t.Errorf("%s: %s returned %v, want an error about the permission and the folder", name, kind, err)
			}
			if err := os.Chmod(folder, 0o755); err != nil {
				t.Fatal(err)
			}
			expectOnlyLock(t, folder)
		}
	}
}

// expectOnlyLock expects that a folder has nothing except the file that is locked, which stays after the first use.
func expectOnlyLock(t testing.TB, folder string) {
	t.Helper()
	entries, err := os.ReadDir(folder)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != ".opendivdb-database" {
			t.Errorf("%s was left behind", entry.Name())
		}
	}
}

// expectNoCollection expects that a folder has only what every database has from the start: the file that is locked, and the list of the
// collections, without which it would not open any more as soon as it has a collection.
func expectNoCollection(t testing.TB, folder string) {
	t.Helper()
	entries, err := os.ReadDir(folder)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if want := []string{register.FileNames[0], register.FileNames[1], ".opendivdb-database"}; err != nil || !slices.Equal(names, want) {
		t.Errorf("the folder has %q, %v, want %q", names, err, want)
	}
}

func TestNewDatabase(t *testing.T) {
	folder := t.TempDir()
	closeNow(t, open(t, opendivdb.Config{Path: folder}))
	expectNoCollection(t, folder)
}

// A new Linux volume has the folder lost+found, which usually only root can read.
func TestNewVolume(t *testing.T) {
	for _, mode := range []fs.FileMode{0, 0o755} {
		folder := t.TempDir()
		lostAndFound := filepath.Join(folder, "lost+found")
		writeFile(t, "a file that the system has found", lostAndFound, "#12345")
		if err := os.Chmod(lostAndFound, mode); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(lostAndFound, 0o755)
		replica := openReplica(t, opendivdb.Config{Path: folder})
		if collections, err := replica.Database().Collections(); err != nil || len(collections) != 0 {
			t.Errorf("Collections returned %v, %v, want none", collections, err)
		}
		closeNow(t, replica)
		if _, err := opendivdb.Promote(folder); err != nil {
			t.Errorf("Promote: %v", err)
		}
		database := open(t, opendivdb.Config{Path: folder, EncryptionKey: testKey})
		if _, err := database.Collection("lost+found").Write("apple", 1); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Write to lost+found returned %v, want ErrInvalidName", err)
		}
	}
}
