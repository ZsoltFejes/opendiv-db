package opendivdb_test

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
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
			if entries, err := os.ReadDir(folder); err != nil || len(entries) != 0 {
				t.Errorf("%s: %s left %v behind, %v", name, kind, entries, err)
			}
		}
	}
}

func TestOpenLeavesNoFile(t *testing.T) {
	folder := t.TempDir()
	open(t, opendivdb.Config{Path: folder})
	if entries, err := os.ReadDir(folder); err != nil || len(entries) != 0 {
		t.Errorf("Open left %v behind, %v", entries, err)
	}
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
		if err := opendivdb.Promote(folder); err != nil {
			t.Errorf("Promote: %v", err)
		}
		database := open(t, opendivdb.Config{Path: folder, EncryptionKey: testKey})
		if _, err := database.Collection("lost+found").Write("apple", 1); !errors.Is(err, opendivdb.ErrInvalidName) {
			t.Errorf("Write to lost+found returned %v, want ErrInvalidName", err)
		}
	}
}
