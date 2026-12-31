package opendivdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

// swap puts one folder in the place of another one.
func swap(t testing.TB, path, replacement string) {
	t.Helper()
	if err := errors.Join(os.Rename(path, path+" away"), os.Rename(replacement, path)); err != nil {
		t.Fatal(err)
	}
}

func emptyFolder(t testing.TB) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "empty")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// swappingDisk calls swapAfterEntries once after something has listed the folder.
type swappingDisk struct {
	disk.System
	swapAfterEntries func()
}

func (d *swappingDisk) Entries(path string) ([]disk.Entry, error) {
	if swap := d.swapAfterEntries; swap != nil {
		d.swapAfterEntries = nil
		defer swap()
	}
	return d.System.Entries(path)
}

// An empty list in another folder would hide that this one has lost its own.
func TestFirstListDuringReplacement(t *testing.T) {
	path, replacement := filepath.Join(t.TempDir(), "db"), emptyFolder(t)
	swapping := &swappingDisk{swapAfterEntries: func() { swap(t, path, replacement) }}
	if _, err := openDatabase(swapping, Config{Path: path}); !errors.Is(err, ErrUnavailable) || !errors.Is(err, folder.ErrReplaced) {
		t.Errorf("openDatabase returned %v, want ErrUnavailable because the folder was replaced", err)
	}
	if entries, err := os.ReadDir(path); err != nil || len(entries) > 0 {
		t.Errorf("the other folder has %v, %v, want nothing", entries, err)
	}
}

// Whatever a new database had written when its program or the power failed, the next program can use it. If it had a collection and no list, it
// would look like one whose list was lost.
func TestNewDatabaseAfterEveryInterruption(t *testing.T) {
	use := func(d disk.Disk) error {
		database, err := openDatabase(d, Config{Path: "/db", FlushWrites: true})
		if err != nil {
			return err
		}
		_, err = database.Collection("Fruits").Write("apple", 1)
		return errors.Join(err, database.Close())
	}
	for _, isPowerFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("power failure %t", isPowerFailure), func(t *testing.T) {
			seeds := uint64(1)
			if isPowerFailure {
				seeds = 10 // Each takes something else.
			}
			for seed := range seeds {
				for operations, isDone := 0, false; !isDone; operations++ {
					d := newRandomDisk(seed)
					// The second program is interrupted too, while it goes on with what the first one left.
					for _, stopAfter := range []int{operations, operations / 2} {
						d.StopAfter(stopAfter)
						isDone = use(d) == nil
						if isPowerFailure {
							d.FailPower()
						} else {
							d.Restart()
						}
					}
					if err := use(d); err != nil {
						t.Fatalf("seed %d, stopped after %d operations and again after %d: %v", seed, operations, operations/2, err)
					}
				}
			}
		})
	}
}

// What was found in one folder must not become the list of another one.
func TestRebuildListDuringReplacement(t *testing.T) {
	path, replacement := filepath.Join(t.TempDir(), "db"), emptyFolder(t)
	if err := openInside(t, disk.System{}, Config{Path: path}).Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range register.FileNames {
		if err := os.WriteFile(filepath.Join(path, name), []byte("damaged"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	swapping := &swappingDisk{swapAfterEntries: func() { swap(t, path, replacement) }}
	if rebuilt, err := rebuildList(swapping, Config{Path: path}); !errors.Is(err, ErrUnavailable) || !errors.Is(err, folder.ErrReplaced) {
		t.Errorf("rebuildList returned %+v, %v, want ErrUnavailable because the folder was replaced", rebuilt, err)
	}
	if entries, err := os.ReadDir(path); err != nil || len(entries) > 0 {
		t.Errorf("the other folder has %v, %v, want nothing", entries, err)
	}
}
