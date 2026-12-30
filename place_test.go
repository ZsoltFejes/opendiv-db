package opendivdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

// swap puts one folder in the place of another one, and returns where that is now.
func swap(t testing.TB, path, replacement string) (away string) {
	t.Helper()
	away = path + " away"
	if err := errors.Join(os.Rename(path, away), os.Rename(replacement, path)); err != nil {
		t.Fatal(err)
	}
	return away
}

func emptyFolder(t testing.TB) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "empty")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func expectNoIdentity(t testing.TB, path string) {
	t.Helper()
	if _, err := identity.Load(path); !errors.Is(err, identity.ErrMissing) {
		t.Errorf("the other folder has an identity file: %v", err)
	}
}

func TestSourceInReplacedFolder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	database := openInside(t, disk.System{}, Config{Path: path})
	swap(t, path, emptyFolder(t))
	if _, err := database.Source(); !errors.Is(err, ErrIdentity) {
		t.Errorf("Source in an empty folder returned %v, want ErrIdentity", err)
	}
	expectNoIdentity(t, path)
}

func TestSourceOfAnotherDatabase(t *testing.T) {
	path, otherPath := filepath.Join(t.TempDir(), "db"), filepath.Join(t.TempDir(), "db")
	database := openInside(t, disk.System{}, Config{Path: path})
	other, err := openInside(t, disk.System{}, Config{Path: otherPath}).Source()
	if err != nil {
		t.Fatal(err)
	}
	swap(t, path, otherPath)
	if source, err := database.Source(); !errors.Is(err, ErrIdentity) {
		t.Errorf("Source returned %v, %v although the folder belongs to %s", source, err, other.ID())
	}
}

// swappingDisk calls swap once after something has looked at the place of the folder, listed it, or completed the list of the collections.
type swappingDisk struct {
	disk.System
	swapAfterCheck, swapAfterEntries, swapAfterList func()
}

func callOnce(function *func()) {
	if call := *function; call != nil {
		*function = nil
		call()
	}
}

func (d *swappingDisk) InPlace(path string, lock disk.Lock) (bool, error) {
	defer callOnce(&d.swapAfterCheck)
	return d.System.InPlace(path, lock)
}

func (d *swappingDisk) Entries(path string) ([]disk.Entry, error) {
	defer callOnce(&d.swapAfterEntries)
	return d.System.Entries(path)
}

func (d *swappingDisk) Rename(from, to string) error {
	if filepath.Base(to) == register.FileNames[1] {
		defer callOnce(&d.swapAfterList)
	}
	return d.System.Rename(from, to)
}

// Whoever checks the place only before cannot know which file they read.
func TestSourceDuringReplacement(t *testing.T) {
	path, otherPath := filepath.Join(t.TempDir(), "db"), filepath.Join(t.TempDir(), "db")
	if _, err := openInside(t, disk.System{}, Config{Path: otherPath}).Source(); err != nil {
		t.Fatal(err)
	}
	swapping := &swappingDisk{}
	database := openInside(t, swapping, Config{Path: path})
	away := ""
	swapping.swapAfterCheck = func() { away = swap(t, path, otherPath) }
	if _, err := database.Source(); !errors.Is(err, ErrIdentity) {
		t.Errorf("Source returned %v, want ErrIdentity", err)
	}
	if away == "" {
		t.Fatal("nobody looked at the place")
	}
	if err := errors.Join(os.Rename(path, otherPath), os.Rename(away, path)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Source(); err != nil {
		t.Errorf("with the right folder again, Source returned %v", err)
	}
}

func TestOpenReplicaDuringReplacement(t *testing.T) {
	t.Run("before the identity is created", func(t *testing.T) {
		path, replacement := filepath.Join(t.TempDir(), "db"), emptyFolder(t)
		away := ""
		swapping := &swappingDisk{swapAfterList: func() { away = swap(t, path, replacement) }}
		if _, err := openReplica(swapping, Config{Path: path}); !errors.Is(err, ErrIdentity) {
			t.Errorf("openReplica returned %v, want ErrIdentity", err)
		}
		if away == "" {
			t.Fatal("no list was written")
		}
		expectNoIdentity(t, path)
	})
	t.Run("before the identity is loaded", func(t *testing.T) {
		path, otherPath := filepath.Join(t.TempDir(), "db"), filepath.Join(t.TempDir(), "db")
		other, err := openReplica(disk.System{}, Config{Path: otherPath})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = other.Close() })
		away := ""
		swapping := &swappingDisk{swapAfterCheck: func() { away = swap(t, path, otherPath) }}
		if _, err := openReplica(swapping, Config{Path: path}); !errors.Is(err, ErrIdentity) {
			t.Errorf("openReplica returned %v, want ErrIdentity", err)
		}
		// Nothing keeps the folder in use after an error.
		if locked, err := folder.Lock(disk.System{}, away); err != nil {
			t.Error(err)
		} else if err := locked.Close(); err != nil {
			t.Error(err)
		}
	})
}

// An empty list in another folder would hide that this one has lost its own.
func TestFirstListDuringReplacement(t *testing.T) {
	for name, wanted := range map[string]access{"main copy": asMainCopy, "replica": asReplica} {
		t.Run(name, func(t *testing.T) {
			path, replacement := filepath.Join(t.TempDir(), "db"), emptyFolder(t)
			swapping := &swappingDisk{swapAfterEntries: func() { swap(t, path, replacement) }}
			if _, err := openDatabase(swapping, Config{Path: path}, wanted); !errors.Is(err, ErrIdentity) {
				t.Errorf("openDatabase returned %v, want ErrIdentity", err)
			}
			if entries, err := os.ReadDir(path); err != nil || len(entries) > 0 {
				t.Errorf("the other folder has %v, %v, want nothing", entries, err)
			}
		})
	}
}

// Whatever a new database had written when its program or the power failed, the next program can use it. If it had a collection and no list, it
// would look like one whose list was lost.
func TestNewDatabaseAfterEveryInterruption(t *testing.T) {
	useMainCopy := func(d disk.Disk, config Config) error {
		database, err := openDatabase(d, config, asMainCopy)
		if err != nil {
			return err
		}
		_, err = database.Collection("Fruits").Write("apple", 1)
		return errors.Join(err, database.Close())
	}
	useReplica := func(d disk.Disk, config Config) error {
		replica, err := openReplica(d, config)
		if err != nil {
			return err
		}
		err = replica.Store(Document{Collection: "Fruits", ID: "apple", Data: []byte("1")})
		return errors.Join(err, replica.Close())
	}
	for name, use := range map[string]func(d disk.Disk, config Config) error{"main copy": useMainCopy, "replica": useReplica} {
		for _, isPowerFailure := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, power failure %t", name, isPowerFailure), func(t *testing.T) {
				seeds := uint64(1)
				if isPowerFailure {
					seeds = 10 // Each takes something else.
				}
				for seed := range seeds {
					for operations, isDone := 0, false; !isDone; operations++ {
						d := newRandomDisk(seed)
						// The identity file is on the real disk.
						config := Config{Path: t.TempDir(), FlushWrites: true}
						// The second program is interrupted too, because a replica without an identity file removes the list first.
						for _, stopAfter := range []int{operations, operations / 2} {
							d.StopAfter(stopAfter)
							isDone = use(d, config) == nil
							if isPowerFailure {
								d.FailPower()
							} else {
								d.Restart()
							}
						}
						if err := use(d, config); err != nil {
							t.Fatalf("seed %d, stopped after %d operations and again after %d: %v", seed, operations, operations/2, err)
						}
					}
				}
			})
		}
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
	if rebuilt, err := rebuildList(swapping, Config{Path: path}); !errors.Is(err, ErrIdentity) {
		t.Errorf("rebuildList returned %+v, %v, want ErrIdentity", rebuilt, err)
	}
	if entries, err := os.ReadDir(path); err != nil || len(entries) > 0 {
		t.Errorf("the other folder has %v, %v, want nothing", entries, err)
	}
}

// A copy has the right identity file, but what is written to the open files does not arrive in it.
func TestFolderReplacedByItsCopy(t *testing.T) {
	path, replicaPath := filepath.Join(t.TempDir(), "db"), filepath.Join(t.TempDir(), "db")
	source, err := openInside(t, disk.System{}, Config{Path: path}).Source()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Advance(); err != nil {
		t.Fatal(err)
	}
	replica, err := openReplica(disk.System{}, Config{Path: replicaPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = replica.Close() })
	if err := replica.Follow("main", Position{Run: "run", Count: 1}); err != nil {
		t.Fatal(err)
	}
	for _, original := range []string{path, replicaPath} {
		if err := os.CopyFS(original+" copy", os.DirFS(original)); err != nil {
			t.Fatal(err)
		}
		swap(t, original, original+" copy")
	}
	document := Document{Collection: "Fruits", ID: "apple", Data: []byte("1")}
	for name, call := range map[string]func() error{
		"Source.Check":    source.Check,
		"Source.Advance":  func() error { _, err := source.Advance(); return err },
		"Replica.Check":   replica.Check,
		"Replica.Follow":  func() error { return replica.Follow("main", Position{Run: "run", Count: 2}) },
		"Replica.Keep":    func() error { return replica.Keep("Fruits") },
		"Replica.Release": func() error { return replica.Release("Fruits") },
		"Replica.Settle":  func() error { return replica.Settle(&DamageError{Collection: "Fruits"}) },
		"Replica.Store":   func() error { return replica.Store(document) },
		"Replica.Remove":  func() error { return replica.Remove("Fruits", "apple") },
	} {
		if err := call(); !errors.Is(err, ErrIdentity) {
			t.Errorf("%s returned %v, want ErrIdentity", name, err)
		}
	}
}
