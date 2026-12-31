package opendivdb_test

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

func damageList(t testing.TB, config opendivdb.Config) {
	t.Helper()
	for _, name := range register.FileNames {
		writeFile(t, "damaged", config.Path, name)
	}
}

func removeList(t testing.TB, config opendivdb.Config) {
	t.Helper()
	for _, name := range register.FileNames {
		if err := os.Remove(filepath.Join(config.Path, name)); err != nil {
			t.Fatal(err)
		}
	}
}

// expectOnlyChanged expects that nothing but these files is different in the folder of a database. The time of the folder itself does not count,
// because whoever locks it creates a file there for a moment.
func expectOnlyChanged(t testing.TB, folder string, before map[string]string, names ...string) {
	t.Helper()
	after := contents(t, folder)
	for _, name := range append([]string{"."}, names...) {
		path := filepath.Join(folder, name)
		delete(before, path)
		delete(after, path)
	}
	if !maps.Equal(before, after) {
		t.Errorf("more than %q was changed in the folder", names)
	}
}

func TestRebuildList(t *testing.T) {
	names := []string{"Fruits", "Orders", "Vegetables"}
	for kind, config := range configurations {
		for _, isGone := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, gone %t", kind, isGone), func(t *testing.T) {
				config.Path = t.TempDir()
				database := open(t, config)
				for _, name := range names {
					write(t, database.Collection(name), "apple", 1)
				}
				closeNow(t, database)
				damageList(t, config)
				if isGone {
					removeList(t, config)
				}
				before := contents(t, config.Path)
				rebuilt, err := opendivdb.RebuildList(config)
				if err != nil || !slices.Equal(rebuilt.Collections, names) || len(rebuilt.LeftOut) > 0 {
					t.Fatalf("RebuildList returned %+v, %v, want only %q", rebuilt, err, names)
				}
				expectOnlyChanged(t, config.Path, before, register.FileNames[:]...)

				database = open(t, config)
				states, err := database.Collections()
				if err != nil || len(states) != len(names) {
					t.Errorf("Collections returned %v, %v, want %q", states, err, names)
				}
				for _, state := range states {
					if state.Err != nil {
						t.Errorf("%s cannot be used: %v", state.Name, state.Err)
					}
					read(t, database.Collection(state.Name), "apple")
				}
			})
		}
	}
}

// A single copied folder is enough to show that the key of its database is right, so only LeftOut tells that it is the wrong one.
func TestRebuildListWithKeyOfAnotherDatabase(t *testing.T) {
	own := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
	database := open(t, own)
	for _, name := range []string{"Fruits", "Orders"} {
		write(t, database.Collection(name), "apple", 1)
	}
	closeNow(t, database)
	other := opendivdb.Config{Path: t.TempDir(), EncryptionKey: otherKey}
	otherDatabase := open(t, other)
	write(t, otherDatabase.Collection("Imported"), "apple", 1)
	closeNow(t, otherDatabase)
	if err := os.CopyFS(filepath.Join(own.Path, "Imported"), os.DirFS(filepath.Join(other.Path, "Imported"))); err != nil {
		t.Fatal(err)
	}
	damageList(t, own)

	expect := func(key string, collections, leftOut []string) {
		t.Helper()
		rebuilt, err := opendivdb.RebuildList(opendivdb.Config{Path: own.Path, EncryptionKey: key})
		if err != nil || !slices.Equal(rebuilt.Collections, collections) {
			t.Errorf("RebuildList returned %q, %v, want %q", rebuilt.Collections, err, collections)
		}
		isLeftOut := func(state opendivdb.CollectionState, name string) bool {
			return state.Name == name && errors.Is(state.Err, opendivdb.ErrUnavailable) && errors.Is(state.Err, opendivdb.ErrWrongKey)
		}
		if !slices.EqualFunc(rebuilt.LeftOut, leftOut, isLeftOut) {
			t.Errorf("RebuildList left out %v, want %q with ErrWrongKey", rebuilt.LeftOut, leftOut)
		}
	}
	expect(otherKey, []string{"Imported"}, []string{"Fruits", "Orders"})
	if _, err := opendivdb.RebuildList(own); !errors.Is(err, opendivdb.ErrListReadable) {
		t.Errorf("with the right key, RebuildList returned %v, want ErrListReadable", err)
	}
	removeList(t, own)
	expect(testKey, []string{"Fruits", "Orders"}, []string{"Imported"})
}

func TestRebuildListRefuses(t *testing.T) {
	for name, test := range map[string]struct {
		prepare func(t *testing.T, config *opendivdb.Config)
		want    error
	}{
		"the key is wrong": {func(t *testing.T, config *opendivdb.Config) {
			damageList(t, *config)
			config.EncryptionKey = otherKey
		}, opendivdb.ErrWrongKey},
		"the database is open": {func(t *testing.T, config *opendivdb.Config) {
			open(t, *config)
			damageList(t, *config)
		}, opendivdb.ErrInUse},
	} {
		t.Run(name, func(t *testing.T) {
			config := opendivdb.Config{Path: t.TempDir(), EncryptionKey: testKey}
			create(t, config)
			test.prepare(t, &config)
			before := contents(t, config.Path)
			rebuilt, err := opendivdb.RebuildList(config)
			if !errors.Is(err, test.want) || rebuilt.Collections != nil || rebuilt.LeftOut != nil {
				t.Errorf("RebuildList returned %+v, %v, want only %v", rebuilt, err, test.want)
			}
			expectOnlyChanged(t, config.Path, before)
		})
	}
}

func TestRebuildListWithoutFolder(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := opendivdb.RebuildList(opendivdb.Config{Path: missing}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("RebuildList returned %v, want ErrNotExist", err)
	}
	if _, err := os.Stat(missing); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the folder was created: %v", err)
	}
}
