package main

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

// damageList leaves no file of the list of the collections that can be read.
func (s *system) damageList() {
	s.Helper()
	for _, name := range register.FileNames {
		writeFile(s.T, "damaged", s.data(), name)
	}
}

// copyFromOther copies a collection into the folder of a system from a database with another key.
func (s *system) copyFromOther(collection string) {
	s.Helper()
	other := s.TempDir()
	database, err := opendivdb.Open(opendivdb.Config{Path: other, EncryptionKey: "the encryption key of another database"})
	if err != nil {
		s.Fatal(err)
	}
	_, err = database.Collection(collection).Write("apple", testContent)
	if err := errors.Join(err, database.Close(), os.CopyFS(filepath.Join(s.data(), collection), os.DirFS(filepath.Join(other, collection)))); err != nil {
		s.Fatal(err)
	}
}

func TestRebuildList(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	for _, name := range []string{"Fruits", "Guests", "Herbs"} {
		main.writeDirectly(name, "apple")
	}
	main.copyFromOther("Another key")
	err := errors.Join(
		os.Rename(filepath.Join(main.data(), "Guests"), filepath.Join(main.data(), "Renamed")),
		os.Symlink(filepath.Join(main.folder, "nowhere"), filepath.Join(main.data(), "link.tmp")),
	)
	if err != nil {
		t.Fatal(err)
	}
	main.damageList()
	serving := main.start("serve")
	serving.expectEnd(1)
	serving.waitFor("opendivdb: ", "the list of the collections is damaged")

	rebuilding := main.start("rebuild-list")
	rebuilding.expectEnd(0)
	want := `The list of the collections was written again.

These collections are in it:
- "Fruits"
- "Herbs"

These folders are NOT in it:
- collection "Another key": collection is unavailable: reading header of 0000000004.journal: the file has another encryption key
- collection "Renamed": collection is unavailable: reading header of 0000000004.journal: the files belong to a collection with another name, so somebody exchanged or renamed the folders
- collection "link.tmp": collection is unavailable: reading folder: open: no such file or directory

What to do about these folders before you start the database:
- Another name: if the folder was renamed, give it its old name back. If there is a folder with that name already, this one can be an old copy,
  so do not put it in the place of the other one. Move it away.
- Another encryption key: if the folder is from another database, move it away. If it is your own collection, the key or the salt is the wrong
  one. Correct that.
- A folder that cannot be read usually belongs to the operating system or to another program, and can stay as it is. If it is your own
  collection, make it readable.

What to check before you start the database:
- Compare the names with what you expect. A collection whose folder is missing or empty is not named here, and nothing reports it any more.
  If you have the folder, put it back.
- Collections that were deleted are in use again if their files are still there.
- If you put a folder back, gave one its old name, made one readable, or corrected the key or the salt, move .opendivdb-collections-1 and
  .opendivdb-collections-2 away, and run "opendivdb rebuild-list" again.
- On the main copy, start the live backup again only when no collection is missing. In the folder of a backup, a collection can be missing:
  "opendivdb backup" copies it again.
`
	if printed := rebuilding.String(); printed != want {
		t.Errorf("the command printed\n%s\nwant\n%s", printed, want)
	}
	main.expectApple()
}

// Whoever has no list that can be used must learn why, and that it is about neither the key of the backup nor a single collection.
func TestListCannotBeUsed(t *testing.T) {
	t.Parallel()
	const rebuild = `"opendivdb rebuild-list" or RebuildList writes it again`
	main, other := newSystem(t, mainSettings), newSystem(t, mainSettings+"  main: \"localhost:7400\"\n")
	main.writeDirectly("Fruits", "apple")
	replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: other.data(), EncryptionKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	err = replica.Store(opendivdb.Document{Collection: "Fruits", ID: "apple", Data: []byte(`"` + testContent + `"`)})
	if err := errors.Join(err, replica.Close()); err != nil {
		t.Fatal(err)
	}
	systems := map[string]*system{"serve": main, "backup": other, "promote": other}
	expectProblem := func(problem, advice string, commands ...string) {
		t.Helper()
		for _, command := range commands {
			used := systems[command]
			refused := used.start(command)
			refused.expectEnd(1)
			refused.waitFor("opendivdb: the folder in database.path cannot be used: ", problem, advice)
			for _, unwanted := range []string{used.data(), testKey, "backup.key_file", opendivdb.ErrUnavailable.Error()} {
				refused.expectNone(unwanted)
			}
		}
	}
	removeLists := func() {
		t.Helper()
		for _, name := range register.FileNames {
			if err := errors.Join(os.Remove(filepath.Join(main.data(), name)), os.Remove(filepath.Join(other.data(), name))); err != nil {
				t.Fatal(err)
			}
		}
	}
	removeLists()
	expectProblem("the list of the collections is missing", rebuild, "serve", "backup", "promote")
	main.damageList()
	other.damageList()
	expectProblem("the list of the collections is damaged", rebuild, "serve", "backup", "promote")
	removeLists()
	newer := map[string]register.Entry{"Fruits": {State: "a state of a newer version"}}
	if err := errors.Join(register.Create(disk.System{}, main.data(), newer), register.Create(disk.System{}, other.data(), newer)); err != nil {
		t.Fatal(err)
	}
	expectProblem(register.ErrNewerVersion.Error(), "a state of a newer version", "serve", "backup", "promote")
	removeLists()
	for _, used := range systems {
		if err := errors.Join(os.RemoveAll(filepath.Join(used.data(), "Fruits")), os.Symlink("nowhere", filepath.Join(used.data(), "Fruits"))); err != nil {
			t.Fatal(err)
		}
	}
	expectProblem("nobody can say whether \"Fruits\" is a collection", "mounting its volume", "serve", "backup")
}

// A backup copies what is missing again, so nothing has to come from elsewhere.
func TestRebuildListOfBackup(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	main.writeDirectly("Fruits", "apple")
	main.writeDirectly("Herbs", "basil")
	serving := main.serve()
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time", "not_copied=0")
	copying.stop()
	other.damageList()
	if err := os.RemoveAll(filepath.Join(other.data(), "Fruits")); err != nil {
		t.Fatal(err)
	}
	rebuilding := other.start("rebuild-list")
	rebuilding.expectEnd(0)
	rebuilding.waitFor(`"Herbs"`)
	copying = other.start("backup")
	copying.waitFor("up to date for the first time", "not_copied=0")
	copying.stop()
	other.start("promote").expectEnd(0)
	other.expectApple()
}

func TestRebuildListWithoutCollections(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	main.use(func(*opendivdb.Database) {})
	main.damageList()
	rebuilding := main.start("rebuild-list")
	rebuilding.expectEnd(0)
	rebuilding.waitFor("NO collection was found", "database.path is wrong", "a volume is away")
	rebuilding.expectNone("in it:")
	rebuilding.expectNone("these folders")
	rebuilding.waitFor("Compare the names")
}

// The path is right if there are files of a collection.
func TestRebuildListWithOnlyLeftOutFolders(t *testing.T) {
	leftOut := []opendivdb.CollectionState{{Name: "Renamed", Err: errors.New("another name")}}
	notes := rebuiltNotes(opendivdb.RebuiltList{LeftOut: leftOut}, databaseFolder{})
	if !strings.Contains(notes, "NO collection is in it") || !strings.Contains(notes, "another name") || strings.Contains(notes, "database.path") {
		t.Errorf("the notes are %q", notes)
	}
}

// The list is there then, so the next attempt would be refused.
func TestRebuildListCannotPrint(t *testing.T) {
	folder := t.TempDir()
	if err := os.Mkdir(filepath.Join(folder, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	file := writeFile(t, "database:\n  path: data\n  encrypted: false\n", folder, "opendivdb.yml")
	reader, output := io.Pipe()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	err := run([]string{"rebuild-list", "--config", file}, output)
	checkError(t, err, "the list of the collections was written", register.FileNames[0], register.FileNames[1], io.ErrClosedPipe.Error())
}

// newerIdentity is an identity file with a format that this version does not know.
func newerIdentity(t testing.TB) string {
	t.Helper()
	const placeOfChecksum = 8192
	var body bytes.Buffer
	if err := gob.NewEncoder(&body).Encode(struct{ Version int }{1000}); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%s%x%s", make([]byte, placeOfChecksum), sha256.Sum256(body.Bytes()), body.Bytes())
}

func TestRebuildListRefuses(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct {
		// prepare is called first. What block does is undone before the files are compared.
		prepare, block, undo func(s *system) error
		key                  string
		wanted               []string
	}{
		"the list can be read": {
			prepare: func(s *system) error {
				_, err := opendivdb.RebuildList(opendivdb.Config{Path: s.data(), EncryptionKey: testKey})
				return err
			},
			wanted: []string{"the folder in database.path was not changed", "run it again", register.FileNames[0], register.FileNames[1], opendivdb.ErrListReadable.Error()},
		},
		"the key is wrong": {
			key:    "another key, also for documents",
			wanted: []string{"database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "OPENDIVDB_SALT", opendivdb.ErrWrongKey.Error(), `collection "Fruits"`},
		},
		"there is no folder": {
			block:  func(s *system) error { return os.Rename(s.data(), s.data()+" moved") },
			undo:   func(s *system) error { return os.Rename(s.data()+" moved", s.data()) },
			wanted: []string{"cannot be used", "finding database folder", "no such file"},
		},
		"a newer version wrote the identity file": {
			prepare: func(s *system) error { writeFile(s.T, newerIdentity(s.T), s.data(), ".opendivdb-identity"); return nil },
			wanted:  []string{"cannot be used", opendivdb.ErrIdentity.Error(), "newer version"},
		},
		"a link leads nowhere": {
			block: func(s *system) error {
				return os.Symlink(filepath.Join(s.folder, "nowhere"), filepath.Join(s.data(), "Volume"))
			},
			undo:   func(s *system) error { return os.Remove(filepath.Join(s.data(), "Volume")) },
			wanted: []string{"cannot be used", `"Volume"`, "no such file"},
		},
		"no permission for a collection": {
			block:  func(s *system) error { return os.Chmod(filepath.Join(s.data(), "Fruits"), 0) },
			undo:   func(s *system) error { return os.Chmod(filepath.Join(s.data(), "Fruits"), 0o700) },
			wanted: []string{"cannot be used", `"Fruits"`, fs.ErrPermission.Error()},
		},
		"no permission for the database": {
			block:  func(s *system) error { return os.Chmod(s.data(), 0) },
			undo:   func(s *system) error { return os.Chmod(s.data(), 0o700) },
			wanted: []string{"cannot be used", "locking database folder", fs.ErrPermission.Error()},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if slices.Contains(test.wanted, fs.ErrPermission.Error()) && os.Geteuid() == 0 {
				t.Skip("root can read and write everywhere")
			}
			main := newSystem(t, mainSettings)
			main.writeDirectly("Fruits", "apple")
			main.damageList()
			do := func(step func(s *system) error) {
				if step == nil {
					return
				}
				if err := step(main); err != nil {
					t.Fatal(err)
				}
			}
			do(test.prepare)
			before := fmt.Sprint(allFiles(t, main.folder))
			do(test.block)
			key := cmp.Or(test.key, testKey)
			refused := main.startWith("rebuild-list", "OPENDIVDB_ENCRYPTION_KEY="+key)
			refused.expectEnd(1)
			do(test.undo)
			refused.waitFor(append(test.wanted, "opendivdb: ", "database.path")...)
			refused.expectNone(main.folder)
			refused.expectNone(key)
			if after := fmt.Sprint(allFiles(t, main.folder)); after != before {
				t.Errorf("the files changed from\n%s\nto\n%s", before, after)
			}
		})
	}
}

// The file .opendivdb-identity is not damaged then, and nobody must be told that it is.
func TestReplacedFolder(t *testing.T) {
	replaced := fmt.Errorf("%w: %w: %w", opendivdb.ErrIdentity, opendivdb.ErrUnavailable, folder.ErrReplaced)
	for _, err := range []error{rebuildProblem(replaced, databaseFolder{}), folderProblem(replaced)} {
		checkError(t, err, "the folder in database.path cannot be used", folder.ErrReplaced.Error())
		checkNotShown(t, err, "damaged")
	}
}
