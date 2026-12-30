// Package testdamage changes a database on the drive without opening it: it damages files, like a bad sector would, and changes the list of the
// collections. Only tests use it.
package testdamage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

var (
	// InUse is what the list has of a collection that must be there. It has no ID, as if nobody had found that out.
	InUse = register.Entry{State: register.Live}
	// Begun is what the list has of a collection while it is created. Without files, there is no such collection yet, but files that arrive in
	// its folder are used.
	Begun = register.Entry{State: register.Live, IsNew: true}
)

// List changes what the list of the collections has about one of them, and writes a list if there is none. Nobody may use the database.
func List(t testing.TB, d disk.Disk, folder, collection string, entry register.Entry) {
	t.Helper()
	list, err := register.Load(d, folder)
	if err != nil {
		t.Fatal(err)
	}
	err = list.Change(func(entries map[string]register.Entry) { entries[collection] = entry })
	if err := errors.Join(err, list.Close()); err != nil {
		t.Fatal(err)
	}
}

// Collection is the folder of a collection, and what its files are encrypted with.
type Collection struct {
	// Folder must end with the name of the collection, because that is a part of the key.
	Folder string
	// EncryptionKey is empty if nothing is encrypted.
	EncryptionKey, Salt string
}

// Document changes a byte in the content of a document, in every copy that the data files and the journals have. The database can be open or
// not.
func (c Collection) Document(t testing.TB, id string) {
	t.Helper()
	count := 0
	for _, path := range append(c.files(t, datafile.Suffix), c.files(t, journal.Suffix)...) {
		content := read(t, path)
		header, err := record.DecodeHeader(content, c.keys(t))
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		codec, err := record.NewCodec(header, c.keys(t))
		if err != nil {
			t.Fatal(err)
		}
		for found := range codec.Search(content[record.HeaderSize:], record.HeaderSize) {
			if found.Kind == record.Document && found.ID == id {
				last := found.Position + found.Length - 1
				overwrite(t, path, []byte{content[last] ^ 1}, last)
				count++
			}
		}
	}
	if count == 0 {
		t.Fatalf("%s has no document %q that could be damaged", c.Folder, id)
	}
}

// DataFiles overwrites the content of all data files. If the database was closed before, so that the journal has no copy of the last writes,
// nothing can be read any more.
func (c Collection) DataFiles(t testing.TB) {
	t.Helper()
	paths := c.files(t, datafile.Suffix)
	if len(paths) == 0 {
		t.Fatalf("%s has no data file", c.Folder)
	}
	for _, path := range paths {
		overwrite(t, path, make([]byte, len(read(t, path))-record.HeaderSize), record.HeaderSize)
	}
}

func (c Collection) keys(t testing.TB) record.Keys {
	t.Helper()
	if c.EncryptionKey == "" {
		return encryption.Plain{}
	}
	keys, err := encryption.NewKeys(c.EncryptionKey, c.Salt)
	if err != nil {
		t.Fatal(err)
	}
	return keys.ForCollection(filepath.Base(c.Folder))
}

func (c Collection) files(t testing.TB, suffix string) []string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(c.Folder, "*"+suffix))
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

func read(t testing.TB, path string) []byte {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return content
}

func overwrite(t testing.TB, path string, content []byte, position int64) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(content, position); err != nil {
		t.Error(err)
	}
	if err := file.Close(); err != nil {
		t.Error(err)
	}
}
