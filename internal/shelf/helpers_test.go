package shelf_test

import (
	"errors"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

const folder = "db/Orders"

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newDisk(t testing.TB) *simulated.Disk {
	t.Helper()
	d := simulated.New(rand.New(rand.NewPCG(1, 1)))
	check(t, d.CreateFolder("db"))
	check(t, d.FlushFolder(""))
	return d
}

func plain() shelf.Settings { return shelf.Settings{Keys: encryption.Plain{}} }

func flushing() shelf.Settings { return shelf.Settings{Keys: encryption.Plain{}, FlushWrites: true} }

func open(t testing.TB, d disk.Disk, settings shelf.Settings) *shelf.Shelf {
	t.Helper()
	opened, err := shelf.Open(d, folder, settings)
	check(t, err)
	return opened
}

func write(t testing.TB, s *shelf.Shelf, id, data string) {
	t.Helper()
	if _, err := s.Write(id, []byte(data)); err != nil {
		t.Fatal(err)
	}
}

// contents returns the data of all documents, by scanning.
func contents(t testing.TB, s *shelf.Shelf) map[string]string {
	t.Helper()
	found := map[string]string{}
	check(t, s.Scan(func() error { return nil }, func(document shelf.Document) error {
		found[document.ID] = string(document.Data)
		return nil
	}))
	return found
}

// files returns the paths of the files whose names have an ending.
func files(t testing.TB, d disk.Disk, ending string) []string {
	t.Helper()
	entries, err := d.Entries(folder)
	check(t, err)
	var paths []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name, ending) {
			paths = append(paths, folder+"/"+entry.Name)
		}
	}
	return paths
}

// journalRecords returns the records of the only journal.
func journalRecords(t testing.TB, d disk.Disk) []record.Record {
	t.Helper()
	for number := range uint64(100) {
		content, err := journal.Read(d, folder, number, encryption.Plain{})
		if err == nil {
			return content.Records
		}
	}
	t.Fatal("there is no journal")
	return nil
}

// flushHook calls a function before each flush of a file.
type flushHook struct {
	disk.Disk
	before func(path string) error
}

type hookedFile struct {
	disk.File
	path string
	hook *flushHook
}

func (h *flushHook) wrap(path string, file disk.File, err error) (disk.File, error) {
	if err != nil {
		return nil, err
	}
	return hookedFile{file, path, h}, nil
}

func (h *flushHook) Create(path string) (disk.File, error) {
	file, err := h.Disk.Create(path)
	return h.wrap(path, file, err)
}

func (h *flushHook) Open(path string) (disk.File, error) {
	file, err := h.Disk.Open(path)
	return h.wrap(path, file, err)
}

func (f hookedFile) Flush() error {
	if f.hook.before != nil {
		if err := f.hook.before(f.path); err != nil {
			return err
		}
	}
	return f.File.Flush()
}

var errTest = errors.New("only for this test")
