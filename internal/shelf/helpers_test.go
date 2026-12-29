package shelf_test

import (
	"bytes"
	"cmp"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

const folder = "db/Orders"

// The tests open small collections very often and keep nothing, so by default the garbage collector would take most of the time. The limit
// keeps what they leave from filling the memory of the computer. Benchmarks measure what a program gets by default.
func TestMain(m *testing.M) {
	flag.Parse()
	if flag.Lookup("test.bench").Value.String() == "" {
		debug.SetGCPercent(1000)
		debug.SetMemoryLimit(200 << 20)
	}
	m.Run()
}

// isDone reports whether a function returns, and does not wait for something that never happens.
func isDone(do func()) bool {
	done := make(chan struct{})
	go func() {
		defer close(done)
		do()
	}()
	select {
	case <-done:
		return true
	case <-time.After(10 * time.Second):
		return false
	}
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newDisk(t testing.TB) *simulated.Disk { return diskOf(t, 1) }

// diskOf returns a disk that does the same each time for the same seed.
func diskOf(t testing.TB, seed uint64) *simulated.Disk {
	t.Helper()
	d := simulated.New(rand.New(rand.NewPCG(seed, 1)))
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

// flushHook calls functions before and after each flush and after each write of a file, whose errors take the place of that of the drive.
type flushHook struct {
	disk.Disk
	before  func(path string) error
	flushed func(path string) error
	after   func(path string) error
	// reading, writing and cutting are called before that is done, and failed after a flush that failed.
	reading, writing, cutting, failed func(path string)
	// size is called with the size of a file before the shelf learns it.
	size func(path string, size int64) int64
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
	err := f.File.Flush()
	if err == nil && f.hook.flushed != nil {
		err = f.hook.flushed(f.path)
	} else if err != nil && f.hook.failed != nil {
		f.hook.failed(f.path)
	}
	return err
}

func (f hookedFile) Truncate(length int64) error {
	if f.hook.cutting != nil {
		f.hook.cutting(f.path)
	}
	return f.File.Truncate(length)
}

func (f hookedFile) ReadAt(target []byte, offset int64) (int, error) {
	if f.hook.reading != nil {
		f.hook.reading(f.path)
	}
	return f.File.ReadAt(target, offset)
}

func (f hookedFile) WriteAt(data []byte, offset int64) (int, error) {
	if f.hook.writing != nil {
		f.hook.writing(f.path)
	}
	count, err := f.File.WriteAt(data, offset)
	if err == nil && f.hook.after != nil {
		err = f.hook.after(f.path)
	}
	return count, err
}

func (f hookedFile) Size() (int64, error) {
	size, err := f.File.Size()
	if err == nil && f.hook.size != nil {
		size = f.hook.size(f.path, size)
	}
	return size, err
}

var errTest = errors.New("only for this test")

// newHeader returns the header for a new file of the collection. If there are no other files, any ID is right for it.
func newHeader(t testing.TB, d *simulated.Disk, kind record.FileKind, number uint64) record.Header {
	t.Helper()
	for _, path := range files(t, d, "") {
		if known, err := record.DecodeHeader(d.Content(path), encryption.Plain{}); err == nil {
			return record.NewHeader(kind, number, known.Collection)
		}
	}
	return record.NewHeader(kind, number, record.CollectionID{1, 2, 3})
}

// startJournal puts an empty journal in the place of that of a closed collection. So the data files have the only copy of everything.
func startJournal(t testing.TB, d *simulated.Disk) {
	t.Helper()
	list, last := lastList(t, d)
	for index := range list {
		list[index].Last = last // Close flushed all files.
	}
	var number uint64
	for _, old := range files(t, d, "") {
		var used uint64
		_, _ = fmt.Sscanf(old, folder+"/%d", &used) // The lock has no number.
		number = max(number, used+1)
	}
	for _, old := range files(t, d, ".journal") {
		d.SetContent(old, nil)
	}
	created, err := journal.Create(d, folder, newHeader(t, d, record.Journal, number), encryption.Plain{}, journal.Start{First: last + 1, Files: list})
	check(t, err)
	check(t, created.Flush())
	check(t, created.Close())
	check(t, d.FlushFolder(folder))
}

// lastList returns the last list of data files in the only journal, and its number.
func lastList(t testing.TB, d disk.Disk) (list []journal.FileInfo, number uint64) {
	t.Helper()
	for _, r := range journalRecords(t, d) {
		if r.Kind == record.List {
			var err error
			list, err = journal.Files(r)
			check(t, err)
			number = r.Number
		}
	}
	if list == nil {
		t.Fatal("the journal has no list")
	}
	return list, number
}

// state returns what a user learns about a document: its data, "missing" or "unreadable".
func state(t testing.TB, s *shelf.Shelf, id string) string {
	t.Helper()
	document, err := s.Read(id)
	switch {
	case errors.Is(err, shelf.ErrNotFound):
		return "missing"
	case errors.Is(err, shelf.ErrUnreadable):
		return "unreadable"
	}
	check(t, err)
	return string(document.Data)
}

func expectStates(t testing.TB, s *shelf.Shelf, want map[string]string) {
	t.Helper()
	for id, wanted := range want {
		if got := state(t, s, id); got != wanted {
			t.Errorf("document %s is %s, want %s", id, got, wanted)
		}
	}
}

// countRecords returns how many records a file has. Copies count too.
func countRecords(d *simulated.Disk, path string) int {
	return bytes.Count(d.Content(path), []byte("\xffODR"))
}

// recordEnds returns places in a file where a record ends or its copy begins. A file that is cut there looks as if nothing was missing.
func recordEnds(content []byte) (ends []int) {
	for position := range content {
		if bytes.HasPrefix(content[position:], []byte("\xffODR")) {
			// There can be zeros between two copies of a record.
			ends = append(ends, len(bytes.TrimRight(content[:position], "\x00")), position)
		}
	}
	return ends
}

// restoreFiles brings back all files of the collection as they were.
func restoreFiles(t testing.TB, d *simulated.Disk, before map[string]string) {
	t.Helper()
	for _, path := range files(t, d, "") {
		if _, existed := before[path]; !existed {
			d.SetContent(path, nil)
		}
	}
	for path, content := range before {
		d.SetContent(path, []byte(content))
	}
}

// damageRecord changes a byte in the head of a record. The records of a file are counted from 0, and copies count too.
func damageRecord(t testing.TB, d *simulated.Disk, path string, index int) {
	t.Helper()
	content, place := d.Content(path), 0
	for range index + 1 {
		next := bytes.Index(content[place:], []byte("\xffODR"))
		if next < 0 {
			t.Fatalf("%s has no record %d", path, index)
		}
		place += next + 1
	}
	content[place+record.FrameSize] ^= 1
	d.SetContent(path, content)
}

// idsIn returns IDs that belong to a part.
func idsIn(wanted part.Part, count int) (ids []string) {
	for number := 0; len(ids) < count; number++ {
		if id := fmt.Sprint("id ", number); wanted.Covers(part.Hash(id)) {
			ids = append(ids, id)
		}
	}
	return ids
}

// splitting returns settings with which a data file has at most 4 documents, and nothing is cleaned.
func splitting() shelf.Settings {
	return shelf.Settings{Keys: encryption.Plain{}, Limits: shelf.Limits{Documents: 4, Bytes: 1 << 20, OldBytes: 1 << 20}}
}

// cleaning returns settings with which data files are looked at after each 4 writes, and cleaned for little.
func cleaning() shelf.Settings {
	return shelf.Settings{Keys: encryption.Plain{}, Limits: shelf.Limits{Documents: 4, Bytes: 1 << 20, OldBytes: 100}}
}

// maintain lets the shelf do its work, and returns the data files that were in use before and are not any more.
func maintain(t testing.TB, s *shelf.Shelf) (gone []uint64) {
	t.Helper()
	before := s.Parts()
	check(t, s.Maintain())
	after := s.Parts()
	for number := range before {
		if _, isThere := after[number]; !isThere {
			gone = append(gone, number)
		}
	}
	slices.Sort(gone)
	return gone
}

// expectParts expects that each hash belongs to exactly one data file, and that each file is in the list once.
func expectParts(t testing.TB, list []journal.FileInfo) {
	t.Helper()
	sorted := slices.SortedFunc(slices.Values(list), func(one, other journal.FileInfo) int {
		first, _ := one.Part.Range()
		second, _ := other.Part.Range()
		return cmp.Compare(first, second)
	})
	numbers, next, isAll := map[uint64]bool{}, uint64(0), false
	for _, info := range sorted {
		first, last := info.Part.Range()
		if numbers[info.Number] || isAll || first != next {
			t.Fatalf("the list has a file twice, or a part twice or not at all: %+v", list)
		}
		numbers[info.Number], next, isAll = true, last+1, last == 1<<64-1
	}
	if !isAll {
		t.Fatalf("the list does not have all parts: %+v", list)
	}
}
