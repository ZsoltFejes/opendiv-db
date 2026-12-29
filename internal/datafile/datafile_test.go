package datafile_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

var testTime = time.Date(2026, 12, 28, 1, 2, 3, 0, time.UTC)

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
	return d
}

func newHeader(number uint64) record.Header {
	return record.NewHeader(record.DataFile, number, record.CollectionID{1, 2, 3})
}

func create(t testing.TB, d disk.Disk, folder string) *datafile.File {
	t.Helper()
	file, err := datafile.Create(d, folder, newHeader(7), false, encryption.Plain{})
	check(t, err)
	return file
}

func document(number uint64, id, data string) record.Record {
	return record.Record{Kind: record.Document, Number: number, ID: id, Time: testTime, Body: []byte(data)}
}

func deletion(number uint64, id string) record.Record {
	return record.Record{Kind: record.Deletion, Number: number, ID: id, Time: testTime}
}

// reopen opens the file as the list of a journal describes it.
func reopen(t testing.TB, d disk.Disk, file *datafile.File, follows bool) *datafile.File {
	t.Helper()
	reopened, err := datafile.Open(d, "db", file.Header(), file.Extent(), follows, encryption.Plain{})
	check(t, err)
	return reopened
}

// contents returns what is known about each document: its data, or why there is none.
func contents(t testing.TB, file *datafile.File) map[string]string {
	t.Helper()
	check(t, file.Load())
	found := map[string]string{}
	check(t, file.Each(func(stored record.Stored, err error) error {
		switch {
		case errors.Is(err, record.ErrBodyDamaged):
			found[stored.ID] = "damaged"
		case err != nil:
			return err
		case stored.Kind == record.Deletion:
			found[stored.ID] = "deleted"
		case stored.Kind == record.Unreadable:
			found[stored.ID] = "unreadable"
		default:
			found[stored.ID] = string(stored.Body)
		}
		return nil
	}))
	return found
}

func expect(t testing.TB, file *datafile.File, want map[string]string) {
	t.Helper()
	if got := contents(t, file); !maps.Equal(got, want) {
		t.Errorf("the file has %v, want %v", got, want)
	}
}

func TestLastVersionCounts(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1"), document(2, "pear", "2"), document(3, "apple", "3"),
		deletion(4, "pear"), deletion(5, "plum"), document(6, "plum", "6")))
	want := map[string]string{"apple": "3", "plum": "6"}
	expect(t, file, want)
	file.Drop()
	expect(t, file, want)
	expect(t, reopen(t, d, file, false), want)
	if usage, _ := file.Usage(); usage.Entries != 2 || file.Extent().Records != 6 {
		t.Errorf("the file has %d documents in %d records, want 2 in 6", usage.Entries, file.Extent().Records)
	}
	for id, state := range map[string]datafile.State{"apple": datafile.Exists, "pear": datafile.Missing, "other": datafile.Missing} {
		if _, got, err := file.Read(id); err != nil || got != state {
			t.Errorf("%s is %v, %v, want %v", id, got, err, state)
		}
	}
	if stored, _, err := file.Read("apple"); err != nil || string(stored.Body) != "3" || stored.Number != 3 || !stored.Time.Equal(testTime) {
		t.Errorf("Read returned %v, %v", stored, err)
	}
}

// What a file that follows a damaged one does not have can still be in the damaged one.
func TestFollowingFileKnowsItsLimits(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1"), deletion(2, "pear"), record.Record{Kind: record.Unreadable, Number: 3, ID: "plum"}))
	following := reopen(t, d, file, true)
	expect(t, following, map[string]string{"apple": "1", "pear": "deleted", "plum": "unreadable"})
	for id, state := range map[string]datafile.State{
		"apple": datafile.Exists, "pear": datafile.Missing, "plum": datafile.Unreadable, "other": datafile.Unknown,
	} {
		if _, got, err := following.Read(id); err != nil || got != state {
			t.Errorf("%s is %v, %v, want %v", id, got, err, state)
		}
	}
	created, err := datafile.Create(d, "db", newHeader(8), true, encryption.Plain{})
	check(t, err)
	check(t, created.Append(deletion(2, "pear")))
	expect(t, created, map[string]string{"pear": "deleted"})
	if state, err := created.State("other"); err != nil || state != datafile.Unknown {
		t.Errorf("in a new file, another document is %v, %v, want Unknown", state, err)
	}
}

func TestDamage(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", `"some text"`), document(2, "pear", "2")))
	path := "db/" + datafile.Name(7)
	good := d.Content(path)
	place := bytes.Index(good, []byte("some text"))

	damaged := bytes.Clone(good)
	damaged[place]++
	d.SetContent(path, damaged)
	expect(t, reopen(t, d, file, false), map[string]string{"apple": "damaged", "pear": "2"})
	if stored, _, err := reopen(t, d, file, false).Read("apple"); !errors.Is(err, record.ErrBodyDamaged) || stored.ID != "apple" {
		t.Errorf("Read returned %v, %v, want ErrBodyDamaged", stored, err)
	}

	for name, damage := range map[string]func(){
		"head": func() {
			d.SetContent(path, append(bytes.Clone(good[:place-10]), append([]byte{1}, good[place-9:]...)...))
		},
		"cut":      func() { d.SetContent(path, good[:len(good)-1]) },
		"missing":  func() { d.SetContent(path, nil) },
		"bad part": func() { d.SetContent(path, good); d.FailReads(path, 100, 101) },
	} {
		damage()
		if err := reopen(t, d, file, false).Load(); !errors.Is(err, record.ErrDamaged) {
			t.Errorf("%s: Load returned %v, want ErrDamaged", name, err)
		}
	}
	d.SetContent(path, good)
	d.FailReads(path, 0, 0)
	extent := file.Extent()
	extent.Records++
	incomplete, err := datafile.Open(d, "db", file.Header(), extent, false, encryption.Plain{})
	check(t, err)
	if err := incomplete.Load(); !errors.Is(err, record.ErrDamaged) {
		t.Errorf("with a record less than expected, Load returned %v, want ErrDamaged", err)
	}
	// The list has the salt too, so the header is not needed.
	d.SetContent(path, append(make([]byte, record.HeaderSize), good[record.HeaderSize:]...))
	d.FailReads(path, 0, 0)
	expect(t, reopen(t, d, file, false), map[string]string{"apple": `"some text"`, "pear": "2"})
}

// limitedDisk cannot open files, like a program with too many of them.
type limitedDisk struct{ disk.Disk }

func (limitedDisk) Open(string) (disk.File, error) { return nil, syscall.EMFILE }

func TestOtherErrorsAreNoDamage(t *testing.T) {
	d := newDisk(t)
	file := reopen(t, limitedDisk{d}, create(t, d, "db"), false)
	if err := file.Load(); !errors.Is(err, syscall.EMFILE) || errors.Is(err, record.ErrDamaged) {
		t.Errorf("Load returned %v, want only EMFILE", err)
	}
}

func TestDiscardedWriteChangesNothing(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	want := map[string]string{"apple": "1"}
	expect(t, file, want)
	if _, err := file.Write(document(2, "apple", "2")); err != nil {
		t.Fatal(err)
	}
	expect(t, file, want)
	check(t, file.Discard())
	if size, err := file.Size(); err != nil || size != file.Extent().Length {
		t.Errorf("after Discard, the file has %d bytes, %v, want %d", size, err, file.Extent().Length)
	}
	expect(t, reopen(t, d, file, false), want)

	written, err := file.Write(document(2, "apple", "3"))
	check(t, err)
	file.Commit(written)
	expect(t, file, map[string]string{"apple": "3"})
	expect(t, reopen(t, d, file, false), map[string]string{"apple": "3"})

	d.SetSpace(int64(len(d.Content("db/"+datafile.Name(7))) + 5))
	if _, err := file.Write(document(3, "apple", "4")); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Write returned %v, want ENOSPC", err)
	}
	check(t, file.Discard())
	d.FailPower()
	d.SetSpace(-1)
	if d.Content("db/"+datafile.Name(7)) != nil { // Its name was not flushed.
		expect(t, reopen(t, d, file, false), map[string]string{"apple": "3"})
	}
}

// The next write gets the same number, so nothing of the discarded one may come back.
func TestDiscardedWriteStaysAwayAfterPowerFailure(t *testing.T) {
	for seed := range uint64(100) {
		d := simulated.New(rand.New(rand.NewPCG(seed, 1)))
		check(t, d.CreateFolder("db"))
		check(t, d.FlushFolder(""))
		file := create(t, d, "db")
		check(t, d.FlushFolder("db"))
		if _, err := file.Write(document(1, "apple", "1")); err != nil {
			t.Fatal(err)
		}
		check(t, file.Discard())
		d.FailPower()
		if size := len(d.Content("db/" + datafile.Name(7))); size != record.HeaderSize {
			t.Fatalf("seed %d: the file has %d bytes, want only the header", seed, size)
		}
	}
}

// A write does not need the index, which can be large.
func TestWritingWithoutIndex(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	file = reopen(t, d, file, false)
	written, err := file.Write(document(2, "pear", "2"))
	check(t, err)
	file.Commit(written)
	if _, loaded := file.Usage(); loaded || d.BytesRead("db/"+datafile.Name(7)) != record.HeaderSize {
		t.Error("the write loaded the index")
	}
	expect(t, file, map[string]string{"apple": "1", "pear": "2"})
}

// If a file is closed without flushing it, nobody hears that the drive could not write it.
func TestFileIsFlushedBeforeClosing(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	check(t, d.FlushFolder("db"))
	if closed, err := file.CloseHandle(); err != nil || !closed {
		t.Fatalf("CloseHandle returned %t, %v", closed, err)
	}
	expect(t, file, map[string]string{"apple": "1"}) // It opens again by itself.
	check(t, file.Append(document(2, "pear", "2")))
	d.SetFailures(1)
	if closed, err := file.CloseHandle(); closed || !errors.Is(err, simulated.ErrFailed) {
		t.Errorf("CloseHandle returned %t, %v, want the error of the drive", closed, err)
	}
}

func TestFlushedContentSurvives(t *testing.T) {
	d := newDisk(t)
	check(t, d.FlushFolder(""))
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	check(t, file.Flush())
	check(t, d.FlushFolder("db"))
	extent := file.Extent()
	check(t, file.Append(document(2, "pear", "2")))
	d.FailPower()
	reopened, err := datafile.Open(d, "db", file.Header(), extent, false, encryption.Plain{})
	check(t, err)
	expect(t, reopened, map[string]string{"apple": "1"})
}

// Bodies larger than the parts in which a file is read, and many small ones, in every order.
func TestLargeAndSmallDocuments(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	want := map[string]string{}
	for number := range 3000 {
		id, data := fmt.Sprint("document ", number%2000), fmt.Sprint(number)
		if number%500 == 0 {
			data = `"` + strings.Repeat("x", 3<<20) + `"`
		}
		want[id] = data
		check(t, file.Append(document(uint64(number+1), id, data)))
	}
	expect(t, file, want)
	reopened := reopen(t, d, file, false)
	expect(t, reopened, want)
	ids, err := reopened.IDs()
	if err != nil || len(ids) != 2000 {
		t.Errorf("IDs returned %d IDs, %v", len(ids), err)
	}
	slices.Sort(ids)
	if !slices.Equal(ids, slices.Sorted(maps.Keys(want))) {
		t.Error("IDs returned other IDs than were written")
	}
}

func TestCreateKeepsExistingFile(t *testing.T) {
	d := newDisk(t)
	create(t, d, "db")
	if _, err := datafile.Create(d, "db", newHeader(7), false, encryption.Plain{}); !errors.Is(err, fs.ErrExist) {
		t.Errorf("Create returned %v, want ErrExist", err)
	}
}

func TestErrorOfVisitEndsEach(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1"), document(2, "pear", "2")))
	check(t, file.Load())
	enough, visits := errors.New("enough"), 0
	err := file.Each(func(record.Stored, error) error {
		visits++
		return enough
	})
	if !errors.Is(err, enough) || visits != 1 {
		t.Errorf("Each returned %v after %d visits", err, visits)
	}
}

// Large documents that nobody asks for are not read.
func TestEachOfReadsOnlyWhatIsWanted(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	for number := range 5 {
		check(t, file.Append(document(uint64(2*number+1), fmt.Sprint("large ", number), strings.Repeat("x", 1<<20))))
		check(t, file.Append(document(uint64(2*number+2), fmt.Sprint("small ", number), "1")))
	}
	before := d.BytesRead("db/" + datafile.Name(7))
	var visited []string
	check(t, file.EachOf(func(id string) bool { return strings.HasPrefix(id, "small") }, func(stored record.Stored, err error) error {
		visited = append(visited, stored.ID)
		return err
	}))
	if want := []string{"small 0", "small 1", "small 2", "small 3", "small 4"}; !slices.Equal(visited, want) {
		t.Errorf("EachOf visited %v, want %v", visited, want)
	}
	if read := d.BytesRead("db/"+datafile.Name(7)) - before; read > 1<<20 {
		t.Errorf("EachOf read %d bytes for five small documents", read)
	}
}

// A replaced file is deleted while somebody reads it. Nobody else may begin to use it, and the last reader closes it.
func TestRetireWaitsForNobody(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1"), document(2, "pear", "2")))
	check(t, file.Flush())
	visits := 0
	check(t, file.Each(func(_ record.Stored, err error) error {
		if visits++; visits == 1 {
			check(t, file.Retire())
			check(t, d.Remove("db/"+datafile.Name(7)))
			if _, _, err := file.Read("apple"); !errors.Is(err, fs.ErrClosed) {
				t.Errorf("while the file was read, Read returned %v, want ErrClosed", err)
			}
			if file.IsClosed() {
				t.Error("the file was closed while somebody read it")
			}
		}
		return err
	}))
	if visits != 2 || !file.IsClosed() || file.IsOpen() {
		t.Errorf("after %d visits, the file is closed: %t, want 2 and true", visits, file.IsClosed())
	}
	check(t, file.Retire())
	if _, _, err := file.Read("apple"); !errors.Is(err, fs.ErrClosed) {
		t.Errorf("Read returned %v, want ErrClosed", err)
	}
}

// openHook calls functions before and after a file is opened, and counts the open files.
type openHook struct {
	disk.Disk
	before, after func()
	// closing is called before the next file is closed.
	closing func()
	// sized is called when the size of the next file is known.
	sized func()
	open  int
}

type openFile struct {
	disk.File
	hook *openHook
}

func (h *openHook) Open(path string) (disk.File, error) {
	if h.before != nil {
		h.before()
	}
	file, err := h.Disk.Open(path)
	if h.after != nil {
		h.after()
	}
	if err != nil {
		return nil, err
	}
	h.open++
	return openFile{file, h}, nil
}

func (f openFile) Size() (int64, error) {
	size, err := f.File.Size()
	if do := f.hook.sized; do != nil {
		f.hook.sized = nil
		do()
	}
	return size, err
}

func (f openFile) Close() error {
	if do := f.hook.closing; do != nil {
		f.hook.closing = nil
		do()
	}
	f.hook.open--
	return f.File.Close()
}

// A reader has found the file and is about to open it when others replace and delete it. That must not look like damage, and the file must
// not stay open.
func TestRetireWhileOpening(t *testing.T) {
	for name, isBefore := range map[string]bool{"before": true, "after": false} {
		d := newDisk(t)
		created := create(t, d, "db")
		check(t, created.Append(document(1, "apple", "1")))
		hook := &openHook{Disk: d}
		file, err := datafile.Open(hook, "db", created.Header(), created.Extent(), false, encryption.Plain{})
		check(t, err)
		replace := func() {
			check(t, file.Retire())
			check(t, d.Remove("db/"+datafile.Name(7)))
		}
		if isBefore {
			hook.before = replace
		} else {
			hook.after = replace
		}
		if _, _, err := file.Read("apple"); !errors.Is(err, fs.ErrClosed) || errors.Is(err, record.ErrDamaged) {
			t.Errorf("deleted %s the file was opened, Read returned %v, want ErrClosed", name, err)
		}
		if hook.open != 0 || !file.IsClosed() {
			t.Errorf("deleted %s the file was opened, %d files are still open, and it is closed for good: %t", name, hook.open, file.IsClosed())
		}
	}
}

// Others go on writing while the file is read, so what Verify learns first about the file can be older than what is known to be in it.
func TestVerifyDuringWrite(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	hook := &openHook{Disk: d}
	file, err := datafile.Open(hook, "db", created.Header(), created.Extent(), false, encryption.Plain{})
	check(t, err)
	check(t, file.Append(document(1, "apple", "1")))
	hook.sized = func() { check(t, file.Append(document(2, "pear", "2"))) }
	if _, err := file.Verify(0); err != nil {
		t.Errorf("Verify returned %v although nothing is damaged", err)
	}
	expect(t, file, map[string]string{"apple": "1", "pear": "2"})
}

// verifyAfter returns the IDs of the documents with a number behind another one whose content is damaged.
func verifyAfter(file *datafile.File, after uint64) (ids []string, err error) {
	damaged, err := file.Verify(after)
	for _, one := range damaged {
		ids = append(ids, one.ID)
	}
	return ids, err
}

// verify reads the file with all documents.
func verify(file *datafile.File) error {
	damaged, err := verifyAfter(file, 0)
	if err == nil && len(damaged) > 0 {
		return fmt.Errorf("%v are damaged", damaged)
	}
	return err
}

// A closed file is never opened again, also if it is closed while somebody is about to open it.
func TestCloseWhileOpening(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	hook := &openHook{Disk: d}
	file, err := datafile.Open(hook, "db", created.Header(), created.Extent(), false, encryption.Plain{})
	check(t, err)
	hook.after = func() { check(t, file.Close()) }
	for range 2 {
		if _, _, err := file.Read("apple"); !errors.Is(err, fs.ErrClosed) || errors.Is(err, record.ErrDamaged) {
			t.Errorf("Read returned %v, want ErrClosed", err)
		}
	}
	if hook.open != 0 {
		t.Errorf("%d files are still open", hook.open)
	}
}

// Whoever has the index in memory does not notice that the file was damaged since then.
func TestVerifyReadsTheFile(t *testing.T) {
	for _, isLoaded := range []bool{false, true} {
		d := newDisk(t)
		file := create(t, d, "db")
		check(t, file.Append(document(1, "apple", "1"), document(2, "pear", "2")))
		if !isLoaded {
			file.Drop()
		}
		check(t, verify(file))
		if _, loaded := file.Usage(); loaded != isLoaded {
			t.Errorf("after Verify, the index is in memory: %t, want %t", loaded, isLoaded)
		}
		path := "db/" + datafile.Name(7)
		content := d.Content(path)
		for _, place := range []int{record.HeaderSize, record.HeaderSize + record.FrameSize, len(content) - 1} {
			changed := bytes.Clone(content)
			changed[place] ^= 1
			d.SetContent(path, changed)
			isBody := place == len(content)-1
			if _, err := file.Verify(0); isBody != (err == nil) || !isBody && !errors.Is(err, record.ErrDamaged) {
				t.Errorf("with byte %d changed, Verify returned %v", place, err)
			}
		}
		d.SetContent(path, content[:len(content)-1])
		if _, err := file.Verify(0); !errors.Is(err, record.ErrDamaged) {
			t.Errorf("without the last byte, Verify returned %v, want ErrDamaged", err)
		}
		// Whoever has the file open does not notice that it was deleted or replaced.
		other, err := datafile.Create(d, "db", newHeader(8), false, encryption.Plain{})
		check(t, err)
		check(t, other.Append(document(1, "apple", "1"), document(2, "pear", "2")))
		d.SetContent(path, content)
		check(t, verify(file))
		for name, replacement := range map[string][]byte{"deleted": nil, "replaced": d.Content("db/" + datafile.Name(8))} {
			check(t, d.Remove(path))
			if replacement != nil {
				d.SetContent(path, replacement)
			}
			if _, err := file.Verify(0); !errors.Is(err, record.ErrDamaged) {
				t.Errorf("after the file was %s, Verify returned %v, want ErrDamaged", name, err)
			}
			d.SetContent(path, content)
		}
		check(t, d.Remove("db/"+datafile.Name(8)))
	}
}

// Whoever waits for the flush of somebody else that has everything needs no other one.
func TestFlushOfOthersIsEnough(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	before := d.Operations()
	var others sync.WaitGroup
	isFirst := true
	d.SetMeanwhile(func() {
		if isFirst {
			isFirst = false
			for range 3 {
				others.Go(func() { check(t, file.Flush()) })
			}
			time.Sleep(10 * time.Millisecond) // time to begin to wait
		}
	})
	check(t, file.Flush())
	others.Wait()
	if count := d.Operations() - before; count != 1 {
		t.Errorf("the drive was flushed %d times, want 1", count)
	}
}

// The content of a document can be damaged in the middle of a large body too, where nothing else is read.
func TestVerifyFindsDamagedDocuments(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	large := strings.Repeat("x", 3<<20)
	check(t, file.Append(document(4, "apple", "one"), document(5, "pear", "two"), document(6, "plum", large), document(7, "fig", "three")))
	path := "db/" + datafile.Name(7)
	content := d.Content(path)
	expectDamaged := func(what string, after uint64, want ...string) {
		t.Helper()
		if damaged, err := verifyAfter(file, after); err != nil || !slices.Equal(damaged, want) {
			t.Errorf("%s, Verify(%d) returned %v and %v, want %v", what, after, damaged, err, want)
		}
	}
	expectDamaged("without damage", 0)
	changed := bytes.Clone(content)
	changed[bytes.Index(changed, []byte("one"))]++
	changed[bytes.Index(changed, []byte("three"))]++
	d.SetContent(path, changed)
	expectDamaged("with two changed bytes", 0, "apple", "fig")
	expectDamaged("with two changed bytes", 3, "apple", "fig")
	expectDamaged("with two changed bytes", 4, "fig")
	expectDamaged("with two changed bytes", 7)
	d.SetContent(path, content)
	d.FailReads(path, 2<<20, 2<<20+4096)
	expectDamaged("with a bad sector", 5, "plum")
	expectDamaged("with a bad sector", 6)
}

// Somebody damages or replaces a file while it is closed. The index is still in memory, so without looking at the file again, only one
// document would seem to be damaged, and a write would leave a gap.
func TestFileIsExaminedWhenItIsOpenedAgain(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	first, err := file.Write(document(1, "apple", "1"))
	check(t, err)
	file.Commit(first)
	check(t, file.Append(document(2, "pear", "2")))
	path := "db/" + datafile.Name(7)
	content := d.Content(path)
	other, err := datafile.Create(d, "db", newHeader(8), false, encryption.Plain{})
	check(t, err)
	for range 5 {
		check(t, other.Append(document(1, "apple", "other")))
	}
	for name, test := range map[string]struct {
		content   []byte
		isDamaged bool
	}{
		"unchanged":      {content, false},
		"shorter":        {content[:len(content)-1], true},
		"missing":        {nil, true},
		"another file":   {d.Content("db/" + datafile.Name(8)), true},
		"wrong header":   {append(bytes.Repeat([]byte{1}, record.HeaderSize), content[record.HeaderSize:]...), false},
		"something else": {append(slices.Clone(content), 1), false},
	} {
		d.SetContent(path, content)
		check(t, file.Load())
		_, err := file.Size() // This opens it.
		check(t, err)
		if closed, err := file.CloseHandle(); !closed || err != nil {
			t.Fatalf("CloseHandle returned %t, %v", closed, err)
		}
		d.SetContent(path, test.content)
		_, _, err = file.Read("apple")
		if errors.Is(err, record.ErrDamaged) != test.isDamaged || errors.Is(err, record.ErrBodyDamaged) || !test.isDamaged && err != nil {
			t.Errorf("%s: Read returned %v, want that the whole file is damaged: %t", name, err, test.isDamaged)
		}
		if file.IsOpen() == test.isDamaged {
			t.Errorf("%s: the file is open: %t", name, file.IsOpen())
		}
	}
}

func TestMemoryIsKnown(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	for number := range 3 {
		check(t, file.Append(document(uint64(number), fmt.Sprint(number), "1")))
		if usage, _ := file.Usage(); file.Memory() != usage.Memory || usage.Memory == 0 {
			t.Errorf("with %d documents, the index has %d bytes, want %d", number+1, file.Memory(), usage.Memory)
		}
	}
	before := file.Memory()
	if file.Drop(); file.Memory() != 0 {
		t.Errorf("without an index, there are %d bytes", file.Memory())
	}
	if check(t, file.Load()); file.Memory() != before {
		t.Errorf("loaded again, the index has %d bytes, want %d", file.Memory(), before)
	}
}

// readHook calls a function before each read of a file. Reading fails while err is not nil.
type readHook struct {
	disk.Disk
	read func()
	err  error
}

type readFile struct {
	disk.File
	hook *readHook
}

func (h *readHook) Open(path string) (disk.File, error) {
	file, err := h.Disk.Open(path)
	return readFile{file, h}, err
}

func (f readFile) ReadAt(target []byte, offset int64) (int, error) {
	f.hook.read()
	if f.hook.err != nil {
		return 0, f.hook.err
	}
	return f.File.ReadAt(target, offset)
}

// Whoever frees memory must not wait until somebody else has read a whole file.
func TestDropWaitsForNobody(t *testing.T) {
	d := newDisk(t)
	hook := &readHook{Disk: d}
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	file := reopen(t, hook, created, false)
	calls := 0
	hook.read = func() { calls++; file.Drop() }
	check(t, file.Load())
	if _, loaded := file.Usage(); calls == 0 || !loaded {
		t.Errorf("after %d calls of Drop, the index is loaded: %t", calls, loaded)
	}
}

// Memory for a write is used again, but not kept if it is unusually large.
func TestMemoryForWrites(t *testing.T) {
	file := create(t, disk.System{}, t.TempDir())
	write := func(r record.Record) {
		written, err := file.Write(r)
		check(t, err)
		file.Commit(written)
	}
	measure := func() runtime.MemStats {
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		return memory
	}
	const size, count = 1 << 20, 40
	usual := document(1, "apple", strings.Repeat("x", size))
	write(usual)
	before := measure()
	for range count {
		write(usual)
	}
	if used := measure().TotalAlloc - before.TotalAlloc; used > count*size/2 {
		t.Errorf("%d writes of 1 MB needed %d bytes", count, used)
	}
	runtime.GC()
	before = measure()
	write(document(1, "apple", strings.Repeat("x", 32<<20)))
	runtime.GC() // The memory that a pool keeps survives this one.
	if kept := int64(measure().HeapAlloc) - int64(before.HeapAlloc); kept > 8<<20 {
		t.Errorf("after a write of 32 MB, %d bytes stay in memory", kept)
	}
}

func BenchmarkDataFile(b *testing.B) {
	folder := b.TempDir()
	file := create(b, disk.System{}, folder)
	body := strings.Repeat("x", 1000)
	for number := range 3500 {
		check(b, file.Append(document(uint64(number), fmt.Sprintf("0b2f1c2e-1111-4222-8333-%012d", number), body)))
	}
	check(b, file.Load())
	b.Run("load 3500 documents", func(b *testing.B) {
		for b.Loop() {
			file.Drop()
			check(b, file.Load())
		}
	})
	b.Run("read one", func(b *testing.B) {
		for b.Loop() {
			_, _, err := file.Read("0b2f1c2e-1111-4222-8333-000000000100")
			check(b, err)
		}
	})
	b.Run("read all 3500", func(b *testing.B) {
		for b.Loop() {
			check(b, file.Each(func(record.Stored, error) error { return nil }))
		}
	})
	b.Run("write", func(b *testing.B) {
		r := document(1, "0b2f1c2e-1111-4222-8333-000000000100", body)
		for b.Loop() {
			written, err := file.Write(r)
			check(b, err)
			file.Commit(written)
		}
	})
}

// Nothing may be deleted that was not read, so it must be known whether something could not be read.
func TestSearchKnowsWhetherItFoundEverything(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	first, second := document(1, "apple", "1"), document(2, "pear", "2")
	check(t, file.Append(first))
	middle := file.Extent().Length
	check(t, file.Append(second))
	path := "db/" + datafile.Name(7)
	good := d.Content(path)
	search := func(position int64, wantComplete bool, want ...record.Record) {
		t.Helper()
		records, complete, err := file.Search(position)
		if err != nil || complete != wantComplete || !slices.EqualFunc(records, want, func(one, other record.Record) bool {
			return one.Number == other.Number && one.ID == other.ID && bytes.Equal(one.Body, other.Body)
		}) {
			t.Errorf("from %d, Search returned %v, %t, %v, want %v, %t", position, records, complete, err, want, wantComplete)
		}
	}
	search(record.HeaderSize, true, first, second)
	search(middle, true, second)
	search(int64(len(good)), true)
	for place, found := range map[int64][]record.Record{middle - 1: {second}, middle: {first}, int64(len(good)) - 1: {first}} {
		changed := bytes.Clone(good)
		changed[place] ^= 1
		d.SetContent(path, changed)
		search(record.HeaderSize, false, found...)
	}
	d.SetContent(path, append(bytes.Clone(good), 0))
	search(record.HeaderSize, false, first, second)
	d.SetContent(path, good)
	d.FailReads(path, middle, middle+1)
	search(middle, false)
}

func TestReadHeader(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	path := "db/" + datafile.Name(7)
	if header, err := datafile.ReadHeader(d, "db", 7, encryption.Plain{}); err != nil || header != file.Header() {
		t.Errorf("ReadHeader returned %v, %v, want %v", header, err, file.Header())
	}
	keys, err := encryption.NewKeys("only for tests, 26 characters", "")
	check(t, err)
	if _, err := datafile.ReadHeader(d, "db", 7, keys); !errors.Is(err, record.ErrWrongKey) {
		t.Errorf("with another key, ReadHeader returned %v, want ErrWrongKey", err)
	}
	good := d.Content(path)
	d.SetContent("db/"+datafile.Name(8), good)
	d.SetContent(path, good[:record.HeaderSize-1])
	for number, reason := range map[uint64]string{7: "a cut header", 8: "the header of another file", 9: "no file"} {
		if _, err := datafile.ReadHeader(d, "db", number, encryption.Plain{}); !errors.Is(err, record.ErrDamaged) {
			t.Errorf("with %s, ReadHeader returned %v, want ErrDamaged", reason, err)
		}
	}
}

// A flush that ran during a write, a cut or an Append does not have it, so the next one must not be left out.
func TestFlushDuringChange(t *testing.T) {
	for name, change := range map[string]func(file *datafile.File) error{
		"Write": func(file *datafile.File) error {
			stored, err := file.Write(document(2, "pear", "2"))
			if err == nil {
				file.Commit(stored)
			}
			return err
		},
		"Append": func(file *datafile.File) error { return file.Append(document(2, "pear", "2")) },
		"Cut":    func(file *datafile.File) error { return file.Cut() },
	} {
		d := newDisk(t)
		file := create(t, d, "db")
		check(t, file.Append(document(1, "apple", "1")))
		d.SetMeanwhile(func() {
			d.SetMeanwhile(nil)
			if isClosed, err := file.CloseHandle(); isClosed || err != nil {
				t.Errorf("%s: CloseHandle returned %t, %v", name, isClosed, err)
			}
		})
		check(t, change(file))
		before := d.Operations()
		check(t, file.Flush())
		if d.Operations() == before {
			t.Errorf("%s: Flush did nothing", name)
		}
	}
}

// Systems report once that something did not reach the drive. So a flush that succeeds later means nothing.
func TestFailedFlushIsRemembered(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	var during error
	isDone := make(chan struct{})
	turns := 0
	d.SetMeanwhile(func() {
		if turns++; turns != 2 {
			return
		}
		// The flush failed, and its caller does not know it yet.
		d.SetFailures(0)
		go func() {
			defer close(isDone)
			during = file.Flush()
		}()
		select {
		case <-isDone:
		case <-time.After(5 * time.Millisecond):
		}
	})
	d.SetFailures(1)
	first := file.Flush()
	<-isDone
	d.SetMeanwhile(nil)
	later := file.Flush()
	_, closing := file.CloseHandle()
	for name, err := range map[string]error{"the first flush": first, "one during it": during, "a later one": later, "CloseHandle": closing} {
		if !errors.Is(err, simulated.ErrFailed) {
			t.Errorf("%s returned %v, want ErrFailed", name, err)
		}
	}
}

// slowRead lets a reader stop in the middle of reading the file, until release is closed. It returns when the reader has stopped.
func slowRead(t *testing.T, file *datafile.File, release chan struct{}) (group *sync.WaitGroup) {
	t.Helper()
	started := make(chan struct{})
	group = &sync.WaitGroup{}
	group.Go(func() {
		isFirst := true
		if err := file.Each(func(_ record.Stored, err error) error {
			if isFirst {
				isFirst = false
				close(started)
				<-release
			}
			return err
		}); err != nil {
			t.Error(err)
		}
	})
	<-started
	return group
}

// isDone reports whether a function returns although a reader has stopped.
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

// Several find a closed file at the same time. One of them opens it and reads slowly, and the others must not wait for that, because one can
// be a writer for whom everybody else waits.
func TestOpeningWaitsForNoReader(t *testing.T) {
	d := newDisk(t)
	file := create(t, d, "db")
	check(t, file.Append(document(1, "apple", "1")))
	for round := range 200 {
		if closed, err := file.CloseHandle(); !closed || err != nil {
			t.Fatalf("CloseHandle returned %t, %v", closed, err)
		}
		start, release := make(chan struct{}), make(chan struct{})
		var others sync.WaitGroup
		for range 8 {
			others.Go(func() {
				<-start
				if _, err := file.Size(); err != nil {
					t.Error(err)
				}
			})
		}
		close(start)
		reader := slowRead(t, file, release)
		isInTime := isDone(others.Wait)
		close(release)
		reader.Wait()
		if !isInTime {
			t.Fatalf("round %d: somebody waits for the reader", round)
		}
	}
}

// A file is retired in the middle of closing its handle. Nobody uses it afterwards, so it must be closed for good at once.
func TestRetireWhileClosingHandle(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	hook := &openHook{Disk: d}
	file, err := datafile.Open(hook, "db", created.Header(), created.Extent(), false, encryption.Plain{})
	check(t, err)
	check(t, file.Load())
	hook.closing = func() { check(t, file.Retire()) }
	if _, err := file.CloseHandle(); err != nil {
		t.Fatal(err)
	}
	if !file.IsClosed() || hook.open != 0 {
		t.Errorf("the file is closed for good: %t, and %d are open, want true and 0", file.IsClosed(), hook.open)
	}
}

// Retire can come at any moment while others open the file, and the last of them closes it.
func TestRetireWhileOthersOpen(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	for round := range 30_000 { // Two of them must give back the file at the same moment, which is rare.
		file := reopen(t, d, created, false)
		start := make(chan struct{})
		var group sync.WaitGroup
		for range 4 {
			group.Go(func() {
				<-start
				if _, err := file.Size(); err != nil && !errors.Is(err, fs.ErrClosed) {
					t.Error(err)
				}
			})
		}
		group.Go(func() {
			<-start
			check(t, file.Retire())
		})
		close(start)
		group.Wait()
		if !file.IsClosed() {
			t.Fatalf("round %d: the file is not closed", round)
		}
	}
}

// Whoever asks how far a file goes can be a writer for whom everybody else waits, also those who write to other files.
func TestExtentWaitsForNobody(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	reading, release := make(chan struct{}), make(chan struct{})
	isFirst := true
	file := reopen(t, &readHook{Disk: d, read: func() {
		if isFirst {
			isFirst = false
			return // This reads the header.
		}
		close(reading)
		<-release
	}}, created, false)
	var group sync.WaitGroup
	group.Go(func() { check(t, file.Load()) })
	<-reading
	if !isDone(func() {
		if file.Extent() != created.Extent() {
			t.Error("the extent is wrong")
		}
	}) {
		t.Error("Extent waits until the index is loaded")
	}
	close(release)
	group.Wait()
}

// While somebody loads the index, others write, take a write back, and drop the index. Nobody waits for the drive, and the index has
// everything that was written.
func TestWritingWhileLoading(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1"), document(2, "pear", "1"), document(3, "plum", "1")))
	reading, release := make(chan struct{}), make(chan struct{})
	reads := 0
	file := reopen(t, &readHook{Disk: d, read: func() {
		if reads++; reads == 2 { // The first one reads the header.
			close(reading)
			<-release
		}
	}}, created, false)
	var group sync.WaitGroup
	for range 2 {
		group.Go(func() { check(t, file.Load()) })
	}
	<-reading
	if !isDone(func() {
		for _, one := range []record.Record{document(4, "apple", "2"), deletion(5, "pear"), document(6, "fig", "1")} {
			written, err := file.Write(one)
			check(t, err)
			file.Commit(written)
		}
		_, err := file.Write(document(7, "plum", "taken back"))
		check(t, err)
		check(t, file.Discard())
		written, err := file.Write(document(7, "kiwi", "1"))
		check(t, err)
		file.Commit(written)
		if _, isLoaded := file.Usage(); isLoaded {
			t.Error("the index is there before it was read")
		}
		file.Drop()
	}) {
		t.Error("writing waits until the index is loaded")
	}
	close(release)
	group.Wait()
	usage, isLoaded := file.Usage()
	expect(t, file, map[string]string{"apple": "2", "plum": "1", "fig": "1", "kiwi": "1"})
	other := reopen(t, d, file, false)
	check(t, other.Load())
	if want, _ := other.Usage(); !isLoaded || usage != want || file.Memory() != usage.Memory {
		t.Errorf("the file has %v, loaded %t, and %d bytes in memory, want %v", usage, isLoaded, file.Memory(), want)
	}
}

// What was written while the index was loaded must not be left over for the next time.
func TestWritingWhileLoadingFails(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	path := "db/" + datafile.Name(7)
	reads := 0
	var file *datafile.File
	file = reopen(t, &readHook{Disk: d, read: func() {
		if reads++; reads == 2 {
			written, err := file.Write(document(2, "pear", "old"))
			check(t, err)
			file.Commit(written)
			d.FailReads(path, 0, 4096)
		}
	}}, created, false)
	if err := file.Load(); !errors.Is(err, record.ErrDamaged) {
		t.Fatalf("Load returned %v, want ErrDamaged", err)
	}
	d.FailReads(path, 0, 0)
	check(t, file.Append(document(3, "pear", "new")))
	check(t, file.Load())
	expect(t, file, map[string]string{"apple": "1", "pear": "new"})
}

// Somebody catches the panic and goes on. A part of the index would make documents look as if they had never been there.
func TestPanicWhileLoading(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	large := strings.Repeat("x", 3<<20) // The heads around it are not read at once.
	check(t, created.Append(document(1, "apple", large), document(2, "pear", "1")))
	reads := 0
	file := reopen(t, &readHook{Disk: d, read: func() {
		if reads++; reads == 3 {
			panic("only for this test")
		}
	}}, created, false)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("there was no panic")
			}
		}()
		_ = file.Load()
	}()
	if !isDone(func() { expect(t, file, map[string]string{"apple": large, "pear": "1"}) }) {
		t.Error("reading waits for ever")
	}
}

// A sector in the content of one document cannot be read. The drive reports an error for each read that has that sector in it, so the other
// documents next to it need reads of their own.
func TestBadSectorInOneDocument(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	want := map[string]string{}
	for number := range 100 {
		id, data := fmt.Sprint(number), fmt.Sprintf("%3d", number)+strings.Repeat("x", 12_000)
		check(t, created.Append(document(uint64(number+1), id, data)))
		want[id] = data
	}
	want["50"] = "damaged"
	path := "db/" + datafile.Name(7)
	place := int64(bytes.Index(d.Content(path), []byte(" 50xxx")))
	sector := (place/4096 + 1) * 4096
	d.FailReads(path, sector, sector+4096)
	reads := 0
	file := reopen(t, &readHook{Disk: d, read: func() { reads++ }}, created, false)
	check(t, file.Load())
	if reads > 400 { // The file has 295 sectors.
		t.Errorf("the index needed %d reads", reads)
	}
	expect(t, file, want)
	if damaged, err := verifyAfter(file, 0); err != nil || !slices.Equal(damaged, []string{"50"}) {
		t.Errorf("Verify returned %v and %v, want document 50", damaged, err)
	}
	head := int64(bytes.Index(d.Content(path), []byte(" 51xxx"))) / 4096 * 4096
	d.FailReads(path, head, head+4096)
	if err := reopen(t, d, created, false).Load(); !errors.Is(err, record.ErrDamaged) {
		t.Errorf("with a bad sector at the beginning of a document, Load returned %v, want ErrDamaged", err)
	}
}

// Any read can fail for a reason that says nothing about the content. Verify must not say then that the file is right, or that it is damaged.
func TestVerifyReturnsOtherErrors(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "pear", "1"), document(2, "apple", strings.Repeat("x", 3<<20))))
	failed := 0
	for number, isOver := 1, false; !isOver; number++ {
		reads := 0
		hook := &readHook{Disk: d}
		hook.read = func() {
			if reads++; reads == number {
				hook.err = syscall.EPERM
			}
		}
		file := reopen(t, hook, created, false)
		damaged, err := file.Verify(0)
		isOver = reads < number
		if isOver == errors.Is(err, syscall.EPERM) || errors.Is(err, record.ErrDamaged) || len(damaged) > 0 {
			t.Errorf("when read %d fails, Verify returned %v and %v, want the error of the drive", number, damaged, err)
		}
		if !isOver {
			failed++
		}
	}
	if failed < 3 {
		t.Errorf("only %d reads failed", failed)
	}
}

// Two readers need the index at the same time. If both loaded it, the later one could put an index in the place of the other one that does
// not have what was written in between.
func TestIndexIsLoadedOnce(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	reading, release := make(chan struct{}, 10), make(chan struct{})
	var reads atomic.Int32
	file := reopen(t, &readHook{Disk: d, read: func() {
		if reads.Add(1) > 1 { // The first one reads the header.
			reading <- struct{}{}
			<-release
		}
	}}, created, false)
	loaded := make(chan error, 2)
	for range 2 {
		go func() { loaded <- file.Load() }()
	}
	<-reading
	time.Sleep(10 * time.Millisecond) // time for the other one to do it too
	release <- struct{}{}
	check(t, <-loaded)
	check(t, file.Append(document(2, "pear", "1")))
	close(release)
	check(t, <-loaded)
	expect(t, file, map[string]string{"apple": "1", "pear": "1"})
}

// What is written while there is no index needs no memory, also if there was one before.
func TestWritesWithoutIndexNeedNoMemory(t *testing.T) {
	const count = 50_000
	file := create(t, disk.System{}, t.TempDir())
	check(t, file.Append(document(1, "apple", "1")))
	file.Drop()
	check(t, file.Load())
	file.Drop()
	records := make([]record.Record, count)
	for index := range records {
		records[index] = document(uint64(index+2), "apple", "1")
	}
	measure := func() uint64 {
		var memory runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&memory)
		return memory.HeapAlloc
	}
	before := measure()
	check(t, file.Append(records...))
	if after := measure(); after > before+count*10 {
		t.Errorf("%d writes left %d bytes in memory", count, after-before)
	}
	runtime.KeepAlive(records)
	check(t, file.Close())
}

// panickingDisk is a drive whose files panic when they are flushed the first time.
type panickingDisk struct {
	disk.Disk
	isDone bool
}

type panickingFile struct {
	disk.File
	disk *panickingDisk
}

func (p *panickingDisk) Create(path string) (disk.File, error) {
	file, err := p.Disk.Create(path)
	return panickingFile{file, p}, err
}

func (p panickingFile) Flush() error {
	if !p.disk.isDone {
		p.disk.isDone = true
		panic("only for this test")
	}
	return p.File.Flush()
}

// The same as after a flush that failed: another one proves nothing.
func TestPanicInFlushIsRemembered(t *testing.T) {
	file := create(t, &panickingDisk{Disk: newDisk(t)}, "db")
	func() {
		defer func() {
			if recover() == nil {
				t.Error("there was no panic")
			}
		}()
		_ = file.Flush()
	}()
	for range 2 {
		if err := file.Flush(); err == nil {
			t.Error("Flush returned no error after a panic")
		}
	}
}

// Somebody cuts the file while Verify reads it, and it has a bad sector too. What is left must not be taken for the whole document.
func TestFileGetsShorterWhileVerifying(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", strings.Repeat("x", 12_000)), document(2, "pear", strings.Repeat("x", 12_000))))
	path := "db/" + datafile.Name(7)
	hook := &readHook{Disk: d}
	file := reopen(t, hook, created, false)
	reads := 0
	hook.read = func() {
		if reads++; reads == 2 { // The first one reads the header.
			d.SetContent(path, d.Content(path)[:22_000]) // Both are in the second document.
			d.FailReads(path, 17_000, 17_001)
		}
	}
	if damaged, err := file.Verify(0); !errors.Is(err, record.ErrDamaged) {
		t.Errorf("Verify returned %v and %v, want ErrDamaged", damaged, err)
	}
}

// The drive reports a bad sector, and the next attempt to read fails for another reason. That one says nothing about the content.
func TestOtherErrorAfterBadSector(t *testing.T) {
	for name, use := range map[string]func(file *datafile.File) error{
		"Load":   (*datafile.File).Load,
		"Verify": func(file *datafile.File) error { _, err := file.Verify(0); return err },
		"Read":   func(file *datafile.File) error { _, _, err := file.Read("pear"); return err },
		"Each": func(file *datafile.File) error {
			return file.Each(func(_ record.Stored, err error) error { return err })
		},
		"Search": func(file *datafile.File) error { _, _, err := file.Search(record.HeaderSize); return err },
	} {
		failed := 0
		for number, isOver := 1, false; !isOver; number++ {
			d := newDisk(t)
			created := create(t, d, "db")
			check(t, created.Append(document(1, "apple", "1"), document(2, "pear", "1")))
			hook := &readHook{Disk: d}
			reads := 0
			hook.read = func() {
				hook.err = nil
				switch reads++; reads {
				case number:
					hook.err = syscall.EIO
				case number + 1:
					hook.err = syscall.ENXIO
				}
			}
			err := use(reopen(t, hook, created, false))
			isOver = reads < number
			if isOver && err != nil || !isOver && (!errors.Is(err, syscall.ENXIO) || errors.Is(err, record.ErrDamaged)) {
				t.Errorf("%s returned %v when read %d of %d failed, want only the later error", name, err, number, reads)
			}
			if !isOver {
				failed++
			}
		}
		if failed < 2 {
			t.Errorf("%s: only %d reads failed", name, failed)
		}
	}
}

// A drive can fail once and read the same place the next time.
func TestDocumentIsReadAgain(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	hook := &readHook{Disk: d, read: func() {}}
	file := reopen(t, hook, created, false)
	check(t, file.Load())
	hook.err = syscall.EIO
	hook.read = func() {
		hook.read = func() { hook.err = nil }
	}
	if found, _, err := file.Read("apple"); err != nil || string(found.Body) != "1" {
		t.Errorf("Read returned %q and %v, want the document", found.Body, err)
	}
}

// lostDisk is a drive that cannot read where its files are.
type lostDisk struct{ disk.Disk }

func (lostDisk) Open(path string) (disk.File, error) {
	return nil, &fs.PathError{Op: "open", Path: path, Err: syscall.EIO}
}

// Then nobody can read the content either, so the file counts as damaged.
func TestFileThatCannotBeOpenedIsDamaged(t *testing.T) {
	d := newDisk(t)
	created := create(t, d, "db")
	check(t, created.Append(document(1, "apple", "1")))
	if err := reopen(t, lostDisk{d}, created, false).Load(); !errors.Is(err, record.ErrDamaged) {
		t.Errorf("Load returned %v, want ErrDamaged", err)
	}
	if _, err := datafile.ReadHeader(lostDisk{d}, "db", 7, encryption.Plain{}); !errors.Is(err, record.ErrDamaged) {
		t.Errorf("ReadHeader returned %v, want ErrDamaged", err)
	}
}
