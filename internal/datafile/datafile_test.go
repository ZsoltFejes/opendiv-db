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

func create(t testing.TB, d disk.Disk, folder string) *datafile.File {
	t.Helper()
	file, err := datafile.Create(d, folder, 7, false, encryption.Plain{})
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
	created, err := datafile.Create(d, "db", 8, true, encryption.Plain{})
	check(t, err)
	check(t, created.Append(deletion(2, "pear")))
	expect(t, created, map[string]string{"pear": "deleted"})
	if state, err := created.State("other"); err != nil || state != datafile.Unknown {
		t.Errorf("in a new file, another document is %v, %v, want Unknown", state, err)
	}
	following.StopFollowing()
	expect(t, following, map[string]string{"apple": "1", "plum": "unreadable"})
	if _, got, err := following.Read("other"); err != nil || got != datafile.Missing {
		t.Errorf("after StopFollowing, another document is %v, %v, want Missing", got, err)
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
	if _, err := datafile.Create(d, "db", 7, false, encryption.Plain{}); !errors.Is(err, fs.ErrExist) {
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

// openHook calls a function before and after a file is opened.
type openHook struct {
	disk.Disk
	before, after func()
	open          int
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

func (f openFile) Close() error {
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
		if hook.open != 0 {
			t.Errorf("deleted %s the file was opened, %d files are still open", name, hook.open)
		}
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
		check(t, file.Verify())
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
			if err := file.Verify(); isBody != (err == nil) || !isBody && !errors.Is(err, record.ErrDamaged) {
				t.Errorf("with byte %d changed, Verify returned %v", place, err)
			}
		}
		d.SetContent(path, content[:len(content)-1])
		if err := file.Verify(); !errors.Is(err, record.ErrDamaged) {
			t.Errorf("without the last byte, Verify returned %v, want ErrDamaged", err)
		}
		// Whoever has the file open does not notice that it was deleted or replaced.
		other, err := datafile.Create(d, "db", 8, false, encryption.Plain{})
		check(t, err)
		check(t, other.Append(document(1, "apple", "1"), document(2, "pear", "2")))
		d.SetContent(path, content)
		check(t, file.Verify())
		for name, replacement := range map[string][]byte{"deleted": nil, "replaced": d.Content("db/" + datafile.Name(8))} {
			check(t, d.Remove(path))
			if replacement != nil {
				d.SetContent(path, replacement)
			}
			if err := file.Verify(); !errors.Is(err, record.ErrDamaged) {
				t.Errorf("after the file was %s, Verify returned %v, want ErrDamaged", name, err)
			}
			d.SetContent(path, content)
		}
		check(t, d.Remove("db/"+datafile.Name(8)))
	}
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
	other, err := datafile.Create(d, "db", 8, false, encryption.Plain{})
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

// readHook calls a function before each read of a file.
type readHook struct {
	disk.Disk
	read func()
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
