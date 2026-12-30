package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"math/rand/v2"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// dataDisk counts the data files that are open at the same time.
type dataDisk struct {
	disk.Disk
	mutex      sync.Mutex
	open, most int
}

type dataFile struct {
	disk.File
	disk *dataDisk
}

func (d *dataDisk) count(change int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.open += change
	d.most = max(d.most, d.open)
}

func (d *dataDisk) wrap(path string, file disk.File, err error) (disk.File, error) {
	if err != nil || !strings.HasSuffix(path, datafile.Suffix) {
		return file, err
	}
	d.count(1)
	return dataFile{file, d}, nil
}

func (d *dataDisk) Open(path string) (disk.File, error) {
	file, err := d.Disk.Open(path)
	return d.wrap(path, file, err)
}

func (d *dataDisk) Create(path string) (disk.File, error) {
	file, err := d.Disk.Create(path)
	return d.wrap(path, file, err)
}

func (f dataFile) Close() error {
	f.disk.count(-1)
	return f.File.Close()
}

// split writes documents until there are enough data files, and returns the documents.
func split(t testing.TB, s *shelf.Shelf, fileCount int) map[string]string {
	t.Helper()
	want := map[string]string{}
	for number := 0; len(s.Parts()) < fileCount; number++ {
		id := fmt.Sprint(number)
		want[id] = "0"
		write(t, s, id, "0")
		maintain(t, s)
	}
	return want
}

// inFile returns a document of each data file, by the number of the file.
func inFile(s *shelf.Shelf, ids map[string]string) map[uint64]string {
	found := map[uint64]string{}
	for number, covered := range s.Parts() {
		for id := range ids {
			if covered.Covers(part.Hash(id)) && (found[number] == "" || id < found[number]) {
				found[number] = id
			}
		}
	}
	return found
}

// Eight users need all of the 50 data files again and again, and there is room for two of them. Whoever works just now needs one more.
func TestBudget(t *testing.T) {
	const userCount, fileCount, files = 8, 50, 2
	d := &dataDisk{Disk: newDisk(t)}
	s := open(t, d, splitting())
	want := split(t, s, fileCount)
	check(t, s.Close())
	if d.open != 0 {
		t.Fatalf("%d data files are open", d.open)
	}
	const indexSize = 6 * (56 + 3) // of a file with more documents than any
	settings := splitting()
	settings.Budget = shelf.NewBudget(files*indexSize, files)
	s = open(t, d, settings)
	d.most = 0
	ids := make([][]string, userCount)
	for id := range want {
		user := int(part.Hash(id) % userCount)
		ids[user] = append(ids[user], id)
	}
	var group sync.WaitGroup
	var mostMemory [userCount]int64
	written := make([]map[string]string, userCount)
	for user := range userCount {
		slices.Sort(ids[user])
		group.Go(func() {
			random := rand.New(rand.NewPCG(1, uint64(user)))
			values := map[string]string{}
			for number := range 300 {
				id := ids[user][random.IntN(len(ids[user]))]
				if random.IntN(3) == 0 {
					values[id] = fmt.Sprint(number)
					if _, err := s.Write(id, []byte(values[id])); err != nil {
						t.Error(err)
					}
				} else if document, err := s.Read(id); err != nil || values[id] != "" && string(document.Data) != values[id] {
					t.Errorf("document %s is %q, %v, want %q", id, document.Data, err, values[id])
				}
				mostMemory[user] = max(mostMemory[user], s.Memory())
			}
			written[user] = values
		})
	}
	group.Wait()
	if d.most > files+userCount {
		t.Errorf("%d data files were open at the same time, want at most %d", d.most, files+userCount)
	}
	if most := slices.Max(mostMemory[:]); most > (files+userCount)*indexSize {
		t.Errorf("the indexes had %d bytes, want at most %d", most, (files+userCount)*indexSize)
	}
	if memory := s.Memory(); d.open > files || memory > files*indexSize {
		t.Errorf("at the end, %d files are open and the indexes have %d bytes, want at most %d and %d", d.open, memory, files, files*indexSize)
	}
	for _, values := range written {
		for id, data := range values {
			want[id] = data
		}
	}
	expect(t, s, want)
	if memory := s.Memory(); d.open > files || memory > files*indexSize {
		t.Errorf("after reading everything, %d files are open and the indexes have %d bytes", d.open, memory)
	}
	check(t, s.Close())
	expect(t, open(t, d, plain()), want)
}

func TestCollectionsShareTheirBudget(t *testing.T) {
	d := &dataDisk{Disk: newDisk(t)}
	settings := plain()
	settings.Budget = shelf.NewBudget(1, 1)
	first, err := shelf.Open(d, "db/First", settings)
	check(t, err)
	second, err := shelf.Open(d, "db/Second", settings)
	check(t, err)
	for range 3 {
		for _, s := range []*shelf.Shelf{first, second} {
			write(t, s, "apple", "1")
			if _, err := s.Read("apple"); err != nil {
				t.Fatal(err)
			}
			if total := first.Memory() + second.Memory(); d.open != 1 || s.Memory() == 0 || total != s.Memory() {
				t.Errorf("%d data files are open, and the indexes have %d and %d bytes, want one file and one index", d.open, first.Memory(), second.Memory())
			}
		}
	}
	check(t, first.Close())
	if files := settings.Budget.Files(); files > 1 {
		t.Errorf("after closing a collection, the budget knows %d files", files)
	}
	write(t, second, "apple", "2")
	check(t, second.Close())
	if files := settings.Budget.Files(); files != 0 || d.open != 0 {
		t.Errorf("after closing both, the budget knows %d files, and %d are open", files, d.open)
	}
}

// A computer allows only a certain number of open files for all programs together, and a collection with a million documents has hundreds.
func TestLargeCollectionNeedsFewFiles(t *testing.T) {
	parts := []part.Part{{}}
	for range 9 {
		var halves []part.Part
		for _, one := range parts {
			first, second := one.Halves()
			halves = append(halves, first, second)
		}
		parts = halves
	}
	prepared, created := filesOf(t, parts, 1, func(uint64) []record.Record { return nil })
	check(t, created.Close())
	for _, name := range []string{"after a crash", "after closing"} {
		d := &dataDisk{Disk: prepared}
		settings := plain()
		settings.Budget = shelf.NewBudget(0, 256)
		s := open(t, d, settings)
		if d.most > 3 {
			t.Errorf("%s: opening needs %d data files at once", name, d.most)
		}
		for range s.After(0, "") { // There are no documents at first, so nobody needs the files again.
		}
		if d.most > 257 {
			t.Errorf("%s: listing everything needs %d data files at once", name, d.most)
		}
		for number := range 2000 {
			write(t, s, fmt.Sprint(number), "1")
		}
		if d.open != 256 || d.most > 257 {
			t.Errorf("%s: %d data files are open, and there were %d, want 256", name, d.open, d.most)
		}
		if name == "after a crash" {
			prepared.Restart()
			settings.Budget = shelf.NewBudget(0, 256)
			s = open(t, d, settings)
		}
		check(t, s.Close())
	}
}

// The system can forget a write to a closed file that fails later, so the file is flushed first. If that fails, nobody knows what the
// drive has.
func TestFailedFlushBeforeClosing(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	settings := splitting()
	settings.Budget = shelf.NewBudget(0, 1)
	s := open(t, hook, settings)
	want := split(t, s, 2)
	documents := inFile(s, want)
	numbers := s.DataFiles()
	set := func(number uint64) error {
		_, err := s.Write(documents[number], []byte("1"))
		return err
	}
	check(t, set(numbers[0]))
	want[documents[numbers[0]]] = "1"
	check(t, s.Flush())
	hook.before = func(path string) error {
		if path == folder+"/"+datafile.Name(numbers[0]) {
			return errTest
		}
		return nil
	}
	check(t, set(numbers[1])) // This change is complete before the other file is closed.
	want[documents[numbers[1]]] = "1"
	hook.before = nil
	if err := set(numbers[1]); !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, errTest) {
		t.Errorf("Write returned %v, want ErrUnavailable and the error of the disk", err)
	}
	expect(t, s, want)
	d.Restart()
	expect(t, open(t, d, plain()), want)
}

// A data file is damaged while it is closed, and its index is in memory. Whoever opens it again must notice that before anything is
// written to the wrong place, or documents seem to be the only damaged ones.
func TestFileIsExaminedWhenItIsOpenedAgain(t *testing.T) {
	for name, damage := range map[string]func(content, other []byte) []byte{
		"missing":      func([]byte, []byte) []byte { return nil },
		"empty":        func([]byte, []byte) []byte { return []byte{} },
		"shorter":      func(content, _ []byte) []byte { return content[:len(content)-1] },
		"another file": func(content, other []byte) []byte { return append(other, make([]byte, len(content))...) },
		"header":       func(content, _ []byte) []byte { content[20] ^= 1; return content },
	} {
		for use, do := range map[string]func(s *shelf.Shelf, id string) error{
			"Read":   func(s *shelf.Shelf, id string) error { _, err := s.Read(id); return err },
			"Write":  func(s *shelf.Shelf, id string) error { _, err := s.Write(id, []byte("new")); return err },
			"Delete": func(s *shelf.Shelf, id string) error { return s.Delete(id) },
			"Scan": func(s *shelf.Shelf, _ string) error {
				return s.Scan(func() error { return nil }, func(shelf.Document) error { return nil })
			},
		} {
			d := newDisk(t)
			s := open(t, d, splitting())
			want := split(t, s, 2)
			check(t, s.Close())
			settings := splitting()
			settings.Budget = shelf.NewBudget(0, 1)
			s = open(t, d, settings)
			expect(t, s, want)
			documents, numbers := inFile(s, want), s.DataFiles()
			if _, err := s.Read(documents[numbers[1]]); err != nil {
				t.Fatal(err)
			}
			path := folder + "/" + datafile.Name(numbers[0])
			d.SetContent(path, damage(d.Content(path), d.Content(folder+"/"+datafile.Name(numbers[1]))))
			id := documents[numbers[0]]
			err := do(s, id)
			var wantedFiles []uint64
			switch isDamaged := name != "header"; {
			case isDamaged:
				wantedFiles = []uint64{numbers[0]}
				if isRead := use == "Read" || use == "Scan"; isRead != errors.Is(err, shelf.ErrUnreadable) {
					t.Errorf("%s, %s returned %v", name, use, err)
				}
			case err != nil:
				t.Errorf("%s, %s returned %v", name, use, err)
			}
			if damaged := s.DamagedFiles(); !slices.Equal(damaged, wantedFiles) {
				t.Errorf("%s, after %s, the files %v are damaged, want %v", name, use, damaged, wantedFiles)
			}
			state := map[string]string{"Write": "new", "Delete": "missing"}[use]
			if state == "" {
				continue
			}
			for range 2 {
				expectStates(t, s, map[string]string{id: state})
				d.Restart()
				s = open(t, d, plain())
			}
		}
	}
}

// The index was loaded before the file was damaged, so only copying notices it.
func TestCopyingFindsDamage(t *testing.T) {
	for _, limits := range []shelf.Limits{splitting().Limits, cleaning().Limits} {
		d := newDisk(t)
		settings := plain()
		settings.Limits = limits
		settings.Budget = shelf.NewBudget(0, 1)
		s := open(t, d, settings)
		want := split(t, s, 2)
		documents, numbers := inFile(s, want), s.DataFiles()
		for number := range 12 {
			if limits.OldBytes < 1000 {
				write(t, s, documents[numbers[0]], strings.Repeat("x", 50))
			} else if id := fmt.Sprint("more ", number); s.Parts()[numbers[0]].Covers(part.Hash(id)) {
				write(t, s, id, "1")
			}
		}
		write(t, s, documents[numbers[1]], "1") // This closes the other file.
		path := folder + "/" + datafile.Name(numbers[0])
		d.SetContent(path, nil)
		check(t, s.Maintain())
		if damaged := s.DamagedFiles(); !slices.Equal(damaged, numbers[:1]) {
			t.Errorf("the files %v are damaged, want %v", damaged, numbers[:1])
		}
		check(t, s.Maintain())
	}
}

// A file that follows a damaged one must keep its deletions, and they need memory like documents.
func TestFollowerWithManyDeletionsIsSplit(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	const count = 12
	for number := range count {
		write(t, s, fmt.Sprint(number), "1")
	}
	check(t, s.Close())
	d.SetContent(files(t, d, ".data")[0], nil)
	s = open(t, d, splitting())
	want := map[string]string{"other": "unreadable"}
	for number := range count {
		check(t, s.Delete(fmt.Sprint(number)))
		want[fmt.Sprint(number)] = "missing"
	}
	for range 3 {
		maintain(t, s)
	}
	if len(s.Parts()) < 3 {
		t.Errorf("there are the files %v, want at least 3 for %d deletions", s.Parts(), count)
	}
	expectStates(t, s, want)
	d.Restart()
	expectStates(t, open(t, d, plain()), want)
}

// Only few files are written at the same time, so not each of them can keep the memory for its largest document.
func TestManyFilesNeedLittleMemory(t *testing.T) {
	const size = 1900 << 10
	settings := splitting()
	settings.Limits.Journal = 1 << 40
	s, err := shelf.Open(disk.System{}, filepath.Join(t.TempDir(), "Orders"), settings)
	check(t, err)
	want := split(t, s, 16)
	heap := func() int64 {
		runtime.GC()
		runtime.GC() // Pools keep something for one more time.
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		return int64(memory.HeapAlloc)
	}
	before, body := heap(), bytes.Repeat([]byte("x"), size)
	for _, id := range inFile(s, want) {
		_, err := s.Write(id, body)
		check(t, err)
	}
	if used := heap() - before; used > 4*size {
		t.Errorf("after a large write to each of 16 files, %d bytes stay in memory, want at most %d", used, 4*size)
	}
	check(t, s.Close())
}

func TestDefaultBudget(t *testing.T) {
	want := shelf.OpenFilesFor(disk.OpenFileLimit())
	if memory, openFiles := shelf.NewBudget(0, 0).Limits(); memory != 64<<20 || openFiles != want {
		t.Errorf("the default is %d bytes and %d files, want 64 MB and %d", memory, openFiles, want)
	}
	if _, openFiles := shelf.NewBudget(0, 7).Limits(); openFiles != 7 {
		t.Errorf("there is a limit of %d files, want 7", openFiles)
	}
}

// The rest of the program needs files too, for example for its network connections.
func TestOpenFilesForLimitOfTheProgram(t *testing.T) {
	for limit, want := range map[uint64]int64{
		0: 64, 100: 64, 256: 64, 260: 65, 1024: 256, 10_240: 2560, 16_384: 4096, 1_048_576: 4096, math.MaxUint64: 4096,
	} {
		if got := shelf.OpenFilesFor(limit, nil); got != want {
			t.Errorf("a program that can open %d files gets %d, want %d", limit, got, want)
		}
	}
	if got := shelf.OpenFilesFor(0, errors.New("unknown")); got != 256 {
		t.Errorf("without an answer of the system, there are %d files, want 256", got)
	}
}

// What was used last is needed again soon.
func TestOldestIsGivenUpFirst(t *testing.T) {
	sizes := map[*datafile.File]int64{}
	var files []*datafile.File
	names := map[*datafile.File]string{}
	for _, name := range []string{"a", "b", "c", "d"} {
		file := new(datafile.File)
		files, names[file] = append(files, file), name
	}
	var given []string
	s := shelf.NewShare(3, func(file *datafile.File) int64 { return sizes[file] }, func(file *datafile.File) error {
		given, sizes[file] = append(given, names[file]), 0
		return nil
	})
	use := func(index int, size int64) {
		sizes[files[index]] = size
		s.Update(files[index])
	}
	use(0, 1)
	use(1, 1)
	use(2, 1)
	use(0, 1)
	if use(3, 1); !slices.Equal(given, []string{"b"}) {
		t.Errorf("%v were given up, want only b", given)
	}
	if use(2, 3); !slices.Equal(given, []string{"b", "a", "d"}) {
		t.Errorf("%v were given up, want b, a and d", given)
	}
}

// Somebody uses a file when another one should give it up. If that ends just then, nobody else will look at the file again, so it must be
// tried once more. If it goes on, that must not be tried for ever.
func TestBusyFileIsGivenUpLater(t *testing.T) {
	for _, isUsedAgain := range []bool{false, true} {
		sizes := map[*datafile.File]int64{}
		busy, other := new(datafile.File), new(datafile.File)
		var s *shelf.Share
		tries := 0
		s = shelf.NewShare(1, func(file *datafile.File) int64 { return sizes[file] }, func(file *datafile.File) error {
			if file != busy {
				return nil // It is in use too.
			}
			if tries++; tries > 1 {
				sizes[file] = 0
			} else if isUsedAgain {
				s.Update(busy)
			}
			return nil
		})
		for _, file := range []*datafile.File{busy, other} {
			sizes[file] = 1
			s.Update(file)
		}
		want := 1
		if isUsedAgain {
			want = 2
		}
		if tries != want {
			t.Errorf("used again: %t. It was tried %d times, want %d", isUsedAgain, tries, want)
		}
	}
}

// A file was replaced after it was chosen. That is no failed flush, so nothing happens to its collection, which is missing here.
func TestReplacedFileCannotBeGivenUp(t *testing.T) {
	sizes := map[*datafile.File]int64{}
	s := shelf.NewShare(1, func(file *datafile.File) int64 { return sizes[file] }, func(file *datafile.File) error {
		sizes[file] = 0
		return fmt.Errorf("flushing: %w", fs.ErrClosed)
	})
	for range 3 {
		file := new(datafile.File)
		sizes[file] = 1
		s.Update(file)
	}
}

// Files that nobody uses any more must not count, or there is less and less room for the others.
func TestReplacedFilesLeaveTheBudget(t *testing.T) {
	d := newDisk(t)
	settings := splitting()
	settings.Budget = shelf.NewBudget(0, 0)
	s := open(t, d, settings)
	split(t, s, 8)
	if known, inUse := settings.Budget.Files(), len(s.Parts()); known > inUse {
		t.Errorf("after splitting, the budget knows %d files, want at most %d", known, inUse)
	}
	check(t, s.Close())
	settings.Budget = shelf.NewBudget(0, 0)
	s = open(t, d, settings)
	damageRecord(t, d, folder+"/"+datafile.Name(s.DataFiles()[0]), 0)
	for range s.After(0, "") { // This opens all files, and finds the damage.
	}
	if known, inUse := settings.Budget.Files(), len(s.Parts()); known > inUse || len(s.DamagedFiles()) != 1 {
		t.Errorf("after damage of the files %v, the budget knows %d files, want at most %d", s.DamagedFiles(), known, inUse)
	}
}

// Before the earlier journal is deleted, each changed data file is flushed and read.
func TestNewJournalNeedsFewFiles(t *testing.T) {
	d := &dataDisk{Disk: newDisk(t)}
	settings := splitting()
	settings.Limits.Journal = 1 << 20
	s := open(t, d, settings)
	want := split(t, s, 20)
	check(t, s.Close())
	settings.Limits = shelf.Limits{Documents: 1000, Journal: 900}
	settings.Budget = shelf.NewBudget(1, 2)
	s = open(t, d, settings)
	d.most = 0
	for number, id := range inFile(s, want) {
		if s.IsJournalFull() {
			t.Fatalf("there was no space for a change of file %d", number)
		}
		want[id] = "1"
		write(t, s, id, "1")
	}
	before := files(t, d.Disk.(*simulated.Disk), ".journal")
	check(t, s.Maintain())
	if slices.Equal(files(t, d.Disk.(*simulated.Disk), ".journal"), before) {
		t.Fatal("there is no new journal")
	}
	if d.most > 3 || d.open > 2 {
		t.Errorf("%d data files were open at the same time, and %d are now, want at most 3 and 2", d.most, d.open)
	}
	expect(t, s, want)
}

// Others use each file again as soon as it was given up. Whoever just used a file must not do that work for ever.
func TestBudgetGivesUpAfterAWhile(t *testing.T) {
	d := newDisk(t)
	const count, most = 5, 100
	calls, isNested := 0, false
	var limited *shelf.Share
	limited = shelf.NewShare(1, func(*datafile.File) int64 {
		if calls > most {
			return 0 // This ends the test.
		}
		return 1
	}, func(file *datafile.File) error {
		if calls++; !isNested {
			isNested = true
			limited.Update(file)
			isNested = false
		}
		return nil
	})
	check(t, d.CreateFolder(folder))
	for number := range uint64(count) {
		file, err := datafile.Create(d, folder, newHeader(t, d, record.DataFile, number), false, plain().Keys)
		check(t, err)
		calls = 0
		if limited.Update(file); calls > most {
			t.Fatalf("with %d files, one update gave up more than %d", number+1, most)
		}
	}
}

// Somebody moves the folder of a running program away and puts a copy in its place, which another program uses. A file that the budget closed
// must not be opened in the copy.
func TestClosedFileInReplacedFolder(t *testing.T) {
	d := newDisk(t)
	settings := splitting()
	settings.Budget = shelf.NewBudget(0, 1)
	counted := &dataDisk{Disk: d}
	s := open(t, counted, settings)
	want := split(t, s, 2)
	check(t, s.Close())
	s = open(t, counted, settings)
	documents, numbers := inFile(s, want), s.DataFiles()
	write(t, s, documents[numbers[0]], "0")
	write(t, s, documents[numbers[1]], "0") // This closes the first file.
	check(t, s.Flush())
	copied := allFiles(t, d)
	check(t, d.Rename(folder, "db/Old"))
	check(t, d.CreateFolder(folder))
	for path, content := range copied {
		if !strings.HasSuffix(path, shelf.LockName) {
			d.SetContent(path, []byte(content))
		}
	}
	other := open(t, d, plain())
	id := documents[numbers[0]]
	write(t, other, id, "of the other program")
	check(t, other.Flush())
	before := allFiles(t, d)
	if _, err := s.Write(id, []byte("of the first program")); err == nil || errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Write returned %v, want an error that is not about damage", err)
	}
	if document, err := s.Read(id); err == nil || errors.Is(err, shelf.ErrUnreadable) || errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Read returned %q, %v, want an error that is not about damage", document.Data, err)
	}
	if !maps.Equal(allFiles(t, d), before) {
		t.Error("the files of the other program were changed")
	}
	expectStates(t, other, map[string]string{id: "of the other program"})
	check(t, d.Remove(folder+"/"+datafile.Name(numbers[0])))
	if _, err := s.Read(id); err == nil || errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("without the file, Read returned %v, want an error that is not about damage", err)
	}
	if counted.open != 1 {
		t.Errorf("%d data files are open, want only that of the last write", counted.open)
	}
}
