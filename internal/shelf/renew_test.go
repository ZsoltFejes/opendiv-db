package shelf_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// journalSize is the limit of renewing. A small change needs about 60 bytes.
const journalSize = 600

// renewing returns settings with which a new journal starts after about 10 small changes, and nothing is split or cleaned.
func renewing() shelf.Settings {
	return shelf.Settings{Keys: encryption.Plain{}, Limits: shelf.Limits{Journal: journalSize}}
}

// fill writes documents until there is work for Maintain, and returns their states.
func fill(t testing.TB, s *shelf.Shelf, count *int) map[string]string {
	t.Helper()
	want := map[string]string{}
	for number := 0; *count == 0; number++ {
		if number > 100 {
			t.Fatal("there is no work after 100 writes")
		}
		id := fmt.Sprint("filled ", number%7)
		want[id] = fmt.Sprint(number)
		write(t, s, id, want[id])
	}
	*count = 0
	return want
}

func TestNewJournalTakesThePlaceOfALongOne(t *testing.T) {
	d := newDisk(t)
	settings, count := calls(renewing())
	s := open(t, d, settings)
	for round := range 3 {
		old := files(t, d, ".journal")
		want := fill(t, s, count)
		last := s.LastWrite()
		check(t, s.Maintain())
		journals := files(t, d, ".journal")
		if len(journals) != 1 || slices.Equal(journals, old) {
			t.Fatalf("round %d: the journal is %v, and it was %v", round, journals, old)
		}
		content := onlyJournal(t, d)
		if content.Start == nil || content.Start.First != last+1 || content.Start.Files != nil || content.Proven != last {
			t.Errorf("round %d: the journal starts with %+v, and write %d was on the drive, want that for %d", round, content.Start, content.Proven, last)
		}
		list, number := lastList(t, d)
		if len(content.Records) != 1 || number != last+1 || list[0].Last != last || s.LastFlushed() != number {
			t.Errorf("round %d: the journal has %d records and the list %+v with number %d", round, len(content.Records), list, number)
		}
		expect(t, s, want)
		d.Restart()
		s = open(t, d, settings)
		expect(t, s, want)
	}
}

// Nobody needs a replaced data file any more when its journal is gone. One that is replaced later stays with the new journal.
func TestReplacedFilesGoWithTheirJournal(t *testing.T) {
	d := newDisk(t)
	settings := splitting()
	settings.Limits.Journal = journalSize
	s := open(t, d, settings)
	want := map[string]string{}
	add := func(first, count int) {
		for number := first; number < first+count; number++ {
			want[fmt.Sprint(number)] = "1"
			write(t, s, fmt.Sprint(number), "1")
		}
	}
	add(0, 5)
	if maintain(t, s); !slices.Equal(s.ReplacedFiles(), []uint64{1}) || len(files(t, d, "1.data")) != 1 {
		t.Fatalf("the replaced files are %v, want file 1", s.ReplacedFiles())
	}
	before := files(t, d, ".journal")
	add(0, 5)
	add(0, 5)
	if maintain(t, s); slices.Equal(files(t, d, ".journal"), before) {
		t.Fatal("there is no new journal")
	}
	left := s.ReplacedFiles()
	if d.Content(folder+"/"+datafile.Name(1)) != nil || slices.Contains(left, 1) {
		t.Errorf("file 1 is still there, and the replaced files are %v", left)
	}
	add(10, 10)
	maintain(t, s)
	left = s.ReplacedFiles()
	if len(left) == 0 {
		t.Fatal("no file was replaced")
	}
	for _, number := range left {
		if d.Content(folder+"/"+datafile.Name(number)) == nil {
			t.Errorf("file %d is gone, and the journal has its writes", number)
		}
	}
	expect(t, s, want)
	d.Restart()
	s = open(t, d, plain())
	expect(t, s, want)
	if after := s.ReplacedFiles(); !slices.Equal(after, left) {
		t.Errorf("after a crash, the replaced files are %v, want %v", after, left)
	}
}

// twoHalves returns a collection with two data files whose journal is long enough for a new one, and its documents. One of them was changed
// and deleted before the first file was split, so only the replaced file and the journal have these writes.
func twoHalves(t *testing.T, d *flushHook) (s *shelf.Shelf, want map[string]string) {
	t.Helper()
	settings := splitting()
	first := open(t, d, settings)
	want = map[string]string{}
	set := func(s *shelf.Shelf, id, data string) {
		write(t, s, id, data)
		want[id] = data
	}
	set(first, "early", "1")
	check(t, first.Close())
	settings.Limits.Journal = journalSize
	s = open(t, d, settings)
	set(s, "gone", "1")
	set(s, "gone", "2")
	check(t, s.Delete("gone"))
	want["gone"] = "missing"
	for number := range 5 {
		set(s, fmt.Sprint(number), "1")
	}
	if maintain(t, s); len(s.Parts()) != 2 {
		t.Fatalf("there are the files %v, want 2", s.Parts())
	}
	for number := range 5 {
		set(s, fmt.Sprint(number), "2")
	}
	return s, want
}

// Others write while the data files are flushed. The list may only say what was on the drive at the time of each flush.
func TestListIsTrueWhileOthersWrite(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s, want := twoHalves(t, hook)
	moments, isWriting := 0, false
	hook.before = func(path string) error {
		if isWriting || !strings.HasSuffix(path, datafile.Suffix) {
			return nil
		}
		isWriting = true
		defer func() { isWriting = false }()
		moments++
		for number := range 5 {
			id := fmt.Sprint(number)
			want[id] = fmt.Sprint("during ", moments)
			write(t, s, id, want[id])
		}
		return nil
	}
	check(t, s.Maintain())
	hook.before = nil
	if moments < 2 {
		t.Fatalf("there were %d flushes of data files, want one for each", moments)
	}
	list, _ := lastList(t, d)
	expectParts(t, list)
	for _, info := range list {
		known := 0
		for _, one := range dataRecords(t, d, info.Number) {
			if one.Number <= info.Last {
				known++
			}
		}
		if known > info.Records {
			t.Errorf("file %d has %d records up to write %d, and the list says %d", info.Number, known, info.Last, info.Records)
		}
	}
	expectStates(t, s, want)
	d.Restart()
	expectStates(t, open(t, d, plain()), want)
}

// Without anybody who calls Maintain, writers do the work themselves.
func TestJournalsStaySmallWithoutMaintain(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, renewing())
	want := map[string]string{}
	const overhead = 2 * 2 * 4600 // the headers, the start and the list of two journals
	seen := map[string]bool{}
	for number := range 300 {
		id := fmt.Sprint(number % 10)
		want[id] = fmt.Sprint(number)
		write(t, s, id, want[id])
		total := 0
		for _, path := range files(t, d, ".journal") {
			total, seen[path] = total+len(d.Content(path)), true
		}
		if total > overhead+2*journalSize {
			t.Fatalf("after %d writes, the journals have %d bytes", number+1, total)
		}
	}
	if len(seen) < 20 {
		t.Errorf("there were only %d journals", len(seen))
	}
	expect(t, s, want)
}

// A writer that is faster than Maintain waits for it, and all others can go on until the new journal is long too.
func TestFastWriterWaitsForMaintain(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s, want := twoHalves(t, hook)
	const count = 100
	written, isDone := make(chan int, count), make(chan struct{})
	isStarted := false
	hook.before = func(path string) error {
		if isStarted || !strings.HasSuffix(path, datafile.Suffix) {
			return nil
		}
		isStarted = true
		hook.before = nil
		before := len(d.Content(files(t, d, ".journal")[1]))
		go func() {
			defer close(isDone)
			for number := range count {
				if _, err := s.Write("fast", []byte(fmt.Sprint(number))); err != nil {
					t.Error(err)
				}
				written <- number
			}
		}()
		time.Sleep(50 * time.Millisecond) // time to do it wrong
		size := len(d.Content(files(t, d, ".journal")[1])) - before
		if first := len(written); size <= journalSize || size > journalSize+size/first {
			t.Errorf("while the data files are flushed, there were %d writes with %d bytes, want that the last one passes %d", first, size, journalSize)
		}
		return nil
	}
	check(t, s.Maintain())
	if !isStarted {
		t.Fatal("no data file was flushed")
	}
	<-isDone
	want["fast"] = fmt.Sprint(count - 1)
	expectStates(t, s, want)
	if journals := files(t, d, ".journal"); len(journals) != 1 {
		t.Errorf("there are the journals %v, want one", journals)
	}
}

// used returns the size of all files together.
func used(t testing.TB, d *simulated.Disk) (size int64) {
	t.Helper()
	for _, content := range allFiles(t, d) {
		size += int64(len(content))
	}
	return size
}

// bytesRead returns how much was read from all files.
func bytesRead(t testing.TB, d *simulated.Disk) (count int64) {
	t.Helper()
	for _, path := range files(t, d, "") {
		count += d.BytesRead(path)
	}
	return count
}

// The drive gets full at any time. Each call returns, and writing works again as soon as there is space.
func TestFullDriveNeverBlocks(t *testing.T) {
	stuck := 0
	fail := func(t *testing.T, s *shelf.Shelf, count int) {
		t.Helper()
		for range count {
			if _, err := s.Write("1", []byte("failed")); !errors.Is(err, syscall.ENOSPC) || errors.Is(err, shelf.ErrUnavailable) {
				t.Fatalf("Write returned %v, want ENOSPC", err)
			}
		}
	}
	fill := func(s *shelf.Shelf, want map[string]string) {
		// A write that fails can make space for the next one, because it finishes a new journal and deletes the earlier one.
		for number, failed := 0, 0; failed < 5; number++ {
			if _, err := s.Write("1", []byte(fmt.Sprint(number))); err != nil {
				failed++
				continue
			}
			want["1"], failed = fmt.Sprint(number), 0
		}
	}
	// Left is what is free when there is no space for anything that is necessary. A damaged file is followed by one with a header and some
	// writes, for which the journal needs a record too.
	each := func(t *testing.T, isDamaged bool, left int64) {
		for space := int64(0); space < 20_000; space += 500 {
			d := newDisk(t)
			s, want := twoHalves(t, &flushHook{Disk: d})
			if isDamaged {
				for number := range s.Parts() {
					damageRecord(t, d, folder+"/"+datafile.Name(number), 0)
				}
			}
			d.SetSpace(used(t, d) + space)
			if err := s.Maintain(); err != nil && !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("Maintain returned %v, want ENOSPC", err)
			}
			fill(s, want)
			d.SetSpace(used(t, d) + left)
			fill(s, want)
			if len(files(t, d, ".journal")) == 2 {
				stuck++
			}
			fail(t, s, 10)
			before := bytesRead(t, d)
			fail(t, s, 100)
			if read := bytesRead(t, d) - before; read > 10_000 {
				t.Errorf("space for %d bytes: 100 failed writes read %d bytes", space, read)
			}
			d.SetSpace(-1)
			write(t, s, "1", "again")
			want["1"] = "again"
			if isDamaged {
				want["early"] = "unreadable"
				want["gone"] = state(t, s, "gone")
				check(t, s.Maintain())
			}
			expectStates(t, s, want)
			d.Restart()
			expectStates(t, open(t, d, plain()), want)
		}
	}
	for _, isDamaged := range []bool{false, true} {
		for _, left := range []int64{0, 100, 200, 400, 1000, 4000, 5000, 6000} {
			t.Run(fmt.Sprintf("damage %t, %d bytes left", isDamaged, left), func(t *testing.T) { each(t, isDamaged, left) })
		}
	}
	if stuck < 5 {
		t.Errorf("only %d times, there were two journals when the drive was full", stuck)
	}
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "1", "1")
	d.SetSpace(used(t, d))
	fail(t, s, 10_000)
	d.SetSpace(-1)
	write(t, s, "1", "again")
	expect(t, s, map[string]string{"1": "again"})
}

// eachStop stops the change to a new journal at each of its operations, with writes of others in between, and calls visit with what is left.
// Want has all values that a document can have then. If only what was flushed is certain, a power failure is possible.
func eachStop(t *testing.T, seed uint64, isPowerFailure bool, visit func(d *simulated.Disk, operation int, want map[string][]string)) {
	t.Helper()
	for operation, isComplete := 0, false; !isComplete; operation++ {
		d := newDisk(t).Clone(rand.New(rand.NewPCG(uint64(operation), seed)))
		hook := &flushHook{Disk: d}
		s, before := twoHalves(t, hook)
		check(t, s.Flush())
		want := map[string][]string{}
		for id, data := range before {
			want[id] = []string{data}
		}
		isWriting, moments := false, 0
		hook.before = func(path string) error {
			if isWriting || !strings.HasSuffix(path, datafile.Suffix) {
				return nil
			}
			isWriting = true
			defer func() { isWriting = false }()
			moments++
			for number := range 5 {
				if s.IsJournalFull() {
					return nil // Another write would wait for this change.
				}
				id, data := fmt.Sprint(number), fmt.Sprint("during ", moments)
				want[id] = append(want[id], data)
				if _, err := s.Write(id, []byte(data)); err != nil || isPowerFailure && (number%2 == 1 || s.Flush() != nil) {
					continue
				}
				want[id] = []string{data}
			}
			return nil
		}
		hook.flushed = hook.before // These writes are not on the drive, and the list must not say so.
		d.StopAfter(operation)
		isComplete = s.Maintain() == nil
		if isPowerFailure {
			d.FailPower()
		} else {
			d.Restart()
		}
		visit(d, operation, want)
	}
}

// One place is damaged while there are two journals, or right after the earlier one is gone. A changed byte in a journal does nothing,
// because everything is in the data files too. A journal that is cut or missing can stop the collection.
func TestDamageWhileTheJournalChanges(t *testing.T) {
	t.Parallel()
	opened, stopped := 0, 0
	eachStop(t, 1, false, func(d *simulated.Disk, operation int, want map[string][]string) {
		before := allFiles(t, d)
		try := func(what, path string, isAllowed func(id, got string) bool, canStop bool) {
			t.Helper()
			defer restoreFiles(t, d, before)
			defer d.Restart()
			for range 2 {
				s, err := shelf.Open(d, folder, plain())
				if err != nil {
					if !canStop || !errors.Is(err, shelf.ErrUnavailable) {
						t.Fatalf("stopped at operation %d, %s is %s: Open returned %v", operation, path, what, err)
					}
					stopped++
					return
				}
				opened++
				for id, possible := range want {
					if got := state(t, s, id); !slices.Contains(possible, got) && !isAllowed(id, got) {
						t.Fatalf("stopped at operation %d, %s is %s: document %s is %s, want one of %q", operation, path, what, id, got, possible)
					}
				}
				d.Restart()
			}
		}
		never := func(string, string) bool { return false }
		unreadable := func(_, got string) bool { return got == "unreadable" }
		for path, content := range before {
			if content == "" {
				continue // It is the lock.
			}
			isJournal, isAllowed := strings.HasSuffix(path, journal.Suffix), unreadable
			if isJournal {
				isAllowed = never
			}
			d.SetContent(path, nil)
			try("missing", path, isAllowed, isJournal)
			for index := range countRecords(d, path) {
				damageRecord(t, d, path, index)
				try(fmt.Sprint("damaged in record ", index), path, isAllowed, false)
			}
			for _, end := range recordEnds([]byte(content)) {
				d.SetContent(path, []byte(content[:end]))
				try(fmt.Sprint("cut at ", end), path, isAllowed, isJournal)
			}
		}
	})
	t.Logf("RESULT the collection was opened %d times, and could not be opened %d times", opened, stopped)
	if opened < 100 || stopped == 0 {
		t.Errorf("the collection was opened %d times, and could not be opened %d times", opened, stopped)
	}
}

// Closing leaves only a short journal. Without changes, there is nothing to do.
func TestClosingStartsNewJournal(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	want := map[string]string{}
	for number := range 100 {
		want[fmt.Sprint(number)] = "1"
		write(t, s, fmt.Sprint(number), "1")
	}
	check(t, s.Close())
	journals := files(t, d, ".journal")
	for _, one := range onlyJournal(t, d).Records {
		if len(journals) != 1 || one.Kind != record.List && one.Kind != record.Closed {
			t.Fatalf("there are the journals %v, and a record of kind %d", journals, one.Kind)
		}
	}
	before := d.Operations()
	s = open(t, d, plain())
	expect(t, s, want)
	check(t, s.Close())
	if after := d.Operations(); after != before || !slices.Equal(files(t, d, ".journal"), journals) {
		t.Errorf("without a change, there were %d operations", after-before)
	}
	s = open(t, d, plain())
	write(t, s, "1", "2")
	want["1"] = "2"
	check(t, s.Close())
	if after := files(t, d, ".journal"); len(after) != 1 || slices.Equal(after, journals) {
		t.Errorf("after a change, there are the journals %v, want a new one", after)
	}
	expect(t, open(t, d, plain()), want)
}

func TestClosingOnFullDrive(t *testing.T) {
	failed, ended := 0, 0
	for space, isClosed := int64(0), false; !isClosed; space += 500 {
		simulated := newDisk(t)
		d := &countedDisk{Disk: simulated}
		s := open(t, d, plain())
		write(t, s, "apple", "1")
		simulated.SetSpace(used(t, simulated) + space)
		err := s.Close()
		if isClosed = err == nil; !isClosed {
			if failed++; !errors.Is(err, syscall.ENOSPC) {
				t.Errorf("Close returned %v, want ENOSPC", err)
			}
		}
		if d.open != 0 {
			t.Errorf("with %d bytes, %d files are still open", space, d.open)
		}
		if content := onlyJournal(t, simulated); !isClosed && content.Closed {
			ended++
		}
		if _, err := s.Write("pear", []byte("1")); !errors.Is(err, shelf.ErrClosed) {
			t.Errorf("after Close, Write returned %v, want ErrClosed", err)
		}
		simulated.SetSpace(-1)
		simulated.FailPower() // Even then, everything is on the drive.
		expect(t, open(t, simulated, plain()), map[string]string{"apple": "1"})
	}
	// The old journal can still say that everything was flushed, so that the next program needs no recovery.
	if failed < 5 || ended < 5 {
		t.Errorf("Close failed %d times, and the journal was ended %d times", failed, ended)
	}
}

// A slow reader has a replaced data file open when that is deleted. It goes on, and others find the documents in the new files.
func TestReplacedFileIsDeletedWhileSomebodyReads(t *testing.T) {
	d := newDisk(t)
	settings := splitting()
	settings.Limits.Journal = journalSize
	s := open(t, d, settings)
	want := map[string]string{}
	for number := range 12 {
		want[fmt.Sprint(number)] = "1"
		write(t, s, fmt.Sprint(number), "1")
	}
	visited := map[string]string{}
	check(t, s.Scan(func() error { return nil }, func(document shelf.Document) error {
		if len(visited) == 0 {
			maintain(t, s)
			for number := range 10 {
				write(t, s, fmt.Sprint(number), "1")
			}
			if maintain(t, s); d.Content(folder+"/"+datafile.Name(1)) != nil {
				t.Error("file 1 is still there")
			}
		}
		visited[document.ID] = string(document.Data)
		return nil
	}))
	if !maps.Equal(visited, want) || len(s.DamagedFiles()) > 0 {
		t.Errorf("Scan found %v, and the files %v count as damaged", visited, s.DamagedFiles())
	}
}

// What is known about damaged files must not get lost with the earlier journal. The file has a write that got lost, and its number was used
// again.
func TestNewJournalKnowsDamagedFiles(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Flush())
	path := files(t, d, ".journal")[0]
	flushed := d.Content(path)
	write(t, s, "apple", "lost")
	d.Restart()
	d.SetContent(path, flushed)
	data := files(t, d, ".data")[0]
	old := d.Content(data)
	d.SetContent(data, nil)
	settings, count := calls(renewing())
	s = open(t, d, settings)
	write(t, s, "apple", "confirmed")
	fill(t, s, count)
	check(t, s.Maintain())
	d.Restart()
	d.SetContent(data, old)
	for range 2 {
		s = open(t, d, settings)
		expectStates(t, s, map[string]string{"apple": "confirmed", "other": "unreadable"})
		if !slices.Contains(s.DamagedFiles(), 1) {
			t.Errorf("the damaged files are %v, want file 1", s.DamagedFiles())
		}
		*count = 0
		fill(t, s, count)
		check(t, s.Maintain())
		d.Restart()
	}
}

// Both halves have changes that are not on the drive when the new journal starts, and the earlier one lost one of them that the
// collection has only in a replaced file.
func TestDamagedWriteOfReplacedFileBehindNewJournal(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s, want := twoHalves(t, hook)
	check(t, s.Flush())
	earlier := files(t, d, ".journal")[0]
	hook.before = func(path string) error {
		if strings.HasSuffix(path, datafile.Suffix) {
			return errTest
		}
		return nil
	}
	if err := s.Maintain(); !errors.Is(err, errTest) || len(files(t, d, ".journal")) != 2 {
		t.Fatalf("Maintain returned %v, and there are the journals %v", err, files(t, d, ".journal"))
	}
	d.Restart()
	before := allFiles(t, d)
	for index := range countRecords(d, earlier) {
		restoreFiles(t, d, before)
		damageRecord(t, d, earlier, index)
		s, err := shelf.Open(d, folder, plain())
		if err != nil {
			t.Fatalf("with record %d damaged, Open returned %v", index, err)
		}
		expectStates(t, s, want)
		if len(s.DamagedFiles()) > 0 {
			t.Errorf("with record %d damaged, the files %v count as damaged", index, s.DamagedFiles())
		}
		d.Restart()
	}
}

// removeHook calls a function instead of removing a file.
type removeHook struct {
	disk.Disk
	remove func(path string) error
}

func (h *removeHook) Remove(path string) error { return h.remove(path) }

// Others put another collection in the place of this one, while everything of this one is on the drive. A new data file must not be created
// in the folder of the other collection, where nobody would remove it.
func TestNoNewDataFileInReplacedFolder(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
	}
	check(t, s.Flush())
	check(t, d.Rename(folder, "db/Old"))
	other := open(t, d, plain())
	write(t, other, "other", "1")
	check(t, other.Close())
	before := allFiles(t, d)
	if err := s.Maintain(); err == nil {
		t.Error("Maintain returned no error")
	}
	if after := allFiles(t, d); !maps.Equal(after, before) {
		t.Errorf("the other collection has the files %v, want %v", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
	}
}

// Others put another collection in the place of this one. It has files with the same names, and they must stay as they are.
func TestNoNewJournalInReplacedFolder(t *testing.T) {
	for name, isStarted := range map[string]bool{"before": false, "while the earlier journal is deleted": true} {
		d := newDisk(t)
		hook := &removeHook{Disk: d}
		settings, count := calls(renewing())
		s := open(t, hook, settings)
		fill(t, s, count)
		check(t, s.Flush())
		replace := func(string) error {
			check(t, d.Rename(folder, "db/Old"))
			other := open(t, d, plain())
			write(t, other, "other", "1")
			d.Restart()
			return errTest
		}
		if hook.remove = replace; isStarted {
			if err := s.Maintain(); !errors.Is(err, errTest) {
				t.Fatalf("%s: Maintain returned %v, want the error of the disk", name, err)
			}
		} else {
			_ = replace("")
		}
		hook.remove = d.Remove
		before := allFiles(t, d)
		for range 2 {
			if err := s.Maintain(); err == nil {
				t.Errorf("%s: Maintain returned no error", name)
			}
		}
		if after := allFiles(t, d); !maps.Equal(after, before) {
			t.Errorf("%s: the other collection has the files %v, want %v", name, slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
		}
	}
}

// A large collection has hundreds of data files, and a new journal must not read those that did not change.
func TestNewJournalReadsOnlyChangedFiles(t *testing.T) {
	d := newDisk(t)
	s, _ := twoHalves(t, &flushHook{Disk: d})
	check(t, s.Maintain())
	paths := files(t, d, ".data")
	before := map[string]int64{}
	for _, path := range paths {
		before[path] = d.BytesRead(path)
	}
	for number := range 20 {
		write(t, s, "always the same document", fmt.Sprint(number))
	}
	check(t, s.Maintain())
	read := 0
	for _, path := range paths {
		if d.BytesRead(path) != before[path] {
			read++
		}
	}
	if len(paths) != 2 || read != 1 {
		t.Errorf("%d of %d data files were read, want 1 of 2", read, len(paths))
	}
}

// Files are read when they are created, and later only if they got changes since then, also from the journal after a crash.
func TestNewJournalReadsNoFileTwice(t *testing.T) {
	d := newDisk(t)
	settings := splitting()
	s := open(t, d, settings)
	want := split(t, s, 4)
	// change writes to some files that are not new, and returns them.
	change := func(count int, areNew map[uint64]part.Part) map[string]bool {
		paths := map[string]bool{}
		documents := inFile(s, want)
		for _, number := range slices.Sorted(maps.Keys(documents)) {
			if _, isNew := areNew[number]; !isNew && len(paths) < count {
				write(t, s, documents[number], "again")
				paths[folder+"/"+datafile.Name(number)] = true
			}
		}
		return paths
	}
	expectRead := func(when string, want map[string]bool) {
		t.Helper()
		before := map[string]int64{}
		for _, path := range files(t, d, datafile.Suffix) {
			before[path] = d.BytesRead(path)
		}
		check(t, s.Close()) // This starts a new journal.
		read := map[string]bool{}
		for path, count := range before {
			if d.Content(path) != nil && d.BytesRead(path) != count { // A replaced file is gone now.
				read[path] = true
			}
		}
		if !maps.Equal(read, want) {
			t.Errorf("%s: the files %v were read, want %v", when, slices.Sorted(maps.Keys(read)), slices.Sorted(maps.Keys(want)))
		}
		s = open(t, d, settings)
	}
	check(t, s.Close())
	s = open(t, d, settings)
	expectRead("after opening", change(2, nil))

	first := s.Parts()[s.DataFiles()[0]]
	for _, id := range idsIn(first, 9) {
		write(t, s, id, "1")
	}
	gone := maintain(t, s)
	if len(gone) != 1 {
		t.Fatalf("%d files were split, want 1", len(gone))
	}
	areNew := map[uint64]part.Part{}
	for number, covered := range s.Parts() {
		if begin, _ := covered.Range(); first.Covers(begin) {
			areNew[number] = covered
		}
	}
	expectRead("after a split", change(1, areNew))

	changed := change(2, nil)
	d.Restart()
	s = open(t, d, settings)
	expectRead("after a crash", changed)

	changed = change(2, nil)
	check(t, s.CloseWithJournal())
	s = open(t, d, settings)
	write(t, s, inFile(s, want)[s.DataFiles()[0]], "again") // Close does nothing if there were no changes.
	expectRead("after closing with a long journal", changed)
}

// There is space for some small changes, but not for a new journal. Then there is no notice for each of them.
func TestFailedJournalIsNotAnnouncedAgainAndAgain(t *testing.T) {
	d := newDisk(t)
	settings, count := calls(renewing())
	settings.Limits.Journal = 4000
	s := open(t, d, settings)
	fill(t, s, count)
	d.SetSpace(used(t, d) + 1500)
	if err := s.Maintain(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Maintain returned %v, want ENOSPC", err)
	}
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
	}
	if *count > 0 {
		t.Errorf("after the error, there were %d notices for 5 changes", *count)
	}
	d.SetSpace(-1)
	fill(t, s, count) // Later, there is another one.
	check(t, s.Maintain())
}

// placeHook calls a function each time when the shelf makes sure that its folder is still there. It does that after each flush.
type placeHook struct {
	disk.Disk
	check func()
}

func (h *placeHook) InPlace(path string, lock disk.Lock) (bool, error) {
	if h.check != nil {
		h.check()
	}
	return h.Disk.InPlace(path, lock)
}

// Somebody writes after the earlier journal was flushed and before the new one takes its place. If that is not on the drive, no later
// write may be confirmed.
func TestLastWritesOfEarlierJournalAreFlushed(t *testing.T) {
	for seed := range uint64(20) {
		d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, 11)))
		hook := &flushHook{Disk: d}
		settings, count := calls(renewing())
		place := &placeHook{Disk: hook}
		s := open(t, place, settings)
		want := fill(t, s, count)
		isFlushed := false
		place.check = func() {
			if isFlushed {
				place.check = nil
				want["earlier"] = "1"
				write(t, s, "earlier", "1")
			}
		}
		hook.before = func(path string) error {
			if isFlushed = true; !strings.HasSuffix(path, datafile.Suffix) {
				return nil
			}
			hook.before = nil
			want["later"] = "1"
			write(t, s, "later", "1")
			check(t, s.Flush())
			d.StopAfter(0)
			return nil
		}
		if err := s.Maintain(); !errors.Is(err, simulated.ErrStopped) || want["earlier"] == "" || want["later"] == "" {
			t.Fatalf("Maintain returned %v, want that it was stopped", err)
		}
		d.FailPower()
		expectStates(t, open(t, d, plain()), want)
	}
}

// If the earlier journal cannot be removed, the next call tries it again, and does nothing else.
func TestFailedRemovalIsTriedAgain(t *testing.T) {
	for name, tryAgain := range map[string]func(s *shelf.Shelf) error{"Maintain": (*shelf.Shelf).Maintain, "Close": (*shelf.Shelf).Close} {
		t.Run(name, func(t *testing.T) { failedRemoval(t, tryAgain) })
	}
}

func failedRemoval(t *testing.T, tryAgain func(s *shelf.Shelf) error) {
	d := newDisk(t)
	hook := &removeHook{Disk: d, remove: func(string) error { return errTest }}
	settings, count := calls(renewing())
	s := open(t, hook, settings)
	want := fill(t, s, count)
	size := 0
	for range 3 {
		if err := s.Maintain(); !errors.Is(err, errTest) {
			t.Fatalf("Maintain returned %v, want the error of the disk", err)
		}
		journals := files(t, d, ".journal")
		if len(journals) != 2 {
			t.Fatalf("there are the journals %v, want both", journals)
		}
		current := len(d.Content(journals[1]))
		if size == 0 {
			size = current
		}
		if current != size {
			t.Errorf("the journal grew from %d to %d bytes", size, current)
		}
	}
	hook.remove = d.Remove
	check(t, tryAgain(s))
	if journals := files(t, d, ".journal"); len(journals) != 1 {
		t.Errorf("there are the journals %v, want one", journals)
	}
	d.Restart()
	s = open(t, d, plain())
	expect(t, s, want)
}

// After an error, the next notice about a long journal comes early. That must not go on after the work was done.
func TestNoticesAfterFailedJournal(t *testing.T) {
	d := newDisk(t)
	hook := &removeHook{Disk: d, remove: func(string) error { return errTest }}
	settings, count := calls(renewing())
	s := open(t, hook, settings)
	fill(t, s, count)
	for range 2 {
		if err := s.Maintain(); !errors.Is(err, errTest) {
			t.Fatalf("Maintain returned %v, want the error of the disk", err)
		}
	}
	hook.remove = d.Remove
	check(t, s.Maintain())
	*count = 0
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
	}
	if *count > 0 {
		t.Errorf("there were %d notices for 5 changes in a new journal", *count)
	}
}

// Two writers want a new journal at the same time. The first one starts it and finds no space to finish that. The second one then has
// nothing to do, and must leave the files alone that the earlier journal needs.
func TestReplacedFilesStayUntilTheirJournalIsGone(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s, want := twoHalves(t, hook)
	for !s.IsJournalFull() {
		write(t, s, "1", "1")
		want["1"] = "1"
	}
	isDone := make(chan struct{})
	hook.before = func(string) error {
		hook.before = func(path string) error {
			if strings.HasSuffix(path, datafile.Suffix) {
				hook.before = nil
				d.SetSpace(used(t, d))
			}
			return nil
		}
		go func() {
			defer close(isDone)
			if _, err := s.Write("second", []byte("1")); !errors.Is(err, syscall.ENOSPC) {
				t.Errorf("the second writer got %v, want ENOSPC", err)
			}
		}()
		time.Sleep(50 * time.Millisecond) // time to wait for the first one
		return nil
	}
	if _, err := s.Write("first", []byte("1")); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("the first writer got %v, want ENOSPC", err)
	}
	<-isDone
	if journals := files(t, d, ".journal"); len(journals) != 2 || d.Content(folder+"/"+datafile.Name(1)) == nil {
		t.Errorf("there are the journals %v and the data files %v, want 2 journals and file 1", journals, files(t, d, ".data"))
	}
	d.SetSpace(-1)
	d.Restart()
	expectStates(t, open(t, d, plain()), want)
}

func TestJournalLimit(t *testing.T) {
	for _, test := range []struct {
		limits     shelf.Limits
		size, want int64
	}{
		{shelf.Limits{}, 0, 4 << 20},
		{shelf.Limits{}, 16 << 20, 4 << 20},
		{shelf.Limits{}, 100 << 20, 25 << 20},
		{shelf.Limits{}, 1 << 40, 64 << 20},
		{shelf.Limits{Journal: 1000}, 100 << 20, 1000},
	} {
		if got := test.limits.JournalLimit(test.size); got != test.want {
			t.Errorf("a collection of %d bytes with %+v has journals of %d bytes, want %d", test.size, test.limits, got, test.want)
		}
	}
}

// A longer journal means that the data files wait less often for the drive.
func TestLargeCollectionHasLongerJournal(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	for number := range 6 {
		write(t, s, fmt.Sprint(number), strings.Repeat("x", 4<<20))
	}
	for range 2 {
		check(t, s.Close())
		s = open(t, d, plain())
		if limit := s.CurrentJournalLimit(); limit < 6<<20 || limit > 7<<20 {
			t.Errorf("the journal can have %d bytes, want a quarter of 24 MB", limit)
		}
	}
}

// Somebody still reads a file that was replaced. The next program may use the folder only when that is over.
func TestCloseWaitsForReaderOfReplacedFile(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
	}
	isClosed := make(chan error, 1)
	visited := 0
	check(t, s.Scan(func() error { return nil }, func(shelf.Document) error {
		if visited++; visited > 1 {
			return nil
		}
		if gone := maintain(t, s); !slices.Equal(gone, []uint64{1}) {
			t.Errorf("the files %v were replaced, want file 1", gone)
		}
		go func() { isClosed <- s.Close() }()
		select {
		case <-isClosed:
			t.Error("the collection was closed while somebody was reading")
			isClosed <- nil
		case <-time.After(50 * time.Millisecond):
		}
		return nil
	}))
	check(t, <-isClosed)
}

// The journal has writes from the time before its list. One of them is damaged, and its data file was split since then. The document has a
// newer version, so only the replaced file still has that write.
func TestDamagedWriteBeforeTheList(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s, want := twoHalves(t, hook)
	moments := 0
	hook.before = func(path string) error {
		if strings.HasSuffix(path, datafile.Suffix) && moments == 0 {
			for moments = range 3 {
				want["changed"] = fmt.Sprint(moments)
				write(t, s, "changed", want["changed"])
			}
		}
		return nil
	}
	check(t, s.Maintain())
	hook.before = nil
	for _, covered := range s.Parts() {
		for number, added := 0, 0; covered.Covers(part.Hash("changed")) && added < 5; number++ {
			if id := fmt.Sprint("more ", number); covered.Covers(part.Hash(id)) {
				want[id] = "1"
				write(t, s, id, "1")
				added++
			}
		}
	}
	journals := files(t, d, ".journal")
	check(t, s.Maintain())
	if len(s.ReplacedFiles()) == 0 || !slices.Equal(files(t, d, ".journal"), journals) || moments != 2 {
		t.Fatalf("the files %v were replaced, and there are the journals %v", s.ReplacedFiles(), files(t, d, ".journal"))
	}
	d.Restart()
	expectAnyRecord(t, d, want)
}

// The journal is long already when the collection is opened.
func TestLongJournalAfterOpening(t *testing.T) {
	for name, end := range map[string]func(d *simulated.Disk, s *shelf.Shelf) error{
		"closed": func(_ *simulated.Disk, s *shelf.Shelf) error { return s.CloseWithJournal() },
		"killed": func(d *simulated.Disk, _ *shelf.Shelf) error { d.Restart(); return nil },
	} {
		d := newDisk(t)
		settings, count := calls(renewing())
		s := open(t, d, settings)
		fill(t, s, count)
		check(t, end(d, s))
		s = open(t, d, settings)
		before := files(t, d, ".journal")
		write(t, s, "apple", "1")
		if check(t, s.Maintain()); slices.Equal(files(t, d, ".journal"), before) {
			t.Errorf("%s: there is no new journal", name)
		}
	}
}
