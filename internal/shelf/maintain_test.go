package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// dataRecords returns all records of a data file that is not encrypted.
func dataRecords(t testing.TB, d disk.Disk, number uint64) []record.Record {
	t.Helper()
	header, err := datafile.ReadHeader(d, folder, number, encryption.Plain{})
	check(t, err)
	file, err := datafile.Open(d, folder, header, datafile.Extent{}, false, encryption.Plain{})
	check(t, err)
	records, isComplete, err := file.Search(record.HeaderSize)
	check(t, errors.Join(err, file.Close()))
	if !isComplete {
		t.Fatalf("data file %d is damaged", number)
	}
	return records
}

func TestLargeFileIsSplit(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	halves := [2]part.Part{}
	halves[0], halves[1] = part.Part{}.Halves()
	want := map[string]string{}
	add := func(half part.Part, count int) {
		for _, id := range idsIn(half, count) {
			if _, exists := want[id]; !exists {
				want[id] = id
				write(t, s, id, id)
			}
		}
	}
	add(halves[0], 3)
	add(halves[1], 1)
	if gone := maintain(t, s); len(gone) > 0 {
		t.Errorf("with 4 documents, the files %v were replaced", gone)
	}
	add(halves[1], 2)
	before := map[string]record.Record{}
	for _, one := range dataRecords(t, d, 1) {
		before[one.ID] = one
	}
	if gone := maintain(t, s); !slices.Equal(gone, []uint64{1}) || len(s.Parts()) != 2 {
		t.Fatalf("with 5 documents, the files %v were replaced, and there are %v", gone, s.Parts())
	}
	for number, wanted := range s.Parts() {
		if !slices.Contains(halves[:], wanted) {
			t.Errorf("file %d has the part %v", number, wanted)
		}
		for _, one := range dataRecords(t, d, number) {
			if old := before[one.ID]; !wanted.Covers(part.Hash(one.ID)) || !reflect.DeepEqual(one, old) {
				t.Errorf("file %d of part %v has the record %v, and it was %v", number, wanted, one, old)
			}
			delete(before, one.ID)
		}
	}
	if len(before) > 0 {
		t.Errorf("the new files do not have %v", before)
	}
	expect(t, s, want)
	if replaced := s.ReplacedFiles(); !slices.Equal(replaced, []uint64{1}) || d.Content(folder+"/"+datafile.Name(1)) == nil {
		t.Errorf("the replaced files are %v, want file 1, which is still there", replaced)
	}
	// Both files are used, now and after opening the collection again.
	add(halves[0], 4)
	add(halves[1], 4)
	expect(t, s, want)
	check(t, s.CloseWithJournal())
	list, _ := lastList(t, d)
	expectParts(t, list)
	for _, info := range list {
		if info.Records != 4 {
			t.Errorf("file %d has %d records, want 4", info.Number, info.Records)
		}
	}
	s = open(t, d, plain())
	expect(t, s, want)
	if replaced := s.ReplacedFiles(); !slices.Equal(replaced, []uint64{1}) {
		t.Errorf("after opening it again, the replaced files are %v, want file 1", replaced)
	}
}

func TestMaintainStops(t *testing.T) {
	d := newDisk(t)
	stopped := make(chan struct{})
	var stopNow bool
	hook := &flushHook{Disk: d, before: func(path string) error {
		if stopNow && strings.HasSuffix(path, ".data") {
			stopNow = false
			close(stopped)
		}
		return nil
	}}
	settings := splitting()
	settings.Stopped = stopped
	s := open(t, hook, settings)
	halves := [2]part.Part{}
	halves[0], halves[1] = part.Part{}.Halves()
	want := map[string]string{}
	add := func(s *shelf.Shelf, half part.Part, count int) {
		for _, id := range idsIn(half, count) {
			want[id] = id
			write(t, s, id, id)
		}
	}
	add(s, halves[0], 4)
	add(s, halves[1], 4)
	maintain(t, s)
	add(s, halves[0], 20)
	add(s, halves[1], 20)
	if len(s.Parts()) != 2 {
		t.Fatalf("there are the files %v, want 2", s.Parts())
	}

	stopNow = true
	check(t, s.Maintain())
	if len(s.Parts()) != 3 {
		t.Errorf("Maintain stopped with the files %v, want only one of the two split", s.Parts())
	}
	if gone := maintain(t, s); len(gone) > 0 {
		t.Errorf("after the stop, Maintain replaced the files %v", gone)
	}
	expect(t, s, want)
	check(t, s.Close())

	// The first change of a file that is too large asks for the work again, also for the other files.
	isAsked := false
	settings.Stopped, settings.NeedsWork = nil, func() { isAsked = true }
	s = open(t, d, settings)
	if isAsked {
		t.Error("opening the collection asked for work, so the comment of Maintain is wrong")
	}
	expect(t, s, want)
	add(s, halves[0], 1)
	add(s, halves[1], 1)
	if !isAsked {
		t.Error("nobody asked for the work that was left")
	}
	for range 3 {
		maintain(t, s)
	}
	for number := range s.Parts() {
		if records := dataRecords(t, d, number); len(records) > 5 {
			t.Errorf("file %d still has %d records", number, len(records))
		}
	}
	expect(t, s, want)
}

func TestLargeContentIsSplit(t *testing.T) {
	settings := splitting()
	settings.Limits = shelf.Limits{Documents: 100, Bytes: 1000, OldBytes: 1 << 20}
	d := newDisk(t)
	s := open(t, d, settings)
	write(t, s, "apple", strings.Repeat("1", 400))
	write(t, s, "pear", strings.Repeat("1", 400))
	if gone := maintain(t, s); len(gone) > 0 {
		t.Errorf("with less than 1000 bytes, the files %v were replaced", gone)
	}
	write(t, s, "apple", strings.Repeat("2", 400))
	if gone := maintain(t, s); len(gone) > 0 {
		t.Errorf("with less than 1000 bytes that count, the files %v were replaced", gone)
	}
	write(t, s, "plum", strings.Repeat("1", 1100))
	if maintain(t, s); len(s.Parts()) != 2 {
		t.Errorf("there are the files %v, want 2", s.Parts())
	}
	expect(t, s, map[string]string{"apple": strings.Repeat("2", 400), "pear": strings.Repeat("1", 400), "plum": strings.Repeat("1", 1100)})
}

func TestOldContentIsCleaned(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, cleaning())
	large := strings.Repeat("x", 1000)
	write(t, s, "large", large)
	for number := range 4 {
		write(t, s, "apple", fmt.Sprint(number))
	}
	check(t, s.Delete("apple"))
	if gone := maintain(t, s); len(gone) > 0 {
		t.Fatalf("with more current than old content, the files %v were replaced", gone)
	}
	write(t, s, "large", "small now")
	write(t, s, "pear", "1")
	for number := range 4 {
		write(t, s, "plum", fmt.Sprint(number))
	}
	if gone := maintain(t, s); !slices.Equal(gone, []uint64{1}) || len(s.Parts()) != 1 {
		t.Fatalf("with old content, the files %v were replaced by %v", gone, s.Parts())
	}
	for number := range s.Parts() {
		var ids []string
		for _, one := range dataRecords(t, d, number) {
			ids = append(ids, one.ID)
		}
		if !slices.Equal(ids, []string{"large", "pear", "plum"}) {
			t.Errorf("the new file has the records of %v, want each document once", ids)
		}
	}
	want := map[string]string{"large": "small now", "pear": "1", "plum": "3"}
	expect(t, s, want)
	d.Restart()
	expect(t, open(t, d, plain()), want)
}

// calls counts how often there was work, and does none.
func calls(settings shelf.Settings) (counting shelf.Settings, count *int) {
	count = new(int)
	settings.NeedsWork = func() { *count++ }
	return settings, count
}

// A file that needs no work now is looked at again only when it grew by the limit again.
func TestFilesAreLookedAtWhenTheyGrew(t *testing.T) {
	d := newDisk(t)
	settings, count := calls(splitting())
	s := open(t, d, settings)
	for round := range 3 {
		for number := range 4 {
			write(t, s, "apple", "1")
			if *count > round {
				t.Fatalf("in round %d, there is work after %d writes", round, number+1)
			}
		}
		if write(t, s, "apple", "1"); *count != round+1 {
			t.Fatalf("in round %d, there is no work after 5 writes", round)
		}
		read := d.BytesRead(folder + "/" + datafile.Name(1))
		if gone := maintain(t, s); len(gone) > 0 || *count != round+1 {
			t.Fatalf("the files %v were replaced, or there is still work", gone)
		}
		if after := d.BytesRead(folder + "/" + datafile.Name(1)); after != read {
			t.Errorf("the index was in memory, and %d bytes were read", after-read)
		}
	}
	settings.Limits = shelf.Limits{Documents: 1000, Bytes: 1000, OldBytes: 1 << 20}
	*count = 0
	s = open(t, newDisk(t), settings)
	write(t, s, "apple", strings.Repeat("1", 500))
	if *count > 0 {
		t.Error("there is work with 500 bytes")
	}
	write(t, s, "apple", strings.Repeat("1", 500))
	if *count != 1 {
		t.Errorf("with more than 1000 bytes, there was work %d times, want once", *count)
	}
}

// Whoever counts only the writes of this program would never notice a file that was too large before.
func TestFileThatWasTooLargeIsNoticed(t *testing.T) {
	for name, end := range map[string]func(d *simulated.Disk, s *shelf.Shelf) error{
		"closed": func(_ *simulated.Disk, s *shelf.Shelf) error { return s.Close() },
		"killed": func(d *simulated.Disk, _ *shelf.Shelf) error { d.Restart(); return nil },
	} {
		d := newDisk(t)
		s := open(t, d, plain())
		for number := range 10 {
			write(t, s, fmt.Sprint(number), "1")
		}
		check(t, end(d, s))
		settings, count := calls(splitting())
		s = open(t, d, settings)
		if write(t, s, "1", "2"); *count != 1 {
			t.Errorf("%s: after the first write, there was work %d times, want once", name, *count)
		}
		if gone := maintain(t, s); len(gone) != 1 {
			t.Errorf("%s: the files %v were replaced, want the only one", name, gone)
		}
	}
}

// All documents can be in the same half, again and again. Each round of work must end, and the next one must go on.
func TestSplittingGoesOnUntilFilesAreSmall(t *testing.T) {
	const depth = 6
	ids := idsIn(part.Part{Depth: depth}, 5)
	settings, count := calls(splitting())
	s := open(t, newDisk(t), settings)
	want := map[string]string{}
	for _, id := range ids {
		write(t, s, id, "1")
		want[id] = "1"
	}
	rounds := 0
	for *count > 0 {
		*count = 0
		if gone := maintain(t, s); len(gone) != 1 {
			t.Fatalf("in round %d, the files %v were replaced, want one", rounds, gone)
		}
		if rounds++; rounds > 64 {
			t.Fatal("it does not end")
		}
		expect(t, s, want)
	}
	if rounds <= depth || len(s.Parts()) != rounds+1 {
		t.Errorf("after %d rounds, there are %d files", rounds, len(s.Parts()))
	}
}

// Documents whose hashes are all the same cannot be divided.
func TestPartWithOneHashIsNotSplit(t *testing.T) {
	parts := []part.Part{{Depth: 64}}
	for depth := 1; depth <= 64; depth++ {
		parts = append(parts, part.Part{Depth: depth, Prefix: 1})
	}
	// Nobody knows IDs with this hash, so the documents of the file have others.
	d, created := filesOf(t, parts, 1, func(number uint64) (records []record.Record) {
		if number == 1 {
			for index := range 10 {
				records = append(records, record.Record{Kind: record.Document, ID: fmt.Sprint(index), Body: []byte("1")})
			}
		}
		return records
	})
	check(t, created.Close())
	s := open(t, d, splitting())
	if gone := maintain(t, s); len(gone) > 0 {
		t.Errorf("the files %v were replaced", gone)
	}
}

// failNewFiles makes the flush of data files fail that were not there before, for as long as limit is above 0.
func failNewFiles(t *testing.T, d *simulated.Disk, hook *flushHook, limit int) {
	t.Helper()
	before := files(t, d, "")
	hook.before = func(path string) error {
		if limit == 0 || slices.Contains(before, path) {
			return nil
		}
		limit--
		return errTest
	}
}

// twoLargeFiles returns a collection with two data files that both have too many documents.
func twoLargeFiles(t *testing.T, settings shelf.Settings) (*simulated.Disk, *flushHook, *shelf.Shelf, map[string]string) {
	t.Helper()
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, settings)
	want := map[string]string{}
	first, second := part.Part{}.Halves()
	for _, id := range append(idsIn(first, 6), idsIn(second, 6)...) {
		write(t, s, id, "1")
		want[id] = "1"
	}
	if maintain(t, s); len(s.Parts()) != 2 {
		t.Fatalf("there are the files %v, want 2", s.Parts())
	}
	return d, hook, s, want
}

func TestOtherFilesAreMaintainedAfterAFailure(t *testing.T) {
	d, hook, s, want := twoLargeFiles(t, splitting())
	failNewFiles(t, d, hook, 1)
	if err := s.Maintain(); !errors.Is(err, errTest) {
		t.Errorf("Maintain returned %v, want the error of the first file", err)
	}
	if len(s.Parts()) != 3 {
		t.Errorf("there are the files %v, want only the second one split", s.Parts())
	}
	hook.before = nil
	if maintain(t, s); len(s.Parts()) != 4 {
		t.Errorf("there are the files %v, want the first one split too", s.Parts())
	}
	expect(t, s, want)
}

func TestMaintainReturnsAllErrors(t *testing.T) {
	d, hook, s, want := twoLargeFiles(t, splitting())
	before := files(t, d, "")
	failNewFiles(t, d, hook, -1)
	err := s.Maintain()
	for number := range s.Parts() {
		if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("data file %d:", number)) {
			t.Errorf("Maintain returned %v, want an error for file %d", err, number)
		}
	}
	if after := files(t, d, ""); !slices.Equal(after, before) {
		t.Errorf("there are the files %v, want %v as before", after, before)
	}
	hook.before = nil
	write(t, s, "after", "1") // The failure ends nothing.
	want["after"] = "1"
	expect(t, s, want)
}

// The owner of the shelf calls Maintain each time there is work. That must not read and write everything again with each write.
func TestFullDriveMakesNoLoop(t *testing.T) {
	d := newDisk(t)
	var s *shelf.Shelf
	attempts := 0
	settings := splitting()
	settings.NeedsWork = func() {
		attempts++
		if err := s.Maintain(); !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("Maintain returned %v, want ENOSPC", err)
		}
	}
	s = open(t, d, settings)
	want := map[string]string{}
	for number := range 4 {
		write(t, s, fmt.Sprint(number), "1")
		want[fmt.Sprint(number)] = "1"
	}
	// There is space for the next writes, but not for a header and what the file has.
	used := 0
	for _, content := range allFiles(t, d) {
		used += len(content)
	}
	hook := func(number int) {
		d.SetSpace(int64(used + 60*2*(number+2)))
		write(t, s, "4", fmt.Sprint(number))
		want["4"] = fmt.Sprint(number)
	}
	for number := range 5 {
		hook(number)
	}
	if attempts != 1 {
		t.Errorf("there were %d attempts, want one", attempts)
	}
	if hook(5); attempts != 2 {
		t.Errorf("after 5 more writes, there were %d attempts, want 2", attempts)
	}
	d.SetSpace(-1)
	if maintain(t, s); len(s.Parts()) != 2 { // for another reason
		t.Errorf("there are the files %v, want 2", s.Parts())
	}
	expect(t, s, want)
}

func TestMaintainFindsDamage(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	for number := range 10 {
		write(t, s, fmt.Sprint(number), "1")
	}
	check(t, s.CloseWithJournal())
	startJournal(t, d)
	damageRecord(t, d, folder+"/"+datafile.Name(1), 3)
	s = open(t, d, splitting())
	if gone := maintain(t, s); !slices.Equal(gone, []uint64{1}) || len(s.Parts()) != 1 || !slices.Equal(s.DamagedFiles(), []uint64{1}) {
		t.Errorf("the files %v were replaced by %v, want one that follows the damaged one", gone, s.Parts())
	}
	if len(s.ReplacedFiles()) > 0 {
		t.Errorf("the damaged file is one of %v that are needed only as long as the journal", s.ReplacedFiles())
	}
	expectStates(t, s, map[string]string{"1": "unreadable", "other": "unreadable"})
}

// Both halves need to know which files can have newer versions.
func TestFollowerIsSplit(t *testing.T) {
	d := damaged(t)
	s := open(t, d, splitting())
	check(t, s.Delete("old"))
	want := map[string]string{"old": "missing", "older": "unreadable", "new": "1", "other": "unreadable"}
	for number := range 10 {
		write(t, s, fmt.Sprint(number), "1")
		want[fmt.Sprint(number)] = "1"
	}
	if maintain(t, s); len(s.Parts()) != 2 || !slices.Equal(s.DamagedFiles(), []uint64{1, 1}) {
		t.Fatalf("there are the files %v, which follow %v", s.Parts(), s.DamagedFiles())
	}
	for range 2 {
		expectStates(t, s, want)
		d.Restart()
		s = open(t, d, splitting())
	}
	check(t, s.CloseWithJournal())
	startJournal(t, d) // Only the data files know what was deleted.
	expectStates(t, open(t, d, plain()), want)
}

// Reading and writing to other files work at each moment of a split. If they had to wait, this test would not end.
func TestReadersAndOtherWritersGoOn(t *testing.T) {
	d := newDisk(t)
	hook := &flushHook{Disk: d}
	settings := splitting()
	s := open(t, hook, settings)
	first, second := part.Part{}.Halves()
	inFirst, inSecond := idsIn(first, 10), idsIn(second, 1)[0]
	want := map[string]string{inSecond: "0"}
	for _, id := range inFirst {
		write(t, s, id, "1")
		want[id] = "1"
	}
	write(t, s, inSecond, "0")
	maintain(t, s)
	write(t, s, inFirst[9], "1")
	journalPath := files(t, d, ".journal")[0]
	moments, isWriting := 0, false
	waiting := make(chan error, 1)
	hook.before = func(path string) error {
		if isWriting {
			return nil // It is the flush of a change below.
		}
		isWriting = true
		defer func() { isWriting = false }()
		if moments++; moments == 1 {
			go func() {
				_, err := s.Write(inFirst[0], []byte("waited"))
				waiting <- err
			}()
		}
		if path != journalPath {
			want[inSecond] = fmt.Sprint(moments)
			write(t, s, inSecond, want[inSecond])
		}
		if got := contents(t, s); len(got) != len(want) || got[inSecond] != want[inSecond] {
			t.Errorf("at moment %d, Scan found %v, want %v", moments, got, want)
		}
		for _, id := range inFirst[1:] {
			if got := state(t, s, id); got != "1" {
				t.Errorf("at moment %d, document %s is %s", moments, id, got)
			}
		}
		return nil
	}
	maintain(t, s)
	hook.before = nil
	if len(s.Parts()) != 3 || moments < 4 {
		t.Fatalf("there are the files %v, and %d flushes, want 3 files", s.Parts(), moments)
	}
	check(t, <-waiting)
	want[inFirst[0]] = "waited"
	expect(t, s, want)
}

// A query can read a file for a long time. Nobody else may wait for its end, and it must see all documents.
func TestSlowScanStopsNobody(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	for number := range 10 {
		write(t, s, fmt.Sprint(number), "1")
	}
	visited := 0
	check(t, s.Scan(func() error { return nil }, func(shelf.Document) error {
		if visited++; visited == 1 {
			if gone := maintain(t, s); len(gone) != 1 {
				t.Errorf("the files %v were replaced, want one", gone)
			}
			write(t, s, "1", "2")
			expectStates(t, s, map[string]string{"1": "2", "2": "1"})
		}
		return nil
	}))
	if visited != 10 {
		t.Errorf("Scan found %d documents, want 10", visited)
	}
	check(t, s.Close())
}

// A program can have only a certain number of open files. A replaced one is closed at once, or by the last one who still reads it.
func TestReplacedFilesAreClosed(t *testing.T) {
	for _, test := range []struct {
		name      string
		isReading bool
		end       func(s *shelf.Shelf) error
		want      int
	}{
		{"nobody reads", false, func(*shelf.Shelf) error { return nil }, 3}, // the journal and both halves
		{"somebody read", true, func(*shelf.Shelf) error { return nil }, 3},
		{"end", true, (*shelf.Shelf).CloseWithJournal, 0},
	} {
		d := &countedDisk{Disk: newDisk(t)}
		s := open(t, d, splitting())
		for number := range 5 {
			write(t, s, fmt.Sprint(number), "1")
		}
		if test.isReading {
			visited := 0
			check(t, s.Scan(func() error { return nil }, func(shelf.Document) error {
				if visited++; visited == 1 {
					if maintain(t, s); d.open != 4 {
						t.Errorf("%s: %d files are open, want 4 with the one that is read", test.name, d.open)
					}
				}
				return nil
			}))
		} else {
			maintain(t, s)
		}
		check(t, test.end(s))
		if len(s.ReplacedFiles()) != 1 || d.open != test.want {
			t.Errorf("%s: the files %v were replaced, and %d are open, want %d", test.name, s.ReplacedFiles(), d.open, test.want)
		}
	}
}

// Whoever calls Maintain often must not keep files from being looked at.
func TestSmallFilesAreNotLookedAt(t *testing.T) {
	settings, count := calls(splitting())
	s := open(t, newDisk(t), settings)
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
		if number < 4 {
			maintain(t, s)
		}
	}
	if *count != 1 {
		t.Errorf("after 5 writes, there was work %d times, want once", *count)
	}
	if gone := maintain(t, s); len(gone) != 1 {
		t.Errorf("the files %v were replaced, want one", gone)
	}
}

// A document can have 1 GiB, and a file many large ones that were written one after the other.
func TestSplittingNeedsLittleMemory(t *testing.T) {
	const size, count = 1 << 20, 24
	var least, most uint64
	measure := func(string) error {
		runtime.GC()
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		if least == 0 {
			least = memory.HeapAlloc
		}
		most = max(most, memory.HeapAlloc)
		return nil
	}
	hook := &flushHook{Disk: disk.System{}}
	settings := splitting()
	settings.Limits.Bytes = size
	s, err := shelf.Open(hook, filepath.Join(t.TempDir(), "Orders"), settings)
	check(t, err)
	body := bytes.Repeat([]byte("x"), size)
	for number := range count {
		_, err := s.Write(fmt.Sprint(number), body)
		check(t, err)
	}
	hook.after = measure
	check(t, s.Maintain())
	hook.after = nil
	if len(s.Parts()) != 2 {
		t.Fatalf("there are the files %v, want 2", s.Parts())
	}
	if used := int64(most - least); used > 5*size {
		t.Errorf("splitting %d MB needed %d bytes of memory, want at most %d", count, used, 5*size)
	}
	if maintain(t, s); len(s.Parts()) != 4 {
		t.Errorf("there are the files %v, want 4", s.Parts())
	}
	runtime.GC()
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	if kept := int64(memory.HeapAlloc) - int64(least); kept > size {
		t.Errorf("after splitting, %d bytes stay in memory, want at most %d", kept, size)
	}
	check(t, s.Close())
}

func TestMaintainAfterTheEnd(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	for number := range 10 {
		write(t, s, fmt.Sprint(number), "1")
	}
	failFlush(t, d, s)
	before := d.Operations()
	if err := s.Maintain(); !errors.Is(err, shelf.ErrUnavailable) || d.Operations() != before {
		t.Errorf("after a failed flush, Maintain returned %v, want ErrUnavailable and no change", err)
	}
	d.Restart()
	s = open(t, d, splitting())
	check(t, s.Close())
	if err := s.Maintain(); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("after Close, Maintain returned %v, want ErrClosed", err)
	}
}

// The power fails at each operation of a split. The documents are then as after one of the writes, and nothing is unreadable.
func TestPowerFailureWhileSplitting(t *testing.T) {
	t.Parallel()
	const count, flushed = 8, 3
	split, notSplit := 0, 0
	for _, isFlushing := range []bool{false, true} {
		for operation, isComplete := 0, false; !isComplete; operation++ {
			for seed := range uint64(20) {
				d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, uint64(operation))))
				settings := splitting()
				settings.FlushWrites = isFlushing
				s := open(t, d, settings)
				for number := range count {
					write(t, s, fmt.Sprint(number), "1")
					if number == flushed-1 {
						check(t, s.Flush())
					}
				}
				d.StopAfter(operation)
				err := s.Maintain()
				isComplete = err == nil
				d.FailPower()
				s, err = shelf.Open(d, folder, plain())
				if err != nil {
					t.Fatalf("flushing %t, stopped at operation %d with seed %d: %v", isFlushing, operation, seed, err)
				}
				found := contents(t, s)
				least := flushed
				if isFlushing {
					least = count
				}
				for number := range count {
					if _, exists := found[fmt.Sprint(number)]; exists != (number < len(found)) || len(found) < least {
						t.Fatalf("flushing %t, stopped at operation %d with seed %d, there are %v", isFlushing, operation, seed, found)
					}
				}
				for _, path := range files(t, d, ".damaged") {
					// If only a part of the last records arrived on the drive, it looks like damage. Without a header, there are no records.
					if len(d.Content(path)) < record.HeaderSize {
						t.Fatalf("flushing %t, stopped at operation %d with seed %d, %s was set aside", isFlushing, operation, seed, path)
					}
				}
				if len(s.DataFiles())+len(s.ReplacedFiles()) != len(files(t, d, ".data")) {
					t.Fatalf("flushing %t, stopped at operation %d with seed %d, there are the files %v", isFlushing, operation, seed, files(t, d, ""))
				}
				if len(s.Parts()) == 2 {
					split++
				} else {
					notSplit++
				}
			}
		}
	}
	if split == 0 || notSplit == 0 {
		t.Errorf("the split counted %d times and was lost %d times, want both", split, notSplit)
	}
}
