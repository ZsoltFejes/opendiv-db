package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// The tests in this file damage a collection that was damaged and recovered before.

// eachCut cuts the only journal at the end of each record and next to it, and calls visit with the collection, or with nil if it is
// unavailable. TestEveryCut has all other places.
func eachCut(t *testing.T, d *simulated.Disk, visit func(s *shelf.Shelf, length int)) {
	t.Helper()
	path := files(t, d, ".journal")[0]
	before := allFiles(t, d)
	lengths := []int{0, len(before[path]) - 1, len(before[path])}
	for _, end := range recordEnds([]byte(before[path])) {
		lengths = append(lengths, end-1, end, end+1)
	}
	slices.Sort(lengths)
	for _, length := range slices.Compact(lengths) {
		restoreFiles(t, d, before)
		d.SetContent(path, []byte(before[path][:length]))
		s, err := shelf.Open(d, folder, plain())
		if err != nil && !errors.Is(err, shelf.ErrUnavailable) {
			t.Fatalf("cut at %d of %d, Open returned %v", length, len(before[path]), err)
		}
		visit(s, length)
		d.Restart()
	}
	restoreFiles(t, d, before)
}

// expectAnyRecord changes a byte in each record of the only journal, one after the other. The collection must be the same each time.
func expectAnyRecord(t *testing.T, d *simulated.Disk, want map[string]string) {
	t.Helper()
	path := files(t, d, ".journal")[0]
	before := allFiles(t, d)
	for index := range countRecords(d, path) {
		restoreFiles(t, d, before)
		damageRecord(t, d, path, index)
		for range 2 {
			s, err := shelf.Open(d, folder, plain())
			if err != nil {
				t.Errorf("with record %d damaged, Open returned %v", index, err)
				break
			}
			for id, wanted := range want {
				if got := state(t, s, id); got != wanted {
					t.Errorf("with record %d damaged, document %s is %s, want %s", index, id, got, wanted)
				}
			}
			d.Restart()
		}
	}
	restoreFiles(t, d, before)
}

// A power failure took a write from the journal, but the data file has it, and cannot be read during recovery. Its number is used
// again. When the file is back and the journal is cut, the old write must not count as the one that has the number now.
func TestLostWriteStaysInDamagedFile(t *testing.T) {
	t.Parallel()
	// Recovery can be interrupted before the file is back.
	for operation, isComplete := 0, false; !isComplete; operation++ {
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
		d.StopAfter(operation)
		s, err := shelf.Open(d, folder, flushing())
		d.StopAfter(-1)
		if isComplete = err == nil; !isComplete {
			d.Restart()
			d.SetContent(data, old)
			s = open(t, d, flushing())
		}
		if state(t, s, "apple") != "lost" { // If the file was back before recovery wrote anything, nothing is lost.
			expectNotLost(t, d.Clone(rand.New(rand.NewPCG(1, 1))), data, old)
		}
		write(t, s, "apple", "confirmed")
		d.Restart()
		if isComplete {
			d.SetContent(data, old)
		}
		eachCut(t, d, func(s *shelf.Shelf, length int) {
			if s == nil {
				return
			}
			if got := state(t, s, "apple"); got != "confirmed" && got != "unreadable" {
				t.Errorf("interrupted at operation %d and cut at %d, the document is %s", operation, length, got)
			}
		})
	}
}

// expectNotLost brings the damaged file back and cuts the journal, before anything was written with the number of the lost write.
func expectNotLost(t *testing.T, d *simulated.Disk, data string, old []byte) {
	t.Helper()
	d.Restart()
	d.SetContent(data, old)
	eachCut(t, d, func(s *shelf.Shelf, length int) {
		if s != nil && state(t, s, "apple") == "lost" {
			t.Errorf("cut at %d, the lost write is back", length)
		}
	})
}

// The same, but another recovery began from a list, so its journal has only that list to say which file is damaged. An older list has
// the file as if it was not.
func TestLostWriteStaysInDamagedFileBehindList(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "pear", "1")
	check(t, s.CloseWithJournal())
	s = open(t, d, plain())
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
	open(t, d, flushing())
	d.Restart()
	damageRecord(t, d, files(t, d, ".journal")[0], 2)
	s = open(t, d, flushing())
	if first := journalRecords(t, d)[0].Number; first == 1 {
		t.Fatal("the journal still begins with the first write")
	}
	write(t, s, "apple", "confirmed")
	d.Restart()
	d.SetContent(data, old)
	expectStates(t, open(t, d, plain()), map[string]string{"pear": "1", "apple": "confirmed"})
	d.Restart()
	eachCut(t, d, func(s *shelf.Shelf, length int) {
		if s == nil {
			return
		}
		if got := state(t, s, "apple"); got != "confirmed" && got != "unreadable" {
			t.Errorf("cut at %d, the document is %s", length, got)
		}
	})
}

// Only the closing record is left to say that there was one more write.
func TestClosingRecordShowsMissingWrites(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Flush())
	path, data := files(t, d, ".journal")[0], files(t, d, ".data")[0]
	before, oldData := len(d.Content(path)), d.Content(data)
	write(t, s, "apple", "2")
	check(t, s.CloseWithJournal())
	content := d.Content(path)
	clear(content[before:bytes.LastIndex(content, []byte("\xffODR"))])
	d.SetContent(path, content)
	d.SetContent(data, oldData)
	expectRefused(t, d, plain(), record.ErrDamaged)
}

// expectNewOrRefused cuts the journal, and expects that nobody gets the old version of a document that has a newer one.
func expectNewOrRefused(t *testing.T, d *simulated.Disk, id, newest string) {
	t.Helper()
	eachCut(t, d, func(s *shelf.Shelf, length int) {
		if s == nil {
			return
		}
		if got := state(t, s, id); got != newest && got != "unreadable" {
			t.Errorf("cut at %d, document %s is %s, want %s", length, id, got, newest)
		}
	})
}

// The journal of a recovery is cut in the part that it took from an older one, and the data file lost the same write. No other record
// says that this write was on the drive.
func TestCutInCopiedPartIsNoticed(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Flush())
	data := files(t, d, ".data")[0]
	before := d.Content(data)
	write(t, s, "apple", "2")
	d.Restart()
	open(t, d, plain())
	d.Restart()
	d.SetContent(data, before)
	expectNewOrRefused(t, d, "apple", "2")
}

// A list that recovery copied is no write of a document. If only lists are missing behind a cut, the data files have everything.
func TestCutBeforeCopiedList(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, flushing())
	write(t, s, "apple", "1")
	write(t, s, "pear", "1")
	written := countRecords(d, files(t, d, ".journal")[0]) // The new journals begin with the same records.
	for range 2 {
		d.Restart()
		open(t, d, flushing())
	}
	d.Restart()
	path := files(t, d, ".journal")[0]
	before := allFiles(t, d)
	content := before[path]
	cuts := recordEnds([]byte(content))[2*written:] // There are two places for each record.
	for place := cuts[0]; place < len(content); place += 61 {
		cuts = append(cuts, place)
	}
	for _, place := range cuts {
		restoreFiles(t, d, before)
		d.SetContent(path, []byte(content[:place]))
		s, err := shelf.Open(d, folder, plain())
		if err != nil {
			t.Fatalf("cut at %d of %d: %v", place, len(content), err)
		}
		expectStates(t, s, map[string]string{"apple": "1", "pear": "1"})
		d.Restart()
	}
}

// The power fails while recovery copies, and then the old journal is cut so short that nothing in it can be read. The start of the new
// journal still says which writes there were.
func TestStartOfIncompleteCopyIsUsed(t *testing.T) {
	cut := 0
	for operation, isComplete := 0, false; !isComplete; operation++ {
		for seed := range uint64(40) {
			d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, uint64(operation))))
			s := open(t, d, flushing())
			write(t, s, "apple", "1")
			write(t, s, "apple", "2")
			d.FailPower()
			d.StopAfter(operation)
			_, err := shelf.Open(d, folder, plain())
			isComplete = err == nil
			d.FailPower()
			journals := files(t, d, ".journal")
			if len(journals) != 2 || journalOf(t, d, journals[1]).Start == nil {
				continue
			}
			cut++
			d.SetContent(journals[0], d.Content(journals[0])[:100])
			if s, err = shelf.Open(d, folder, plain()); err != nil {
				if !errors.Is(err, shelf.ErrUnavailable) {
					t.Fatalf("stopped at operation %d with seed %d, Open returned %v", operation, seed, err)
				}
			} else if got := state(t, s, "apple"); got != "2" {
				t.Fatalf("stopped at operation %d with seed %d, the document is %s, want 2", operation, seed, got)
			}
		}
	}
	if cut == 0 {
		t.Error("no recovery was stopped while both journals were there")
	}
}

// Recovery ends when the new journal has everything and the old one is still there. A power failure takes the last write from the old
// journal and from the data file. The new journal has the only copy, and says so.
func TestDamageOfOnlyCopyIsNoticed(t *testing.T) {
	damaged := 0
	for operation, isComplete := 0, false; !isComplete; operation++ {
		for seed := range uint64(20) {
			d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, uint64(operation))))
			s := open(t, d, plain())
			write(t, s, "apple", "1")
			check(t, s.Flush())
			index := countRecords(d, files(t, d, ".journal")[0]) // of the next record, also in the new journal
			write(t, s, "apple", "2")
			number := s.LastWrite()
			d.Restart()
			d.StopAfter(operation)
			_, err := shelf.Open(d, folder, plain())
			isComplete = err == nil
			d.FailPower()
			journals := files(t, d, ".journal")
			if len(journals) != 2 {
				continue
			}
			if journalOf(t, d, journals[1]).Proven < number {
				continue
			}
			damaged++
			damageRecord(t, d, journals[1], index)
			s, err = shelf.Open(d, folder, plain())
			if err == nil && state(t, s, "apple") == "1" {
				t.Fatalf("stopped at operation %d with seed %d, the old version is back", operation, seed)
			}
		}
	}
	if damaged == 0 {
		t.Error("the new journal never said that it has everything while the old one was there")
	}
}

// afterRecoveries returns a collection with one confirmed write, and the journals of two attempts to recover it. The starts of the journals say
// how many more writes each attempt copied, and none of these is there. The second attempt was complete if it copied no more.
func afterRecoveries(t *testing.T, first, second uint64) *simulated.Disk {
	t.Helper()
	d := newDisk(t)
	s := open(t, d, flushing())
	write(t, s, "apple", "1")
	d.Restart()
	records := journalRecords(t, d)
	list := onlyJournal(t, d).Start.Files
	last := records[len(records)-1].Number
	for _, path := range files(t, d, ".journal") {
		d.SetContent(path, nil)
	}
	for number, more := range map[uint64]uint64{8: first, 9: second} {
		start := journal.Start{First: 1, Files: list, Copied: last + more}
		created, err := journal.Create(d, folder, newHeader(t, d, record.Journal, number), encryption.Plain{}, start)
		check(t, err)
		for _, one := range records {
			check(t, created.Write(one))
			created.Commit()
		}
		if number == 9 && more == 0 {
			check(t, created.Write(journal.RepeatedStart(start, last)))
			created.Commit()
		}
		check(t, created.Close())
	}
	return d
}

// A recovery was interrupted while it copied writes, and then the power failure took the last of them from the journal they came from.
// The next recovery could copy fewer. When it removed the older journals, another power failure brought the first copy back.
func TestInterruptedCopyIsNoDamage(t *testing.T) {
	expect(t, open(t, afterRecoveries(t, 3, 0), plain()), map[string]string{"apple": "1"})
}

// The same happens after one more attempt, of which the power failures left a journal without a start. It is no damaged one that had the
// missing writes, because the last attempt found fewer.
func TestInterruptedCopiesAreNoDamage(t *testing.T) {
	d := afterRecoveries(t, 3, 0)
	d.SetContent(folder+"/"+journal.Name(7), make([]byte, 100))
	expect(t, open(t, d, plain()), map[string]string{"apple": "1"})
}

// The journal that cannot be read is the damaged one from which the writes were copied. Only the start of the last attempt says that some
// are missing.
func TestLastCopyShowsDamage(t *testing.T) {
	d := afterRecoveries(t, 0, 3)
	d.SetContent(folder+"/"+journal.Name(7), make([]byte, 100))
	expectRefused(t, d, plain(), record.ErrDamaged)
}

// The earlier of two journals is damaged, and the later one can be read. A recovery that was interrupted had copied a write that was not
// confirmed, and a power failure took it from the later journal. So the start of the copy says more than there must be.
func TestCopyOfUnconfirmedWriteIsNoDamage(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, flushing())
	write(t, s, "apple", "1")
	d.Restart()
	s = open(t, d, flushing())
	last, number, list := s.LastWrite(), s.JournalNumber(), onlyJournal(t, d).Start.Files
	d.Restart()
	d.SetContent(folder+"/"+journal.Name(number-1), make([]byte, 100))
	interrupted, err := journal.Create(d, folder, newHeader(t, d, record.Journal, number+2), encryption.Plain{}, journal.Start{First: 1, Files: list, Copied: last + 1})
	check(t, err)
	check(t, interrupted.Close())
	expect(t, open(t, d, plain()), map[string]string{"apple": "1"})
}

// A follower that was made while the program ran has the last copy of a write, and the journal is cut before the record that names it.
func TestFollowerShowsMissingWrites(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.CloseWithJournal())
	s = open(t, d, plain())
	data := files(t, d, ".data")[0]
	before := d.Content(data)
	write(t, s, "apple", "2")
	damageRecord(t, d, data, 0)
	expectStates(t, s, map[string]string{"apple": "2"})
	if len(s.DamagedFiles()) != 1 {
		t.Fatal("nobody noticed the damage of the data file")
	}
	d.Restart()
	d.SetContent(data, before)
	expectNewOrRefused(t, d, "apple", "2")
}

// What a new data file has must be on the drive in the journal before. Otherwise a file that is left over after a power failure would
// look as if writes had been lost.
func TestLeftoverFollowerIsNoDamage(t *testing.T) {
	for operation, isComplete := 0, false; !isComplete; operation++ {
		if operation == 1000 {
			t.Fatal("no file ever follows the damaged one")
		}
		for seed := range uint64(20) {
			d := newDisk(t).Clone(rand.New(rand.NewPCG(seed, uint64(operation))))
			s := open(t, d, plain())
			write(t, s, "apple", "1")
			check(t, s.CloseWithJournal())
			s = open(t, d, plain())
			damageRecord(t, d, files(t, d, ".data")[0], 0)
			write(t, s, "apple", "2")
			d.StopAfter(operation)
			_, err := s.Read("apple")
			isComplete = err == nil && len(s.DamagedFiles()) == 1
			d.FailPower()
			s, err = shelf.Open(d, folder, plain())
			if err != nil {
				t.Fatalf("stopped at operation %d with seed %d, Open returned %v", operation, seed, err)
			}
			if got := state(t, s, "apple"); got != "1" && got != "2" && got != "unreadable" {
				t.Fatalf("stopped at operation %d with seed %d, the document is %s", operation, seed, got)
			}
		}
	}
}

// A list is no start if its files need a write before it that is missing.
func TestListThatNeedsMissingWriteIsNoStart(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.CloseWithJournal())
	list, last := lastList(t, d)
	for index := range list {
		list[index].Last = last
	}
	d.SetContent(files(t, d, ".journal")[0], nil)
	created, err := journal.Create(d, folder, newHeader(t, d, record.Journal, 9), encryption.Plain{}, journal.Start{First: last + 1, Files: list})
	check(t, err)
	check(t, created.Write(journal.ListRecord(last+3, list)))
	created.Commit()
	check(t, created.Close())
	s = open(t, d, plain())
	expect(t, s, map[string]string{"apple": "1"})
	if damaged := s.DamagedFiles(); len(damaged) > 0 {
		t.Errorf("the files %v count as damaged", damaged)
	}
}

// closedAndRecovered returns a disk with a collection that was closed, then damaged, recovered, and used again.
func closedAndRecovered(t *testing.T, damage func(d *simulated.Disk) (repair func())) *simulated.Disk {
	t.Helper()
	d := newDisk(t)
	s := open(t, d, flushing())
	write(t, s, "apple", "1")
	write(t, s, "pear", "1")
	check(t, s.CloseWithJournal())
	repair := damage(d)
	s = open(t, d, flushing())
	write(t, s, "apple", "2")
	write(t, s, "plum", "1")
	check(t, s.CloseWithJournal())
	repair()
	return d
}

// firstDamages have something that makes recovery necessary after the collection was closed.
func firstDamages(t *testing.T) map[string]func(d *simulated.Disk) (repair func()) {
	return map[string]func(d *simulated.Disk) func(){
		"journal": func(d *simulated.Disk) func() {
			damageRecord(t, d, files(t, d, ".journal")[0], 2)
			return func() {}
		},
		"data file": func(d *simulated.Disk) func() {
			path := files(t, d, ".data")[0]
			content := d.Content(path)
			d.SetContent(path, content[:len(content)-1])
			return func() {}
		},
		"missing data file": func(d *simulated.Disk) func() {
			path := files(t, d, ".data")[0]
			content := d.Content(path)
			d.SetContent(path, nil)
			return func() { d.SetContent(path, content) }
		},
	}
}

// The journal of recovery must never look as if the collection had been closed before the last writes.
func TestCutJournalIsNotClosed(t *testing.T) {
	t.Parallel()
	for name, damage := range firstDamages(t) {
		eachCut(t, closedAndRecovered(t, damage), func(s *shelf.Shelf, length int) {
			if s == nil {
				return
			}
			for id, wanted := range map[string]string{"apple": "2", "pear": "1", "plum": "1"} {
				if got := state(t, s, id); got != wanted && got != "unreadable" {
					t.Errorf("first damage in the %s and then cut at %d, document %s is %s, want %s", name, length, id, got, wanted)
				}
			}
		})
	}
}

// Nothing is lost if only the journal has a record that no document needs.
func TestAnyRecordCanBeDamaged(t *testing.T) {
	t.Parallel()
	for name, damage := range firstDamages(t) {
		t.Run("first the "+name, func(t *testing.T) {
			expectAnyRecord(t, closedAndRecovered(t, damage), map[string]string{"apple": "2", "pear": "1", "plum": "1"})
		})
	}
	for _, isRunning := range []bool{false, true} {
		t.Run(fmt.Sprintf("a write that was replaced, followed while running %t", isRunning), func(t *testing.T) {
			d := newDisk(t)
			s := open(t, d, flushing())
			if isRunning {
				// Only a program that did not create the file itself reads it, and only when it needs a document.
				write(t, s, "plum", "0")
				check(t, s.CloseWithJournal())
				s = open(t, d, flushing())
				damageRecord(t, d, files(t, d, ".data")[0], 0)
			}
			write(t, s, "apple", "1")
			write(t, s, "apple", "2")
			write(t, s, "pear", "1")
			check(t, s.Delete("pear"))
			if isRunning {
				if len(s.DamagedFiles()) != 1 {
					t.Fatal("nobody noticed the damage of the data file")
				}
			} else {
				d.Restart()
				d.SetContent(files(t, d, ".data")[0], nil)
				s = open(t, d, flushing())
			}
			want := map[string]string{"apple": "2", "pear": "missing"}
			expectStates(t, s, want)
			d.Restart()
			expectAnyRecord(t, d, want)
			write(t, open(t, d, flushing()), "plum", "1")
			d.Restart()
			want["plum"] = "1"
			expectAnyRecord(t, d, want)
		})
	}
}

// Recovery starts from a list, because a write before it is missing. All that the journal still has behind that write must stay, as
// long as a damaged data file can need it.
func TestInterruptedRecoveryFromList(t *testing.T) {
	t.Parallel()
	interruptions(t, 3, true, func() *simulated.Disk {
		d := newDisk(t)
		s := open(t, d, flushing())
		write(t, s, "apple", "1")
		write(t, s, "pear", "1")
		check(t, s.CloseWithJournal())
		path := files(t, d, ".journal")[0]
		damageRecord(t, d, path, 2)
		d.SetContent(files(t, d, ".data")[0], nil)
		return d
	}, func(t *testing.T, d *simulated.Disk, _ bool) {
		expectStates(t, open(t, d, plain()), map[string]string{"apple": "unreadable", "pear": "1"})
	})
}

// A journal that begins with writes before a list is cut before the list. Its start still says what the data files have, so no number
// may be used again.
func TestCutJournalFromList(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, flushing())
	for number := range 6 {
		write(t, s, fmt.Sprint(number), "1")
	}
	check(t, s.CloseWithJournal())
	damageRecord(t, d, files(t, d, ".journal")[0], 3)
	open(t, d, plain())
	d.Restart()
	if first := journalRecords(t, d)[0].Number; first != 3 {
		t.Fatalf("the new journal begins with write %d, want the first one behind the damage", first)
	}
	opened := 0
	eachCut(t, d, func(s *shelf.Shelf, length int) {
		if s == nil {
			return
		}
		opened++
		want := map[string]string{"0": "1", "1": "1", "2": "1", "3": "1", "4": "1", "5": "1"}
		expect(t, s, want)
		if last := s.LastWrite(); last < 6 {
			t.Errorf("cut at %d, write %d is the last one, and the data file has 6", length, last)
		}
		want["5"] = "2"
		write(t, s, "5", "2")
		d.Restart()
		expect(t, open(t, d, plain()), want)
	})
	if opened == 0 {
		t.Error("the collection never opened")
	}
}

// failingSize is a disk that cannot tell the size of data files after it did so a few times.
type failingSize struct {
	*countedDisk
	isFailing bool
	remaining int
}

type failingSizeFile struct {
	disk.File
	disk *failingSize
}

func (f *failingSize) Open(path string) (disk.File, error) {
	file, err := f.countedDisk.Open(path)
	if err != nil || !strings.HasSuffix(path, datafile.Suffix) {
		return file, err
	}
	return failingSizeFile{file, f}, nil
}

func (f failingSizeFile) Size() (int64, error) {
	if f.disk.isFailing && f.disk.remaining == 0 {
		return 0, errTest
	}
	f.disk.remaining--
	return f.File.Size()
}

// The size is needed in two places, after closing and after a crash, and more than once in each.
func TestFailedSizeLeavesNoOpenFile(t *testing.T) {
	for name, isClosed := range map[string]bool{"closed": true, "killed": false} {
		for remaining, isOpen := 0, false; !isOpen; remaining++ {
			d := newDisk(t)
			s := open(t, d, plain())
			write(t, s, "apple", "1")
			if isClosed {
				check(t, s.Close())
			}
			d.Restart()
			before := allFiles(t, d)
			failing := &failingSize{&countedDisk{Disk: d}, true, remaining}
			opened, err := shelf.Open(failing, folder, plain())
			failing.isFailing = false
			if isOpen = err == nil; isOpen {
				if remaining < 2 {
					t.Errorf("%s: Open needs the size only %d times", name, remaining)
				}
				expect(t, opened, map[string]string{"apple": "1"})
				continue
			}
			if !errors.Is(err, errTest) || !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("%s, after %d calls: Open returned %v, want ErrUnavailable and the error of Size", name, remaining, err)
			}
			if failing.open != 0 {
				t.Errorf("%s, after %d calls: %d files are still open", name, remaining, failing.open)
			}
			if remaining == 0 && !maps.Equal(allFiles(t, d), before) {
				t.Errorf("%s: Open changed files", name)
			}
			opened, err = shelf.Open(failing, folder, plain())
			check(t, err)
			expect(t, opened, map[string]string{"apple": "1"})
		}
	}
}
