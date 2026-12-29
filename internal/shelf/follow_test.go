package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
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

// damaged returns a disk with a collection whose only data file is damaged. The journal does not have the documents old and older.
func damaged(t testing.TB) *simulated.Disk {
	t.Helper()
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "old", "1")
	write(t, s, "older", "1")
	check(t, s.CloseWithJournal())
	startJournal(t, d)
	s = open(t, d, plain())
	write(t, s, "new", "1")
	check(t, s.CloseWithJournal())
	damageRecord(t, d, files(t, d, ".data")[0], 0)
	return d
}

func TestDamagedFileIsFollowed(t *testing.T) {
	for name, end := range map[string]func(t *testing.T, d *simulated.Disk, s *shelf.Shelf){
		"closed": func(t *testing.T, _ *simulated.Disk, s *shelf.Shelf) { check(t, s.CloseWithJournal()) },
		"killed": func(_ *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.Restart() },
		"power failure": func(t *testing.T, d *simulated.Disk, s *shelf.Shelf) {
			check(t, s.Flush())
			d.FailPower()
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := damaged(t)
			path := files(t, d, ".data")[0]
			before := d.Content(path)
			s := open(t, d, plain())
			expectStates(t, s, map[string]string{"old": "unreadable", "older": "unreadable", "new": "1", "other": "unreadable"})
			write(t, s, "old", "2")
			check(t, s.Delete("older"))
			check(t, s.Delete("new"))
			write(t, s, "newest", "1")
			want := map[string]string{"old": "2", "older": "missing", "new": "missing", "newest": "1", "other": "unreadable"}
			expectStates(t, s, want)
			end(t, d, s)
			s = open(t, d, plain())
			expectStates(t, s, want)
			if after := d.Content(path); !bytes.Equal(after, before) {
				t.Error("the damaged file was changed")
			}
			if all := files(t, d, ".data"); len(all) != 2 {
				t.Errorf("the data files are %v, want the damaged one and one that follows it", all)
			}
		})
	}
}

// Each function finds the damage first in one run.
func TestEveryUseFindsDamage(t *testing.T) {
	for name, use := range map[string]func(s *shelf.Shelf) error{
		"Read":   func(s *shelf.Shelf) error { _, err := s.Read("old"); return err },
		"Delete": func(s *shelf.Shelf) error { return s.Delete("old") },
		"Store": func(s *shelf.Shelf) error {
			_, err := s.Store(shelf.Document{ID: "old", Data: []byte("1")})
			return err
		},
		"Scan": func(s *shelf.Shelf) error {
			return s.Scan(func() error { return nil }, func(shelf.Document) error { return nil })
		},
		"After": func(s *shelf.Shelf) error {
			var problems []error
			var found []string
			for document, err := range s.After(0, "") {
				problems, found = append(problems, err), append(found, document.ID)
			}
			if !slices.Equal(found, []string{"", "new"}) {
				problems = append(problems, fmt.Errorf("After returned %q", found))
			}
			return errors.Join(problems...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := damaged(t)
			s := open(t, d, plain())
			err := use(s)
			if name == "Delete" || name == "Store" {
				check(t, err) // The new version or the deletion is known from now on.
			} else {
				var damage *shelf.DamageError
				if !errors.As(err, &damage) || damage.ID != "" || damage.First != 0 || damage.Last != 1<<64-1 || !slices.Equal(damage.Files, []uint64{1}) {
					t.Errorf("%s returned %v, want the damage of file 1", name, err)
				}
			}
			if all := files(t, d, ".data"); len(all) != 2 {
				t.Errorf("after %s, the data files are %v, want one that follows the damaged one", name, all)
			}
			expectStates(t, s, map[string]string{"new": "1"})
		})
	}
}

// If a write is missing in the journal, it can be a newer version of any older one.
func TestFollowerTakesNothingFromBeforeAGap(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	path := files(t, d, ".journal")[0]
	before := countRecords(d, path)
	write(t, s, "apple", "2")
	write(t, s, "pear", "1")
	damageRecord(t, d, path, before)
	expectStates(t, s, map[string]string{"apple": "unreadable", "new": "unreadable", "pear": "1"})
}

// The last writes are missing, so all others in the journal can be old.
func TestFollowerNoticesCutJournal(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	path := files(t, d, ".journal")[0]
	content := d.Content(path)
	write(t, s, "apple", "2")
	d.SetContent(path, content)
	expectStates(t, s, map[string]string{"apple": "unreadable", "new": "unreadable"})
}

func TestFollowerNeedsSpace(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	before := files(t, d, "")
	d.SetSpace(0)
	var damage *shelf.DamageError
	if _, err := s.Read("old"); !errors.As(err, &damage) || !slices.Equal(damage.Files, []uint64{1}) {
		t.Errorf("Read returned %v, want the damage of file 1", err)
	}
	if err := s.Delete("old"); !errors.Is(err, shelf.ErrUnreadable) || !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Delete returned %v, want ErrUnreadable and ENOSPC", err)
	}
	if after := files(t, d, ""); !slices.Equal(after, before) {
		t.Errorf("there are the files %v, want %v", after, before)
	}
	d.SetSpace(-1)
	check(t, s.Delete("old"))
	expectStates(t, s, map[string]string{"old": "missing", "older": "unreadable", "new": "1"})
}

// After a failed flush, nobody knows what the journal has, so nothing new may depend on it.
func TestNoFollowerAfterFailedFlush(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	failFlush(t, d, s)
	before := d.Operations()
	if _, err := s.Read("apple"); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Read returned %v, want ErrUnreadable", err)
	}
	if err := s.Delete("apple"); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Delete returned %v, want ErrUnavailable", err)
	}
	if after := d.Operations(); after != before {
		t.Errorf("the disk was changed %d times", after-before)
	}
}

// The new file, its name and the replacement must be on the drive before the first write into the new file is confirmed.
func TestFollowerIsOnTheDrive(t *testing.T) {
	for seed := range uint64(100) {
		d := diskOf(t, seed)
		s := open(t, d, plain())
		write(t, s, "old", "1")
		check(t, s.CloseWithJournal())
		damageRecord(t, d, files(t, d, ".data")[0], 0)
		s = open(t, d, plain())
		expectStates(t, s, map[string]string{"old": "1"})
		want := s.DataFiles()
		if len(want) != 2 {
			t.Fatalf("seed %d: the data files are %v, want the damaged one and one that follows it", seed, want)
		}
		d.FailPower()
		s = open(t, d, plain())
		if got := s.DataFiles(); !slices.Equal(got, want) {
			t.Fatalf("seed %d: after the power failure, the data files are %v, want %v", seed, got, want)
		}
		expectStates(t, s, map[string]string{"old": "1", "other": "unreadable"})
	}
}

// If the flush of the replacement fails, it can be on the drive. Then the next program needs the new file.
func TestFailedFlushOfReplacementKeepsItsFile(t *testing.T) {
	kept, lost := 0, 0
	for seed := range uint64(50) {
		d := diskOf(t, seed)
		hook := &flushHook{Disk: d}
		s := open(t, hook, plain())
		write(t, s, "old", "1")
		check(t, s.CloseWithJournal())
		damageRecord(t, d, files(t, d, ".data")[0], 0)
		s = open(t, hook, flushing())
		write(t, s, "new", "1")
		hook.before = func(path string) error {
			if path != files(t, d, ".journal")[0] {
				return nil
			}
			// Only this flush fails, so the new file could be removed.
			d.SetFailures(1)
			defer d.SetFailures(0)
			file, err := d.Open(path)
			check(t, err)
			return errors.Join(file.Flush(), file.Close())
		}
		if _, err := s.Read("new"); !errors.Is(err, shelf.ErrUnreadable) {
			t.Fatalf("seed %d: Read returned %v, want ErrUnreadable", seed, err)
		}
		hook.before = nil
		if _, err := s.Write("more", []byte("1")); !errors.Is(err, shelf.ErrUnavailable) {
			t.Fatalf("seed %d: Write returned %v, want ErrUnavailable", seed, err)
		}
		if all := files(t, d, ".data"); len(all) != 2 {
			t.Fatalf("seed %d: the data files are %v, want the damaged one and one that follows it", seed, all)
		}
		d.FailPower()
		s = open(t, d, plain())
		// Without the replacement, recovery does not know that the first file is damaged. The journal still has all writes.
		if len(s.DataFiles()) == 2 {
			kept++
		} else {
			lost++
		}
		expectStates(t, s, map[string]string{"old": "1", "new": "1"})
	}
	if kept == 0 || lost == 0 {
		t.Errorf("the replacement was kept %d times and lost %d times, want both", kept, lost)
	}
}

// The replacement was written, but the drive returned an error and did not take it back. The next program can find it in the journal.
func TestReplacementThatCannotBeTakenBackKeepsItsFile(t *testing.T) {
	d := damaged(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, plain())
	write(t, s, "apple", "1")
	check(t, s.Flush())
	fail := func(path string) error {
		if path == files(t, d, ".journal")[0] {
			return errTest
		}
		return nil
	}
	hook.before, hook.after = fail, fail
	if _, err := s.Read("apple"); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Read returned %v, want ErrUnreadable", err)
	}
	hook.before, hook.after = nil, nil
	if all := files(t, d, ".data"); len(all) != 2 {
		t.Errorf("the data files are %v, want the damaged one and one that follows it", all)
	}
	if _, err := s.Write("more", []byte("1")); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Write returned %v, want ErrUnavailable", err)
	}
}

func TestFailedFollowerLeavesNoFile(t *testing.T) {
	d := damaged(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, plain())
	before := files(t, d, "")
	hook.before = func(path string) error {
		if path != before[0] && path != before[1] {
			return errTest
		}
		return nil
	}
	if err := s.Delete("old"); !errors.Is(err, errTest) {
		t.Errorf("Delete returned %v, want the error of the flush", err)
	}
	if after := files(t, d, ""); !slices.Equal(after, before) {
		t.Errorf("there are the files %v, want %v", after, before)
	}
	hook.before = nil
	check(t, s.Delete("old"))
}

// Two goroutines can find the same damage before one of them has replaced the file.
func TestFileIsFollowedOnce(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	follow := s.Follow()
	check(t, follow())
	want := s.DataFiles()
	check(t, follow())
	if got := s.DataFiles(); !slices.Equal(got, want) || len(files(t, d, ".data")) != 2 {
		t.Errorf("the data files are %v, want %v", got, want)
	}
}

// The first one that finds the damage replaces the file for all others.
func TestManyFindTheSameDamage(t *testing.T) {
	d := damaged(t)
	s := open(t, d, flushing())
	var group sync.WaitGroup
	for user := range 8 {
		group.Go(func() {
			id := fmt.Sprint(user)
			switch user % 4 {
			case 0:
				write(t, s, id, "1")
			case 1:
				if _, err := s.Store(shelf.Document{ID: id, Data: []byte("1")}); err != nil {
					t.Error(err)
				}
			case 2:
				if err := s.Delete(id); err != nil {
					t.Error(err)
				}
			default:
				if _, err := s.Read("new"); err != nil {
					t.Error(err)
				}
			}
		})
	}
	group.Wait()
	if all := files(t, d, ".data"); len(all) != 2 {
		t.Errorf("the data files are %v, want the damaged one and one that follows it", all)
	}
	want := map[string]string{"0": "1", "1": "1", "2": "missing", "4": "1", "5": "1", "6": "missing", "new": "1", "old": "unreadable"}
	expectStates(t, s, want)
	d.FailPower()
	expectStates(t, open(t, d, plain()), want)
}

// What was deleted after the first damage is known only as long as the journal has it.
func TestFollowerCanBeDamagedToo(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	check(t, s.Delete("old"))
	check(t, s.CloseWithJournal())
	startJournal(t, d)
	s = open(t, d, plain())
	write(t, s, "newest", "1")
	check(t, s.CloseWithJournal())
	second := files(t, d, ".data")[1]
	damageRecord(t, d, second, 0)
	s = open(t, d, plain())
	expectStates(t, s, map[string]string{"old": "unreadable", "new": "unreadable", "newest": "1"})
	d.Restart()
	s = open(t, d, plain())
	expectStates(t, s, map[string]string{"old": "unreadable", "new": "unreadable", "newest": "1"})
	var damage *shelf.DamageError
	if _, err := s.Read("old"); !errors.As(err, &damage) || len(damage.Files) != 2 {
		t.Errorf("Read returned %v, want the damage of two files", err)
	}
}

// Only the content of this document is damaged, so the file stays in use.
func TestDamagedDocumentNeedsNoFollower(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", `"some text"`)
	write(t, s, "pear", "1")
	path := files(t, d, ".data")[0]
	content := d.Content(path)
	content[bytes.Index(content, []byte("some text"))]++
	d.SetContent(path, content)
	var damage *shelf.DamageError
	if _, err := s.Read("apple"); !errors.As(err, &damage) || damage.ID != "apple" {
		t.Errorf("Read returned %v, want the damage of apple", err)
	}
	if err := s.Scan(func() error { return nil }, func(shelf.Document) error { return nil }); !errors.As(err, &damage) || damage.ID != "apple" {
		t.Errorf("Scan returned %v, want the damage of apple", err)
	}
	expectStates(t, s, map[string]string{"pear": "1", "other": "missing"})
	write(t, s, "apple", "2")
	expectStates(t, s, map[string]string{"apple": "2"})
	if all := files(t, d, ".data"); len(all) != 1 {
		t.Errorf("the data files are %v, want only one", all)
	}
}

// The journal names the new file in place of the old one, twice.
func TestReplacementIsInTheJournal(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	expectStates(t, s, map[string]string{"old": "unreadable"})
	records := journalRecords(t, d)
	last := records[len(records)-1]
	replacement, err := journal.ReplacementOf(last)
	if last.Kind != record.Replaced || err != nil || replacement.Old != 1 || len(replacement.New) != 1 {
		t.Fatalf("the last record is %v, want a replacement of file 1", last)
	}
	info := replacement.New[0]
	header, err := encodedHeader(d, info.Number)
	if err != nil || !bytes.Equal(info.Salt, header.Salt[:]) || !slices.Equal(info.Damaged, []uint64{1}) || info.Records != 1 || info.Last != last.Number-1 {
		t.Errorf("the new file is described as %+v, %v", info, err)
	}
	if last.Proven != s.LastFlushed()-1 && s.LastFlushed() != last.Number {
		t.Errorf("write %d is flushed, want at least the replacement %d", s.LastFlushed(), last.Number)
	}
}

func encodedHeader(d *simulated.Disk, number uint64) (record.Header, error) {
	return record.DecodeHeader(d.Content(fmt.Sprintf("%s/%010d.data", folder, number)), encryption.Plain{})
}

// Another folder has taken the place of that of the collection. Its files are not those of the collection.
func TestNoFollowerInAnotherFolder(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	write(t, s, "new", "2") // The data file stays open.
	check(t, d.Rename(folder, "db/Old"))
	check(t, d.CreateFolder(folder))
	write(t, open(t, d, plain()), "old", "of another collection")
	before := allFiles(t, d)
	if _, err := s.Read("old"); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Read returned %v, want ErrUnreadable", err)
	}
	if err := s.Delete("old"); err == nil {
		t.Error("Delete returned no error")
	}
	if after := allFiles(t, d); !maps.Equal(after, before) {
		t.Errorf("the other folder has the files %q now, want %q", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
	}
}

// Somebody else writes to the journal while it is read, and that write fails and is taken back.
func TestFollowerReadsOnlyCommittedWrites(t *testing.T) {
	d := damaged(t)
	hook := &flushHook{Disk: d}
	s := open(t, hook, plain())
	path := files(t, d, ".journal")[0]
	reads := 0
	hook.size = func(changed string, size int64) int64 {
		if changed != path {
			return size
		}
		reads++
		return size + 100
	}
	check(t, s.Delete("new"))
	if reads == 0 {
		t.Error("the size of the journal was never read")
	}
	expectStates(t, s, map[string]string{"new": "missing", "old": "unreadable"})
}

// Without the reason, nobody could find out that only space is missing.
func TestReadersLearnWhyThereIsNoFollower(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	d.SetSpace(0)
	_, readErr := s.Read("old")
	scanErr := s.Scan(func() error { return nil }, func(shelf.Document) error { return nil })
	var afterErr error
	for _, err := range s.After(0, "") {
		afterErr = err
	}
	for name, err := range map[string]error{"Read": readErr, "Scan": scanErr, "After": afterErr} {
		var damage *shelf.DamageError
		if !errors.As(err, &damage) || !errors.Is(err, record.ErrDamaged) || !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("%s returned %v, want the damage and ENOSPC", name, err)
		}
	}
}

// Every call would read the journal otherwise, as long as the drive is full.
func TestNoSpaceIsFoundOutFirst(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	d.SetSpace(0)
	path := files(t, d, ".journal")[0]
	before := d.BytesRead(path)
	if _, err := s.Read("old"); !errors.Is(err, shelf.ErrUnreadable) {
		t.Errorf("Read returned %v, want ErrUnreadable", err)
	}
	if after := d.BytesRead(path); after != before {
		t.Errorf("Read read %d bytes of the journal", after-before)
	}
}

// crowdedDisk has no place for the names of new files, which says nothing about the free space.
type crowdedDisk struct {
	disk.Disk
	isCrowded bool
}

func (c *crowdedDisk) Create(path string) (disk.File, error) {
	if c.isCrowded {
		return nil, &fs.PathError{Op: "create", Path: path, Err: syscall.ENOSPC}
	}
	return c.Disk.Create(path)
}

func (c *crowdedDisk) Free(string) (int64, error) { return 1000, nil }

// The free space does not show when there can be new files again, so it is tried from time to time.
func TestFollowerIsTriedAgainAfterAWhile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		crowded := &crowdedDisk{Disk: damaged(t)}
		s := open(t, crowded, plain())
		crowded.isCrowded = true
		if err := s.Delete("old"); !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("Delete returned %v, want ENOSPC", err)
		}
		crowded.isCrowded = false
		time.Sleep(time.Minute)
		check(t, s.Delete("old"))
		expectStates(t, s, map[string]string{"old": "missing"})
	})
}

// Both the journal and the data file are damaged while the program runs. New writes must go on, because the next recovery can do no
// more either.
func TestFollowerWithoutReadableJournal(t *testing.T) {
	d := damaged(t)
	s := open(t, d, plain())
	path := files(t, d, ".journal")[0]
	content := d.Content(path)
	for _, header := range []int{0, 4096} {
		content[header+20] ^= 1
	}
	d.SetContent(path, content)
	expectStates(t, s, map[string]string{"old": "unreadable"})
	write(t, s, "new", "2")
	expectStates(t, s, map[string]string{"old": "unreadable", "new": "2"})
}

// A follower gets its writes from journals that have those of all files. Documents of other files must not be in it, because they would be
// found twice after a split.
func TestFollowerGetsOnlyItsPart(t *testing.T) {
	d := newDisk(t)
	settings := splitting()
	s := open(t, d, settings)
	split(t, s, 2)
	d.Restart()
	s = open(t, d, settings)
	damageRecord(t, d, folder+"/"+datafile.Name(s.DataFiles()[0]), 0)
	for range s.After(0, "") { // This reads all files.
	}
	if len(s.DamagedFiles()) != 1 {
		t.Fatalf("the files %v are damaged, want one", s.DamagedFiles())
	}
	for number, covered := range s.Parts() {
		header, err := datafile.ReadHeader(d, folder, number, settings.Keys)
		check(t, err)
		file, err := datafile.Open(d, folder, header, datafile.Extent{}, false, settings.Keys)
		check(t, err)
		records, _, err := file.Search(record.HeaderSize)
		check(t, err)
		check(t, file.Close())
		for _, one := range records {
			if !covered.Covers(part.Hash(one.ID)) {
				t.Errorf("file %d has document %s of another file", number, one.ID)
			}
		}
	}
}

// The drive was full, so closing left a journal with everything. Then a document is damaged in the data file, and a program only reads.
// It changes nothing, so the journal stays, with the only copy of the document. That copy must last until a program writes again.
func TestJournalStaysWhileNobodyWrites(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	write(t, s, "pear", "1")
	check(t, s.CloseWithJournal())
	d.Restart()
	left := files(t, d, journal.Suffix)
	path := files(t, d, datafile.Suffix)[0]
	content := d.Content(path)
	content[bytes.LastIndex(content, []byte("\xffODR"))-1] ^= 1 // the end of the first document
	d.SetContent(path, content)
	for range 3 {
		s = open(t, d, plain())
		if _, err := s.Read("apple"); !errors.Is(err, shelf.ErrUnreadable) {
			t.Fatalf("Read returned %v, want ErrUnreadable", err)
		}
		check(t, s.Close())
		d.Restart()
		if now := files(t, d, journal.Suffix); !slices.Equal(now, left) {
			t.Fatalf("there are the journals %v, want still %v", now, left)
		}
	}
	s = open(t, d, plain())
	write(t, s, "pear", "2")
	check(t, s.Close())
	d.Restart()
	if now := files(t, d, journal.Suffix); slices.Equal(now, left) {
		t.Fatalf("there are still the journals %v", now)
	}
	expect(t, open(t, d, plain()), map[string]string{"apple": "1", "pear": "2"})
}
