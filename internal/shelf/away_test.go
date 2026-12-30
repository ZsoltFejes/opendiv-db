package shelf_test

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// The tests in this file are about files that are not found for a moment, for example because somebody moves the folder away and back. That
// says nothing about their content.

// awayHook does not find a file if one of its functions says so. Whoever looks for the folder after that finds it, with all files.
type awayHook struct {
	disk.Disk
	opening, removing func(path string) bool
	// reason is the error of opening. If it is nil, the file is not found.
	reason error
}

func (h *awayHook) Open(path string) (disk.File, error) {
	if h.opening != nil && h.opening(path) {
		return nil, &fs.PathError{Op: "open", Path: path, Err: cmp.Or(h.reason, error(fs.ErrNotExist))}
	}
	return h.Disk.Open(path)
}

func (h *awayHook) Remove(path string) error {
	if h.removing != nil && h.removing(path) {
		return &fs.PathError{Op: "remove", Path: path, Err: fs.ErrNotExist}
	}
	return h.Disk.Remove(path)
}

func isDataFile(path string) bool { return strings.HasSuffix(path, datafile.Suffix) }

func isJournal(path string) bool { return strings.HasSuffix(path, journal.Suffix) }

// isNext counts its calls, and reports whether this is the one with a number.
func isNext(count *int, number int) bool {
	*count++
	return *count == number
}

// Somebody moves the folder away and brings it back. A file that is there again is not damaged, and must not lose its documents.
func TestFileThatIsAwayForAMoment(t *testing.T) {
	for name, use := range map[string]func(s *shelf.Shelf) error{
		"Read":  func(s *shelf.Shelf) error { _, err := s.Read("old"); return err },
		"Write": func(s *shelf.Shelf) error { _, err := s.Write("new", nil); return err },
		"Maintain": func(s *shelf.Shelf) error {
			// It cannot know whether the file stays, so it does not go on at once.
			if err := s.Maintain(); err == nil || errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("Maintain returned %v, want an error, and the collection can still be changed", err)
			}
			return s.Maintain()
		},
	} {
		hook := &awayHook{Disk: newDisk(t)}
		count := 0
		s := open(t, hook, renewing())
		write(t, s, "old", "1")
		check(t, s.Close())
		s = open(t, hook, renewing())
		if name == "Maintain" {
			for number := 0; !s.IsJournalFull(); number++ {
				write(t, s, "other", fmt.Sprint(number))
			}
		}
		hook.opening = func(path string) bool { return isDataFile(path) && isNext(&count, 1) }
		if err := use(s); err != nil {
			t.Errorf("%s returned %v", name, err)
		}
		if count == 0 {
			t.Errorf("%s did not open the data file", name)
		}
		if got := state(t, s, "old"); got != "1" || len(s.DamagedFiles()) > 0 {
			t.Errorf("after %s, the old document is %s, and %v are damaged", name, got, s.DamagedFiles())
		}
	}
}

// betweenJournals returns what a power failure leaves of a collection that starts a new journal. Mine is a confirmed document that only
// the new journal has.
func betweenJournals(t *testing.T, seed uint64) *simulated.Disk {
	t.Helper()
	d := diskOf(t, seed)
	hook := &flushHook{Disk: d}
	settings := renewing()
	settings.FlushWrites = true
	s := open(t, hook, settings)
	for number := 0; !s.IsJournalFull(); number++ {
		write(t, s, "other", fmt.Sprint(number))
	}
	hook.before = func(path string) error {
		if isDataFile(path) {
			hook.before = nil
			write(t, s, "mine", "confirmed")
			d.StopAfter(0)
		}
		return nil
	}
	_ = s.Maintain()
	d.FailPower()
	return d
}

// expectAway makes each opening of a file fail once while the collection is opened. That may be an error, but the collection must be the
// same afterwards. A file that nobody needs can get another name.
func expectAway(t *testing.T, name string, create func() *simulated.Disk, isWanted func(path string) bool, want map[string]string) {
	t.Helper()
	wasAway := false
	for number, isOver := 1, false; !isOver; number++ {
		count := 0
		d := create()
		s, err := shelf.Open(&awayHook{Disk: d, opening: func(path string) bool { return isWanted(path) && isNext(&count, number) }}, folder, renewing())
		if err != nil {
			if errors.Is(err, record.ErrDamaged) {
				t.Errorf("%s: without file %d for a moment, Open returned %v, which is not about damage", name, number, err)
			}
			d.Restart()
			s = open(t, d, renewing())
		}
		isOver = count < number
		wasAway = wasAway || !isOver
		if len(s.DamagedFiles()) > 0 {
			t.Errorf("%s: without file %d for a moment, %v are damaged", name, number, s.DamagedFiles())
		}
		for id, data := range want {
			if got := state(t, s, id); got != data {
				t.Errorf("%s: without file %d for a moment, %s is %s, want %s", name, number, id, got, data)
			}
		}
	}
	if !wasAway {
		t.Errorf("%s: no file was away", name)
	}
}

func TestJournalAwayWhileOpening(t *testing.T) {
	for seed := range uint64(20) {
		create := func() *simulated.Disk { return betweenJournals(t, seed) }
		expectAway(t, fmt.Sprintf("seed %d", seed), create, isJournal, map[string]string{"mine": "confirmed"})
	}
}

func TestDataFileAwayWhileOpening(t *testing.T) {
	for name, create := range map[string]func() *simulated.Disk{
		"killed": func() *simulated.Disk {
			d := newDisk(t)
			s := open(t, d, renewing())
			write(t, s, "mine", "confirmed")
			check(t, s.Close())
			write(t, open(t, d, renewing()), "other", "1")
			d.Restart()
			return d
		},
		"closed": func() *simulated.Disk {
			d := newDisk(t)
			s := open(t, d, renewing())
			write(t, s, "mine", "confirmed")
			check(t, s.Close())
			return d
		},
		"with a file that nobody needs": func() *simulated.Disk {
			d := newDisk(t)
			hook := &flushHook{Disk: d}
			s := open(t, hook, splitting())
			write(t, s, "mine", "confirmed")
			for number := range 5 {
				write(t, s, fmt.Sprint(number), "1")
			}
			hook.flushed = func(path string) error {
				if isDataFile(path) && !strings.HasSuffix(path, datafile.Name(1)) {
					d.StopAfter(0)
				}
				return nil
			}
			err := s.Maintain()
			if d.Restart(); err == nil || len(files(t, d, datafile.Suffix)) < 2 {
				t.Fatalf("Maintain returned %v, want a stop after the first new file", err)
			}
			return d
		},
	} {
		expectAway(t, name, create, isDataFile, map[string]string{"mine": "confirmed"})
	}
}

// Something is damaged, and only a journal has the last copy. The data file must not be replaced while that journal is away.
func TestJournalAwayWhileRepairing(t *testing.T) {
	for name, damage := range map[string]func(d *simulated.Disk, path string){
		"a record":         func(d *simulated.Disk, path string) { damageRecord(t, d, path, 0) },
		"only the content": func(d *simulated.Disk, path string) { damageBody(t, d, path, "confirmed") },
	} {
		for number, isOver := 1, false; !isOver; number++ {
			hook := &awayHook{Disk: newDisk(t)}
			d := hook.Disk.(*simulated.Disk)
			s := open(t, hook, renewing())
			write(t, s, "old", "1")
			check(t, s.Close())
			s = open(t, hook, renewing())
			write(t, s, "mine", "confirmed")
			check(t, s.Flush())
			damage(d, files(t, d, datafile.Suffix)[0])
			for filler := 0; !s.IsJournalFull(); filler++ {
				write(t, s, "other", fmt.Sprint(filler))
			}
			count := 0
			hook.opening = func(path string) bool { return isJournal(path) && isNext(&count, number) }
			err := s.Maintain()
			isOver = count < number
			if isOver != (err == nil) || errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("%s: Maintain returned %v without journal %d, want an error, and the collection can still be changed", name, err, number)
			}
			hook.opening = nil
			expectConfirmed(t, fmt.Sprintf("%s, without journal %d", name, number), s, "mine", "other")
		}
	}
}

// The file is not found a few times, and the folder is in its place each time.
func TestDataFileAwayAgainAndAgain(t *testing.T) {
	hook := &awayHook{Disk: newDisk(t)}
	s := open(t, hook, renewing())
	write(t, s, "old", "1")
	check(t, s.Close())
	s = open(t, hook, renewing())
	path := files(t, hook, datafile.Suffix)[0]
	hook.opening = func(opened string) bool { return opened == path }
	for range 3 {
		if _, err := s.Read("old"); err == nil {
			t.Error("Read found a file that is away")
		}
	}
	hook.opening = nil
	if got := state(t, s, "old"); got != "1" || len(s.DamagedFiles()) > 0 {
		t.Errorf("the old document is %s, and %v are damaged", got, s.DamagedFiles())
	}
}

// A data file is too large, but it is away when Maintain looks at it. It is split the next time, also if nobody writes until then.
func TestFileThatIsAwayIsSplitLater(t *testing.T) {
	hook := &awayHook{Disk: newDisk(t)}
	s := open(t, hook, plain())
	for number := range 5 {
		write(t, s, fmt.Sprint(number), "1")
	}
	check(t, s.Close())
	s = open(t, hook, splitting())
	count := 0
	hook.opening = func(path string) bool { return isDataFile(path) && isNext(&count, 1) }
	if err := s.Maintain(); err == nil || errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Maintain returned %v, want an error, and the collection can still be changed", err)
	}
	check(t, s.Maintain())
	if parts := s.Parts(); len(parts) != 2 {
		t.Errorf("there are the parts %v, want two", parts)
	}
}

// A link that leads to nothing is listed too, and is never found. While the collection needs the file, that must not change anything.
func TestNeededFileIsNeverFound(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "mine", "confirmed")
	d.Restart()
	before := allFiles(t, d)
	for _, isWanted := range []func(path string) bool{isJournal, isDataFile} {
		if _, err := shelf.Open(&awayHook{Disk: d, opening: isWanted}, folder, renewing()); !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("Open returned %v, want ErrUnavailable", err)
		}
		if after := allFiles(t, d); !maps.Equal(after, before) {
			t.Errorf("there are the files %v, want %v as they were", slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
		}
		d.Restart()
	}
	expect(t, open(t, d, renewing()), map[string]string{"mine": "confirmed"})
}

// The end of the journal is lost, and with it the only record that names a new data file. What is in that file proves that something is
// missing. So if it is not found for a moment, it must not be set aside like a file that nobody needs.
func TestUnknownFileThatIsAwayForAMoment(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	d.Restart()
	path := createDataFile(t, d, 9, record.Record{Kind: record.Document, Number: 9, Proven: 8, ID: "pear", Body: []byte("confirmed")})
	if _, err := shelf.Open(d, folder, plain()); !errors.Is(err, record.ErrDamaged) {
		t.Fatalf("Open returned %v, want ErrDamaged, because the writes before the pear are missing", err)
	}
	d.Restart()
	before := allFiles(t, d)
	for number, isOver := 1, false; !isOver; number++ {
		count := 0
		opening := func(opened string) bool { return opened == path && isNext(&count, number) }
		if _, err := shelf.Open(&awayHook{Disk: d, opening: opening}, folder, plain()); !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("without the file at attempt %d to open it, Open returned %v, want ErrUnavailable", number, err)
		}
		isOver = count < number
		if after := allFiles(t, d); !maps.Equal(after, before) {
			t.Fatalf("without the file at attempt %d to open it, there are the files %v, want %v as they were",
				number, slices.Sorted(maps.Keys(after)), slices.Sorted(maps.Keys(before)))
		}
		d.Restart()
	}
}

// While the files of a deleted collection are removed, one is not found for a moment. It is still there, so the removal is not complete.
func TestRemoveWhileFileIsAway(t *testing.T) {
	for number, isOver := 1, false; !isOver; number++ {
		d := removable(t, 1)
		id := idOf(t, d, folder)
		count := 0
		hook := &awayHook{Disk: d, removing: func(path string) bool {
			return filepath.Base(path) != shelf.LockName && isNext(&count, number)
		}}
		err := removeAll(hook, folder, id, always, func() error { expectNames(t, d, folder, shelf.LockName); return nil })
		if isOver = count < number; isOver != (err == nil) {
			t.Errorf("without file %d for a moment, Remove returned %v, want an error", number, err)
		}
		if err != nil {
			check(t, removeAll(d, folder, id, always, always))
		}
		expectNames(t, d, "db")
	}
}

// A journal that is still there must not count as deleted. When it is read again, its writes have numbers that others have too.
func TestFileAwayWhileItIsRemoved(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, renewing())
	write(t, s, "mine", "confirmed")
	d.Restart()
	hook := &awayHook{Disk: d, removing: isJournal}
	if _, err := shelf.Open(hook, folder, renewing()); !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("Open returned %v although a journal is still there, want ErrUnavailable", err)
	}
	d.Restart()
	s = open(t, hook.Disk, renewing())
	if journals := files(t, d, journal.Suffix); len(journals) != 1 {
		t.Errorf("there are the journals %v, want one", journals)
	}
	expectConfirmed(t, "after the next opening", s, "mine", "other")
}
