package simulated_test

import (
	"bytes"
	"errors"
	"io/fs"
	"math/rand/v2"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
)

const runs = 1000

func newDisk(t *testing.T, seed uint64) *simulated.Disk {
	t.Helper()
	d := simulated.New(rand.New(rand.NewPCG(seed, 1)))
	check(t, d.CreateFolder("db"))
	check(t, d.FlushFolder(""))
	return d
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func create(t *testing.T, d *simulated.Disk, path, content string) disk.File {
	t.Helper()
	file, err := d.Create(path)
	check(t, err)
	_, err = file.WriteAt([]byte(content), 0)
	check(t, err)
	return file
}

func TestFlushedContentSurvives(t *testing.T) {
	lost, kept, torn := 0, 0, 0
	for seed := range uint64(runs) {
		d := newDisk(t, seed)
		file := create(t, d, "db/file", "flushed")
		check(t, file.Flush())
		check(t, d.FlushFolder("db"))
		_, err := file.WriteAt([]byte("unflushed"), 7)
		check(t, err)
		d.FailPower()
		content := string(d.Content("db/file"))
		if !strings.HasPrefix(content, "flushed") {
			t.Fatalf("seed %d: flushed content became %q", seed, content)
		}
		switch content {
		case "flushed":
			lost++
		case "flushedunflushed":
			kept++
		default:
			torn++
		}
	}
	if lost == 0 || kept == 0 || torn == 0 {
		t.Errorf("unflushed content was lost %d, kept %d and torn %d times, want each of them", lost, kept, torn)
	}
}

func TestUnflushedNamesCanGetLost(t *testing.T) {
	lost, removedAgain, renamed := 0, 0, 0
	for seed := range uint64(runs) {
		d := newDisk(t, seed)
		check(t, create(t, d, "db/old", "old").Flush())
		check(t, create(t, d, "db/moved", "moved").Flush())
		check(t, d.FlushFolder("db"))
		check(t, create(t, d, "db/new", "new").Flush())
		check(t, d.Remove("db/old"))
		check(t, d.Rename("db/moved", "db/target"))
		d.FailPower()
		if d.Content("db/new") == nil {
			lost++
		} else if got := string(d.Content("db/new")); got != "new" {
			t.Fatalf("seed %d: the file is there and has %q", seed, got)
		}
		if d.Content("db/old") == nil {
			removedAgain++
		}
		if d.Content("db/target") != nil {
			renamed++
		}
		if (d.Content("db/moved") == nil) == (d.Content("db/target") == nil) {
			t.Fatalf("seed %d: the renamed file is there twice or not at all", seed)
		}
	}
	for name, count := range map[string]int{"the new name was lost": lost, "the name stayed removed": removedAgain, "the file stayed renamed": renamed} {
		if count == 0 || count == runs {
			t.Errorf("%s %d times in %d runs", name, count, runs)
		}
	}
}

func TestUnflushedFolderCanGetLost(t *testing.T) {
	lost := 0
	for seed := range uint64(100) {
		d := newDisk(t, seed)
		check(t, d.CreateFolder("db/Fruits"))
		check(t, create(t, d, "db/Fruits/file", "content").Flush())
		check(t, d.FlushFolder("db/Fruits"))
		d.FailPower()
		if _, err := d.Entries("db/Fruits"); errors.Is(err, fs.ErrNotExist) {
			lost++
		} else if string(d.Content("db/Fruits/file")) != "content" {
			t.Fatalf("seed %d: the folder is there without its flushed file", seed)
		}
	}
	if lost == 0 || lost == 100 {
		t.Errorf("the folder was lost %d times in 100 runs", lost)
	}
}

// Linux reports a failed flush once and forgets what it could not write.
func TestFailedFlushForgets(t *testing.T) {
	missing := 0
	for seed := range uint64(runs) {
		d := newDisk(t, seed)
		file := create(t, d, "db/file", "content")
		check(t, d.FlushFolder("db"))
		d.SetFailures(1)
		if err := file.Flush(); err == nil {
			t.Fatal("the flush did not fail")
		}
		d.SetFailures(0)
		check(t, file.Flush())
		if got := string(d.Content("db/file")); got != "content" {
			t.Fatalf("before the power failure, the file has %q", got)
		}
		d.FailPower()
		if string(d.Content("db/file")) != "content" {
			missing++
		}
	}
	if missing == 0 || missing == runs {
		t.Errorf("the content was missing %d times in %d runs", missing, runs)
	}
}

// File systems write names through a journal of their own. If that fails, they refuse everything else, so a later flush that succeeds
// covers all names.
func TestFailedFolderFlushIsMadeUpFor(t *testing.T) {
	lost := 0
	for seed := range uint64(runs) {
		for _, isRepeated := range []bool{false, true} {
			d := newDisk(t, seed)
			check(t, create(t, d, "db/removed", "removed").Flush())
			check(t, d.FlushFolder("db"))
			check(t, create(t, d, "db/new", "new").Flush())
			check(t, d.Remove("db/removed"))
			d.SetFailures(1)
			if err := d.FlushFolder("db"); err == nil {
				t.Fatal("the flush did not fail")
			}
			d.SetFailures(0)
			if isRepeated {
				check(t, d.FlushFolder("db"))
			}
			d.FailPower()
			isLost := d.Content("db/new") == nil || d.Content("db/removed") != nil
			if isLost && isRepeated {
				t.Fatalf("seed %d: a change was lost after a flush that succeeded", seed)
			}
			if isLost {
				lost++
			}
		}
	}
	if lost == 0 || lost == runs {
		t.Errorf("after a failed flush, a change was lost %d times in %d runs", lost, runs)
	}
}

func TestFailedWriteLeavesAPart(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "")
	d.SetFailures(1)
	parts := 0
	for range 100 {
		count, err := file.WriteAt([]byte("content"), 0)
		if err == nil {
			t.Fatal("the write did not fail")
		}
		if count > 0 {
			parts++
		}
	}
	if parts == 0 {
		t.Error("no failed write left a part")
	}
}

func TestStop(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "content")
	before := d.Operations()
	d.StopAfter(1)
	_, err := file.WriteAt([]byte("C"), 0)
	check(t, err)
	_, writeErr := file.WriteAt([]byte("X"), 0)
	_, readErr := file.ReadAt(make([]byte, 1), 0)
	_, createErr := d.Create("db/other")
	_, entriesErr := d.Entries("db")
	for _, err := range []error{writeErr, readErr, createErr, entriesErr, file.Flush(), d.Remove("db/file")} {
		if !errors.Is(err, simulated.ErrStopped) {
			t.Errorf("after the stop, an operation returned %v", err)
		}
	}
	if done := d.Operations() - before; done != 1 {
		t.Errorf("%d operations were counted, want 1", done)
	}
	d.Restart()
	if got := string(d.Content("db/file")); got != "Content" {
		t.Errorf("after the stop, the file has %q", got)
	}
}

func TestRestart(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "content")
	_, err := d.Lock("db/lock")
	check(t, err)
	d.Restart()
	if got := string(d.Content("db/file")); got != "content" {
		t.Errorf("the file has %q", got)
	}
	// Whatever still runs of the old program must not touch the files of the new one.
	if _, err := file.WriteAt([]byte("X"), 0); !errors.Is(err, simulated.ErrStopped) {
		t.Errorf("writing with a file of the old program returned %v", err)
	}
	lock, err := d.Lock("db/lock")
	if err != nil {
		t.Fatalf("the lock of the old program is still there: %v", err)
	}
	check(t, lock.Close())
}

func TestSpace(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "12345")
	d.SetSpace(8)
	if _, err := file.WriteAt([]byte("6789"), 5); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("writing 9 bytes returned %v, want ENOSPC", err)
	}
	check(t, file.Truncate(5))
	_, err := file.WriteAt([]byte("ABCDEFGH"), 0)
	if err != nil {
		t.Errorf("writing 8 bytes returned %v", err)
	}
	d.SetSpace(-1)
	_, err = file.WriteAt([]byte("much more than that"), 0)
	check(t, err)
}

func TestDamage(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "content")
	d.FailReads("db/file", 3, 5)
	part := make([]byte, 3)
	if _, err := file.ReadAt(part, 0); err != nil || string(part) != "con" {
		t.Errorf("reading before the bad part returned %q, %v", part, err)
	}
	if _, err := file.ReadAt(part, 2); !errors.Is(err, syscall.EIO) {
		t.Errorf("reading the bad part returned %v, want EIO", err)
	}
	if got := d.BytesRead("db/file"); got != 3 {
		t.Errorf("%d bytes were read, want 3", got)
	}
	d.SetContent("db/file", []byte("damaged"))
	d.FailPower()
	if got := d.Content("db/file"); !bytes.Equal(got, []byte("damaged")) && got != nil {
		t.Errorf("the damaged file has %q", got)
	}
	d.SetContent("db/file", nil)
	if d.Content("db/file") != nil {
		t.Error("the file is still there")
	}
}

// A drive does not write to a bad sector, and a file that was cut gets other ones when it grows again.
func TestWritingReplacesBadSector(t *testing.T) {
	for name, test := range map[string]struct {
		change   func(file disk.File) error
		from, to int64 // is what cannot be read
	}{
		"nothing":             {func(disk.File) error { return nil }, 10, 20},
		"write before":        {func(file disk.File) error { _, err := file.WriteAt(make([]byte, 10), 0); return err }, 10, 20},
		"write everything":    {func(file disk.File) error { _, err := file.WriteAt(make([]byte, 30), 0); return err }, 0, 0},
		"write the beginning": {func(file disk.File) error { _, err := file.WriteAt(make([]byte, 5), 10); return err }, 15, 20},
		"write the end":       {func(file disk.File) error { _, err := file.WriteAt(make([]byte, 5), 15); return err }, 10, 15},
		"cut before":          {func(file disk.File) error { return file.Truncate(10) }, 0, 0},
		"cut in the middle":   {func(file disk.File) error { return file.Truncate(12) }, 10, 12},
		"cut behind":          {func(file disk.File) error { return file.Truncate(20) }, 10, 20},
	} {
		d := newDisk(t, 1)
		file := create(t, d, "db/file", strings.Repeat("x", 30))
		d.FailReads("db/file", 10, 20)
		check(t, test.change(file))
		check(t, file.Truncate(30)) // It grows again.
		for place := range int64(30) {
			_, err := file.ReadAt(make([]byte, 1), place)
			if isBad := place >= test.from && place < test.to; isBad != errors.Is(err, syscall.EIO) {
				t.Errorf("%s: reading byte %d returned %v, and it should fail: %t", name, place, err, isBad)
			}
		}
	}
}

// Both disks go on from the same state, with everything that is not flushed, and know nothing of each other.
func TestCloneIsIndependent(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "flushed")
	check(t, file.Flush())
	check(t, d.FlushFolder("db"))
	if _, err := file.WriteAt([]byte("changed"), 0); err != nil {
		t.Fatal(err)
	}
	create(t, d, "db/new", "new")
	d.FailReads("db/file", 100, 200)
	clone := d.Clone(rand.New(rand.NewPCG(1, 2)))
	for _, name := range []string{"db/file", "db/new"} {
		if got, want := string(clone.Content(name)), string(d.Content(name)); got != want {
			t.Errorf("%s is %q in the clone, want %q", name, got, want)
		}
	}
	check(t, clone.Remove("db/new"))
	clone.SetContent("db/file", []byte("other"))
	if got := string(d.Content("db/file")); got != "changed" || d.Content("db/new") == nil {
		t.Errorf("after changing the clone, the first disk has %q", got)
	}
	lost := 0
	for seed := range uint64(runs) {
		clone := d.Clone(rand.New(rand.NewPCG(seed, 2)))
		clone.FailPower()
		if string(clone.Content("db/file")) != "changed" {
			lost++
		}
		opened, err := clone.Open("db/file")
		check(t, err)
		if _, err := opened.ReadAt(make([]byte, 200), 0); !errors.Is(err, syscall.EIO) {
			t.Errorf("reading the bad part returned %v, want EIO", err)
		}
	}
	if lost == 0 || lost == runs {
		t.Errorf("the change that was not flushed was lost %d times in %d runs", lost, runs)
	}
}

// Another flush during a write or a cut does not have it, and a flush does not have what is written while it runs.
func TestMeanwhile(t *testing.T) {
	during := func(d *simulated.Disk, do func()) {
		d.SetMeanwhile(func() {
			d.SetMeanwhile(nil)
			do()
		})
	}
	for name, test := range map[string]struct {
		change func(d *simulated.Disk, file disk.File)
		want   string // before the power failure
	}{
		"write during a flush": {func(d *simulated.Disk, file disk.File) {
			during(d, func() { _, err := file.WriteAt([]byte("X"), 0); check(t, err) })
			check(t, file.Flush())
		}, "Xontent"},
		"flush during a write": {func(d *simulated.Disk, file disk.File) {
			during(d, func() { check(t, file.Flush()) })
			_, err := file.WriteAt([]byte("X"), 0)
			check(t, err)
		}, "Xontent"},
		"flush during a cut": {func(d *simulated.Disk, file disk.File) {
			during(d, func() { check(t, file.Flush()) })
			check(t, file.Truncate(3))
		}, "con"},
	} {
		isLost := false
		for seed := range uint64(100) {
			d := newDisk(t, seed)
			file := create(t, d, "db/file", "content")
			check(t, d.FlushFolder("db"))
			test.change(d, file)
			if got := string(d.Content("db/file")); got != test.want {
				t.Fatalf("%s: the file has %q, want %q", name, got, test.want)
			}
			d.FailPower()
			got := string(d.Content("db/file"))
			if len(got) < 3 || got[1:3] != "on" {
				t.Fatalf("%s: what was flushed became %q", name, got)
			}
			isLost = isLost || got == "content"
		}
		if !isLost {
			t.Errorf("%s: the change was never lost", name)
		}
	}
}

// The drive tells only the first one who asks that it could not write something.
func TestFailedFlushDuringFlush(t *testing.T) {
	lost := 0
	for seed := range uint64(100) {
		d := newDisk(t, seed)
		file := create(t, d, "db/file", "content")
		check(t, d.FlushFolder("db"))
		turns := 0
		d.SetMeanwhile(func() {
			if turns++; turns != 1 {
				return
			}
			d.SetFailures(1)
			if err := file.Flush(); err == nil {
				t.Fatal("the flush did not fail")
			}
			d.SetFailures(0)
		})
		check(t, file.Flush())
		if turns != 4 {
			t.Fatalf("others had %d turns during two flushes, want 4", turns)
		}
		d.FailPower()
		if string(d.Content("db/file")) != "content" {
			lost++
		}
	}
	if lost == 0 {
		t.Error("the content was never lost")
	}
}

// A file that is away is there again the next time.
func TestFilesThatAreAway(t *testing.T) {
	d := newDisk(t, 1)
	d.SetContent("file", []byte("content"))
	d.SetAway(1)
	if _, err := d.Open("file"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Open returned %v, want ErrNotExist", err)
	}
	if err := d.Remove("file"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Remove returned %v, want ErrNotExist", err)
	}
	if err := d.Rename("file", "other"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Rename returned %v, want ErrNotExist", err)
	}
	if entries, err := d.Entries(""); err != nil || !slices.ContainsFunc(entries, func(entry disk.Entry) bool { return entry.Name == "file" }) {
		t.Errorf("the folder has the files %v, %v, want the file that is away too", entries, err)
	}
	d.SetAway(0)
	file, err := d.Open("file")
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(file.Close(), d.Remove("file")); err != nil {
		t.Error(err)
	}
}

// A program can, for example, have too many open files for a moment.
func TestFailedReads(t *testing.T) {
	d := newDisk(t, 1)
	file := create(t, d, "db/file", "content")
	held, err := d.Lock("db/lock")
	check(t, err)
	uses := map[string]func() error{
		"Open":    func() error { _, err := d.Open("db/file"); return err },
		"ReadAt":  func() error { _, err := file.ReadAt(make([]byte, 7), 0); return err },
		"Size":    func() error { _, err := file.Size(); return err },
		"Entries": func() error { _, err := d.Entries("db"); return err },
		"InPlace": func() error { _, err := d.InPlace("db/lock", held); return err },
	}
	other, err := d.Lock("db/other")
	check(t, err)
	uses["Lock"] = func() error {
		held, err := d.Lock("db/other")
		if err == nil {
			err = held.Close()
		}
		return err
	}
	check(t, other.Close())
	uses["Free"] = func() error { _, err := d.Free("db"); return err }
	for name, use := range uses {
		d.SetReadFailures(1)
		if err := use(); !errors.Is(err, simulated.ErrFailed) {
			t.Errorf("%s returned %v, want ErrFailed", name, err)
		}
		d.SetReadFailures(0)
		check(t, use())
	}
	d.SetReadFailures(1)
	if _, err := file.WriteAt([]byte("changed"), 0); err != nil {
		t.Errorf("WriteAt returned %v, want that only reading fails", err)
	}
}

// Nothing is left of a bad sector that was written as a whole, also if somebody reads across its place.
func TestWrittenBadSectorIsGone(t *testing.T) {
	d := newDisk(t, 1)
	d.SetContent("file", make([]byte, 400))
	d.FailReads("file", 100, 200)
	file, err := d.Open("file")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(make([]byte, 300), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.ReadAt(make([]byte, 400), 0); err != nil {
		t.Errorf("reading everything returned %v", err)
	}
}

// A drive that puts another sector in the place of a bad one does not know what the bad one had.
func TestOnlyWrittenPartIsReadableAgain(t *testing.T) {
	d := simulated.New(rand.New(rand.NewPCG(1, 1)))
	file, err := d.Create("file")
	check(t, err)
	_, err = file.WriteAt([]byte("0123456789"), 0)
	check(t, err)
	d.FailReads("file", 0, 4096)
	_, err = file.WriteAt([]byte("abc"), 4)
	check(t, err)
	isReadable := func(from, to int64) bool {
		_, err := file.ReadAt(make([]byte, to-from), from)
		return err == nil
	}
	if isReadable(3, 4) || !isReadable(4, 7) || isReadable(7, 8) {
		t.Error("not exactly the part that was written is readable")
	}
	check(t, file.Truncate(8))
	_, err = file.WriteAt([]byte("z"), 9)
	check(t, err)
	if isReadable(7, 8) || !isReadable(8, 10) {
		t.Error("not exactly the part behind the cut is readable")
	}
}
