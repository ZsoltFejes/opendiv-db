package shelf_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// newKeys returns the keys of an encrypted collection.
func newKeys(t testing.TB) record.Keys {
	t.Helper()
	keys, err := encryption.NewKeys("only for tests, 26 characters", "salt")
	check(t, err)
	return keys
}

// allFiles returns the content of every file in the folder.
func allFiles(t testing.TB, d *simulated.Disk) map[string]string {
	t.Helper()
	found := map[string]string{}
	for _, path := range files(t, d, "") {
		found[path] = string(d.Content(path))
	}
	return found
}

// expectRefused expects that Open returns ErrUnavailable with this reason, and that it changes nothing.
func expectRefused(t testing.TB, d *simulated.Disk, settings shelf.Settings, reason error) {
	t.Helper()
	before := allFiles(t, d)
	if _, err := shelf.Open(d, folder, settings); !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, reason) {
		t.Errorf("Open returned %v, want ErrUnavailable because of %v", err, reason)
	}
	if after := allFiles(t, d); !maps.Equal(after, before) {
		t.Errorf("Open changed the files %q to %q", slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(after)))
	}
}

func TestRecoveryStartsNewJournal(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	write(t, s, "pear", "1")
	check(t, s.Delete("pear"))
	old := files(t, d, ".journal")[0]
	d.Restart()
	s = open(t, d, plain())
	expect(t, s, map[string]string{"apple": "1"})
	if s.LastWrite() != 3 || s.LastFlushed() != 3 {
		t.Errorf("the last write is %d and the last flushed one %d, want 3", s.LastWrite(), s.LastFlushed())
	}
	journals := files(t, d, ".journal")
	if len(journals) != 1 || journals[0] == old || len(journalRecords(t, d)) != 0 {
		t.Errorf("there are the journals %v with %v, want one that is new and empty", journals, journalRecords(t, d))
	}
}

// What another key or another version wrote is no damage, so nothing of it may be changed.
func TestOtherKeyIsLeftAlone(t *testing.T) {
	keys := newKeys(t)
	for name, settings := range map[string][2]shelf.Settings{"encrypted": {{Keys: keys}, plain()}, "plain": {plain(), {Keys: keys}}} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			write(t, open(t, d, settings[0]), "apple", "1")
			d.Restart()
			expectRefused(t, d, settings[1], record.ErrWrongKey)
			// Without the journal, the data file still says that it has another key.
			d.SetContent(files(t, d, ".journal")[0], nil)
			expectRefused(t, d, settings[1], record.ErrWrongKey)
		})
	}
}

// newerKeys adds a field to each head that this version does not know.
type newerKeys struct{ encryption.Plain }

func (newerKeys) ForFile([]byte) (cipher record.Cipher, check [16]byte, err error) {
	return newerCipher{}, check, nil
}

type newerCipher struct{}

var unknownField = []byte{200, 1, 0}

func (newerCipher) Seal(target, plain, _ []byte) []byte {
	return append(append(target, plain...), unknownField...)
}

func (newerCipher) Open(sealed, _ []byte) ([]byte, error) { return sealed, nil }

func (newerCipher) Overhead() int { return len(unknownField) }

// newerRecord returns a record of a newer version for a place in a file.
func newerRecord(t testing.TB, d *simulated.Disk, path string, position int, number uint64, id string) []byte {
	t.Helper()
	header, err := record.DecodeHeader(d.Content(path), encryption.Plain{})
	check(t, err)
	codec, err := record.NewCodec(header, newerKeys{})
	check(t, err)
	encoded, err := codec.Append(nil, int64(position), record.Record{Kind: record.Deletion, Number: number, ID: id})
	check(t, err)
	return encoded
}

func TestNewerVersionIsLeftAlone(t *testing.T) {
	for _, ending := range []string{".journal", ".data"} {
		t.Run("behind the flushed part of "+ending, func(t *testing.T) {
			d := newDisk(t)
			write(t, open(t, d, plain()), "apple", "1")
			d.Restart()
			path := files(t, d, ending)[0]
			content := d.Content(path)
			d.SetContent(path, append(content, newerRecord(t, d, path, len(content), 2, "pear")...))
			expectRefused(t, d, plain(), record.ErrNewerVersion)
		})
	}
	t.Run("in a file that is in no list", func(t *testing.T) {
		d := newDisk(t)
		write(t, open(t, d, plain()), "apple", "1")
		d.Restart()
		leftover := createDataFile(t, d, 9)
		d.SetContent(leftover, append(d.Content(leftover), newerRecord(t, d, leftover, record.HeaderSize, 2, "pear")...))
		expectRefused(t, d, plain(), record.ErrNewerVersion)
	})
	t.Run("in the flushed part of a data file", func(t *testing.T) {
		d := newDisk(t)
		s := open(t, d, plain())
		write(t, s, "apple", strings.Repeat("1", 100))
		check(t, s.Close())
		path := files(t, d, ".data")[0]
		content := d.Content(path)
		// It takes the place of the only record, and the ID makes it as long as that.
		id := "a"
		for len(newerRecord(t, d, path, record.HeaderSize, 1, id)) < len(content)-record.HeaderSize {
			id += "a"
		}
		d.SetContent(path, append(content[:record.HeaderSize], newerRecord(t, d, path, record.HeaderSize, 1, id)...))
		before := allFiles(t, d)
		s = open(t, d, plain())
		if _, err := s.Read("apple"); !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, record.ErrNewerVersion) {
			t.Errorf("Read returned %v, want ErrUnavailable and ErrNewerVersion", err)
		}
		if err := s.Delete("apple"); !errors.Is(err, shelf.ErrUnavailable) {
			t.Errorf("Delete returned %v, want ErrUnavailable", err)
		}
		check(t, s.Close())
		if after := allFiles(t, d); !maps.Equal(after, before) {
			t.Error("the files were changed")
		}
	})
}

// createDataFile creates a data file that is in no list, with these records.
func createDataFile(t testing.TB, d *simulated.Disk, number uint64, records ...record.Record) (path string) {
	t.Helper()
	file, err := datafile.Create(d, folder, number, false, encryption.Plain{})
	check(t, err)
	check(t, file.Append(records...))
	check(t, file.Close())
	return folder + "/" + datafile.Name(number)
}

// It looks like an interrupted write, but the journal says that it was flushed. The older version must not come back.
func TestDamageInConfirmedPartIsAnError(t *testing.T) {
	for name, test := range map[string]struct {
		prepare func(t *testing.T, d *simulated.Disk, s *shelf.Shelf)
		want    string
	}{
		"closed":           {func(t *testing.T, _ *simulated.Disk, s *shelf.Shelf) { check(t, s.Close()) }, "2"}, // The journal has it.
		"with new journal": {func(_ *testing.T, d *simulated.Disk, _ *shelf.Shelf) { d.Restart() }, "unreadable"},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			s := open(t, d, plain())
			write(t, s, "apple", "1")
			write(t, s, "apple", "2")
			test.prepare(t, d, s)
			check(t, open(t, d, plain()).Close())
			damageRecord(t, d, files(t, d, ".data")[0], 1)
			expectStates(t, open(t, d, plain()), map[string]string{"apple": test.want})
			d.Restart()
			expectStates(t, open(t, d, plain()), map[string]string{"apple": test.want})
		})
	}
}

// Without the journal, only the data files say what was flushed.
func TestCutJournalIsNoticed(t *testing.T) {
	for _, isReopened := range []bool{false, true} {
		d := newDisk(t)
		s := open(t, d, flushing())
		empty := len(d.Content(files(t, d, ".journal")[0]))
		want := map[string]string{}
		for number := range 20 {
			if isReopened && number == 10 {
				check(t, s.Close())
				s = open(t, d, flushing())
			}
			id := fmt.Sprint(number % 7)
			write(t, s, id, fmt.Sprint(number))
			want[id] = fmt.Sprint(number)
		}
		d.Restart()
		path := files(t, d, ".journal")[0]
		before := allFiles(t, d)
		for length := range len(before[path]) {
			for _, other := range files(t, d, "") {
				d.SetContent(other, nil)
			}
			for other, content := range before {
				d.SetContent(other, []byte(content))
			}
			d.SetContent(path, []byte(before[path][:length]))
			s, err := shelf.Open(d, folder, plain())
			switch {
			case err == nil:
				expect(t, s, want)
			case !errors.Is(err, shelf.ErrUnavailable):
				t.Fatalf("with %d bytes, Open returned %v, want ErrUnavailable", length, err)
			case length >= empty && !isReopened:
				t.Fatalf("with %d bytes, Open returned %v, although the data files have everything", length, err)
			}
			d.Restart()
		}
	}
}

// Numbers are used again if a power failure took the writes that had them. A damaged file that is set aside is never cut back, so it
// can have such an old write for ever.
func TestOldWriteInDamagedFileStaysAway(t *testing.T) {
	for name, damage := range map[string]func(t *testing.T, d *simulated.Disk, path string, empty int){
		"damaged journal": func(t *testing.T, d *simulated.Disk, path string, _ int) { damageRecord(t, d, path, 2) },
		"cut journal": func(_ *testing.T, d *simulated.Disk, path string, empty int) {
			d.SetContent(path, d.Content(path)[:empty])
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			s := open(t, d, plain())
			write(t, s, "apple", "first")
			check(t, s.Close())
			s = open(t, d, plain())
			journalPath, dataPath := files(t, d, ".journal")[0], files(t, d, ".data")[0]
			write(t, s, "pear", "lost")
			before := d.Content(journalPath)
			write(t, s, "pear", "lost again")
			write(t, s, "apple", "lost")
			lost := s.LastWrite()
			// After the power failure, the journal lacks the last writes, but the data file has the end. Nobody can read it now.
			d.Restart()
			d.SetContent(journalPath, before)
			withEnd := d.Content(dataPath)
			d.SetContent(dataPath, nil)
			s = open(t, d, plain())
			d.SetContent(dataPath, withEnd)
			empty := len(d.Content(files(t, d, ".journal")[0]))
			write(t, s, "plum", "new")
			write(t, s, "apple", "new")
			if s.LastWrite() < lost {
				t.Fatalf("the last write is %d, want at least the lost one %d", s.LastWrite(), lost)
			}
			d.Restart()
			damage(t, d, files(t, d, ".journal")[0], empty)
			s = open(t, d, plain())
			expectStates(t, s, map[string]string{"apple": "new", "plum": "new", "pear": "lost"})
			if after := d.Content(dataPath); !bytes.Equal(after, withEnd) {
				t.Error("the damaged file was changed")
			}
		})
	}
}

// One of the two is wrong, and nobody can say which.
func TestTwoWritesWithOneNumber(t *testing.T) {
	d := newDisk(t)
	check(t, open(t, d, plain()).Close())
	before := allFiles(t, d)
	path := files(t, d, ".data")[0]
	write(t, open(t, d, plain()), "apple", "1")
	other := d.Content(path)
	d.Restart()
	for name, content := range before {
		d.SetContent(name, []byte(content))
	}
	write(t, open(t, d, plain()), "pear", "1")
	d.Restart()
	d.SetContent(path, other)
	expectRefused(t, d, plain(), record.ErrDamaged)
}

func TestLeftoverFiles(t *testing.T) {
	old := record.Record{Kind: record.Document, Number: 1, ID: "apple", Body: []byte("1")}
	for name, test := range map[string]struct {
		leave     func(t *testing.T, d *simulated.Disk, leftover string)
		isDamaged bool
	}{
		"complete": {func(*testing.T, *simulated.Disk, string) {}, false},
		"empty":    {func(_ *testing.T, d *simulated.Disk, leftover string) { d.SetContent(leftover, []byte{}) }, true},
		"cut": {func(_ *testing.T, d *simulated.Disk, leftover string) {
			content := d.Content(leftover)
			d.SetContent(leftover, content[:len(content)-1])
		}, true},
		"a listed file is missing": {func(t *testing.T, d *simulated.Disk, _ string) { d.SetContent(files(t, d, ".data")[0], nil) }, true},
	} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			write(t, open(t, d, plain()), "apple", "2")
			d.Restart()
			leftover := createDataFile(t, d, 9, old)
			test.leave(t, d, leftover)
			before := d.Content(leftover)
			s := open(t, d, plain())
			expectStates(t, s, map[string]string{"apple": "2"})
			if d.Content(leftover) != nil {
				t.Error("the file is still there under its name")
			}
			if after := d.Content(leftover + ".damaged"); test.isDamaged && !bytes.Equal(after, before) || !test.isDamaged && after != nil {
				t.Errorf("the file was set aside as %q, want that %t", after, test.isDamaged)
			}
		})
	}
}

// The header of a new data file cannot hold a document, and more than that could.
func TestDocumentsWithoutJournal(t *testing.T) {
	d := newDisk(t)
	write(t, open(t, d, plain()), "apple", "1")
	d.Restart()
	d.SetContent(files(t, d, ".journal")[0], nil)
	expectRefused(t, d, plain(), record.ErrDamaged)
	path := files(t, d, ".data")[0]
	content := d.Content(path)
	content[0]++
	d.SetContent(path, content)
	expectRefused(t, d, plain(), record.ErrDamaged)
	d.SetContent(path, content[:record.HeaderSize])
	expect(t, open(t, d, plain()), map[string]string{})
}

// A new number that belongs to a missing file would make a file follow itself.
func TestMissingFileKeepsItsNumber(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Close())
	// The data file gets a higher number than the journal.
	path := files(t, d, ".data")[0]
	header, err := record.DecodeHeader(d.Content(path), encryption.Plain{})
	check(t, err)
	info := journal.FileInfo{Number: 7, Salt: header.Salt[:], Length: record.HeaderSize + 1, Records: 1, Last: 1}
	for _, old := range files(t, d, "") {
		d.SetContent(old, nil)
	}
	created, err := journal.Create(d, folder, 3, encryption.Plain{}, journal.Start{First: 2, Files: []journal.FileInfo{info}})
	check(t, err)
	check(t, created.Close())
	s = open(t, d, plain())
	var damage *shelf.DamageError
	if _, err := s.Read("apple"); !errors.As(err, &damage) || !slices.Equal(damage.Files, []uint64{7}) {
		t.Errorf("Read returned %v, want the damage of file 7", err)
	}
	if found := files(t, d, ".data"); len(found) != 1 || found[0] <= folder+"/"+datafile.Name(7) {
		t.Errorf("the data files are %v, want one with a higher number than 7", found)
	}
}

// The list can be from a later time than the replacement behind it.
func TestReplacementThatIsInTheListAlready(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	check(t, s.Close())
	for _, old := range files(t, d, "") {
		d.SetContent(old, nil)
	}
	first := record.Record{Kind: record.Document, Number: 1, ID: "apple", Body: []byte("1")}
	path := createDataFile(t, d, 8, first)
	header, err := record.DecodeHeader(d.Content(path), encryption.Plain{})
	check(t, err)
	info := journal.FileInfo{Number: 8, Salt: header.Salt[:], Length: int64(len(d.Content(path))), Records: 1, Last: 1}
	created, err := journal.Create(d, folder, 9, encryption.Plain{}, journal.Start{First: 2, Files: []journal.FileInfo{info}})
	check(t, err)
	check(t, created.Write(journal.ReplacementRecord(2, journal.Replacement{Old: 5, New: []journal.FileInfo{info}})))
	created.Commit()
	check(t, created.Write(record.Record{Kind: record.Document, Number: 3, ID: "pear", Body: []byte("1")}))
	created.Commit()
	check(t, created.Close())
	s = open(t, d, plain())
	expect(t, s, map[string]string{"apple": "1", "pear": "1"})
	check(t, s.Close())
	records := journalRecords(t, d)
	if list, err := journal.Files(records[0]); err != nil || len(list) != 1 || list[0].Records != 2 {
		t.Errorf("the list is %+v, %v, want one file with 2 records", list, err)
	}
}

// Recovery needs space for a copy of the journal. Without it, nothing may get lost.
func TestRecoveryOnFullDrive(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	want := map[string]string{}
	for number := range 10 {
		write(t, s, fmt.Sprint(number), fmt.Sprint(number))
		want[fmt.Sprint(number)] = fmt.Sprint(number)
	}
	d.Restart()
	used := 0
	for _, content := range allFiles(t, d) {
		used += len(content)
	}
	failed := 0
	for space := used; ; space += 50 {
		d.SetSpace(int64(space))
		s, err := shelf.Open(d, folder, plain())
		if err == nil {
			expect(t, s, want)
			break
		}
		if !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, syscall.ENOSPC) {
			t.Fatalf("with %d bytes, Open returned %v, want ErrUnavailable and ENOSPC", space, err)
		}
		if failed++; len(files(t, d, ".journal")) != 1 {
			t.Fatalf("with %d bytes, there are the journals %v, want one", space, files(t, d, ".journal"))
		}
	}
	if failed < 10 {
		t.Errorf("there was too little space only %d times", failed)
	}
}

// One journal is a copy of the other until the old one is removed.
func TestRecoveryFindsBothJournals(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	write(t, s, "apple", "2")
	d.Restart()
	path := files(t, d, ".journal")[0]
	before := d.Content(path)
	for operation := 0; ; operation++ {
		d.StopAfter(operation)
		_, err := shelf.Open(d, folder, plain())
		d.Restart()
		if len(files(t, d, ".journal")) == 2 {
			break
		}
		if err == nil {
			t.Fatal("there were never two journals")
		}
	}
	if after := d.Content(path); !bytes.Equal(after, before) {
		t.Error("the old journal was changed")
	}
	expect(t, open(t, d, plain()), map[string]string{"apple": "2"})
}

// A recovery that is stopped after its last journal was written has done everything already. The next one must not start other files
// that follow the same damaged one, or a new file that got lost.
func TestInterruptedRecoveryKeepsFollower(t *testing.T) {
	kept := 0
	for seed := range uint64(20) {
		for operation, isComplete := 0, false; !isComplete; operation++ {
			d := diskOf(t, seed)
			write(t, open(t, d, flushing()), "apple", "1")
			d.Restart()
			check(t, open(t, d, plain()).Flush())
			d.Restart()
			d.SetContent(files(t, d, ".data")[0], nil)
			d.StopAfter(operation)
			_, err := shelf.Open(d, folder, plain())
			isComplete = err == nil
			d.FailPower()
			var follower uint64
			for number := range uint64(20) {
				content, err := journal.Read(d, folder, number, encryption.Plain{})
				if err == nil && content.Start != nil && len(content.Start.Files) == 1 && len(content.Start.Files[0].Damaged) == 1 {
					follower = content.Start.Files[0].Number
				}
			}
			s := open(t, d, plain())
			if got := s.DataFiles(); follower > 0 && !slices.Equal(got, []uint64{1, follower}) || len(got) != 2 {
				t.Fatalf("seed %d, stopped at operation %d: the data files are %v, want 1 and the one that follows it, %d", seed, operation, got, follower)
			}
			if follower > 0 {
				kept++
			}
			expectStates(t, s, map[string]string{"apple": "unreadable"})
			d.Restart()
		}
	}
	if kept < 20 {
		t.Errorf("recovery got as far as its last journal %d times", kept)
	}
}

// The end of a data file can have a write whose predecessor got lost. It does not count, and must not count later either, when the
// numbers before it are used again.
func TestOldWriteBehindTheEndStaysAway(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Flush())
	journalPath, dataPath := files(t, d, ".journal")[0], files(t, d, ".data")[0]
	journalBefore, dataBefore := d.Content(journalPath), d.Content(dataPath)
	write(t, s, "pear", strings.Repeat("x", 500))
	write(t, s, "apple", "lost")
	d.Restart()
	// The power failure took everything but the last write in the data file.
	d.SetContent(journalPath, journalBefore)
	content := d.Content(dataPath)
	clear(content[len(dataBefore) : len(dataBefore)+400])
	d.SetContent(dataPath, content)
	s = open(t, d, plain())
	expect(t, s, map[string]string{"apple": "1"})
	write(t, s, "plum", "1")
	d.Restart()
	expect(t, open(t, d, plain()), map[string]string{"apple": "1", "plum": "1"})
}

// The list says that a write is flushed that the journal should have too. The data file still has it.
func TestMissingWriteIsInTheFlushedPart(t *testing.T) {
	d := newDisk(t)
	check(t, open(t, d, plain()).Close())
	for _, old := range files(t, d, "") {
		d.SetContent(old, nil)
	}
	writes := []record.Record{
		{Kind: record.Document, Number: 1, ID: "apple", Body: []byte("1")},
		{Kind: record.Document, Number: 2, ID: "apple", Body: []byte("2")},
		{Kind: record.Document, Number: 3, Proven: 2, ID: "pear", Body: []byte("1")},
	}
	path := createDataFile(t, d, 1, writes...)
	header, err := record.DecodeHeader(d.Content(path), encryption.Plain{})
	check(t, err)
	info := journal.FileInfo{Number: 1, Salt: header.Salt[:], Length: int64(len(d.Content(path))), Records: 3, Last: 3}
	created, err := journal.Create(d, folder, 2, encryption.Plain{}, journal.Start{First: 1, Files: []journal.FileInfo{info}})
	check(t, err)
	for _, r := range []record.Record{writes[0], writes[2]} {
		check(t, created.Write(r))
		created.Commit()
	}
	check(t, created.Close())
	expect(t, open(t, d, plain()), map[string]string{"apple": "2", "pear": "1"})
}

// The journal that recovery writes first needs only what came after the last list, however long the old one is.
func TestRecoveryCopiesOnlyWhatIsNeeded(t *testing.T) {
	copies := 0
	for operation, isComplete := 0, false; !isComplete; operation++ {
		d := newDisk(t)
		s := open(t, d, plain())
		for number := range 5 {
			write(t, s, fmt.Sprint(number), "1")
		}
		check(t, s.Close())
		s = open(t, d, plain())
		list := s.LastWrite()
		write(t, s, "new", "1")
		old := files(t, d, ".journal")[0]
		d.Restart()
		d.StopAfter(operation)
		_, err := shelf.Open(d, folder, plain())
		isComplete = err == nil
		d.Restart()
		for number := range uint64(20) {
			content, err := journal.Read(d, folder, number, encryption.Plain{})
			if err != nil || content.Start == nil || folder+"/"+journal.Name(number) == old {
				continue
			}
			if copies++; content.Start.First <= list {
				t.Fatalf("the new journal starts with write %d, want one after the list %d", content.Start.First, list)
			}
		}
	}
	if copies == 0 {
		t.Error("there was never a new journal")
	}
}

// Each data file gets only the writes of its own part.
func TestRecoveryKeepsPartsApart(t *testing.T) {
	first, second := part.Part{}.Halves()
	for _, isDamaged := range []bool{false, true} {
		d := newDisk(t)
		check(t, open(t, d, plain()).Close())
		for _, old := range files(t, d, "") {
			d.SetContent(old, nil)
		}
		var infos []journal.FileInfo
		for index, wanted := range []part.Part{first, second} {
			number := uint64(index + 1)
			path := createDataFile(t, d, number)
			header, err := encodedHeader(d, number)
			check(t, err)
			infos = append(infos, journal.FileInfo{Number: number, Salt: header.Salt[:], Part: wanted, Length: record.HeaderSize})
			if isDamaged {
				d.SetContent(path, nil)
			}
		}
		created, err := journal.Create(d, folder, 3, encryption.Plain{}, journal.Start{First: 1, Files: infos})
		check(t, err)
		want, counts := map[string]string{}, make([]uint64, 2)
		for number := range uint64(20) {
			id := fmt.Sprint(number)
			check(t, created.Write(record.Record{Kind: record.Document, Number: number + 1, ID: id, Body: []byte("1")}))
			created.Commit()
			want[id] = "1"
			if first.Covers(part.Hash(id)) {
				counts[0]++
			} else {
				counts[1]++
			}
		}
		check(t, created.Close())
		s := open(t, d, plain())
		expectStates(t, s, want)
		check(t, s.Close())
		list, err := journal.Files(journalRecords(t, d)[0])
		check(t, err)
		if len(list) != 2 {
			t.Fatalf("damaged %t: the list is %+v, want two files", isDamaged, list)
		}
		for _, info := range list {
			wanted := counts[0]
			if info.Part == second {
				wanted = counts[1]
			}
			if uint64(info.Records) != wanted {
				t.Errorf("damaged %t: the file of part %+v has %d records, want %d", isDamaged, info.Part, info.Records, wanted)
			}
		}
	}
}

// A damaged file was missing when the journal was damaged too, so numbers were used again. When it is back, it must not count.
func TestDamagedFileThatComesBackSaysNothing(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, flushing())
	journalPath, dataPath := files(t, d, ".journal")[0], files(t, d, ".data")[0]
	empty := d.Content(journalPath)
	for number := range 10 {
		write(t, s, fmt.Sprint(number), "1")
	}
	d.Restart()
	old := d.Content(dataPath)
	d.SetContent(dataPath, nil)
	d.SetContent(journalPath, empty)
	s = open(t, d, plain())
	d.SetContent(dataPath, old)
	write(t, s, "new", "1")
	d.Restart()
	expectStates(t, open(t, d, plain()), map[string]string{"new": "1", "1": "unreadable"})
}

// Its records do not count, but one of them says that more was flushed than the journal has.
func TestLeftoverFileShowsMissingWrites(t *testing.T) {
	d := newDisk(t)
	write(t, open(t, d, plain()), "apple", "1")
	d.Restart()
	createDataFile(t, d, 9, record.Record{Kind: record.Document, Number: 5, Proven: 4, ID: "pear", Body: []byte("1")})
	expectRefused(t, d, plain(), record.ErrDamaged)
}

// A journal that ends with record.Closed is complete only if no other one goes on after it.
func TestJournalAfterClosedOneCounts(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Close())
	records := journalRecords(t, d)
	closed := records[len(records)-1]
	list, err := journal.Files(records[len(records)-2])
	check(t, err)
	created, err := journal.Create(d, folder, 9, encryption.Plain{}, journal.Start{First: closed.Number + 1, Files: list})
	check(t, err)
	check(t, created.Write(record.Record{Kind: record.Document, Number: closed.Number + 1, ID: "pear", Body: []byte("1")}))
	created.Commit()
	check(t, created.Close())
	expect(t, open(t, d, plain()), map[string]string{"apple": "1", "pear": "1"})
}

// Somebody put back an old copy of the journal, which says that the collection was closed. The data file knows better.
func TestOldJournalOfClosedCollection(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Close())
	path := files(t, d, ".journal")[0]
	old := d.Content(path)
	write(t, open(t, d, plain()), "apple", "2")
	d.Restart()
	d.SetContent(path, old)
	expectRefused(t, d, plain(), record.ErrDamaged)
}

// A file that is shorter than it was on the drive is damaged. It stays as it is, although nothing in it is wrong.
func TestRecoveryLeavesShortFileAlone(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	write(t, s, "pear", "1")
	check(t, s.Close())
	s = open(t, d, plain())
	write(t, s, "plum", "1")
	d.Restart()
	path := files(t, d, ".data")[0]
	content := d.Content(path)[:record.HeaderSize]
	d.SetContent(path, content)
	s = open(t, d, plain())
	if after := d.Content(path); !bytes.Equal(after, content) {
		t.Errorf("the file has %d bytes now, want %d as before", len(after), len(content))
	}
	if all := s.DataFiles(); len(all) != 2 {
		t.Errorf("the data files are %v, want the damaged one and one that follows it", all)
	}
	expectStates(t, s, map[string]string{"apple": "1", "pear": "1", "plum": "1", "other": "unreadable"})
}

// The power failure took what was in the data file, and nobody can read the journal. It is longer than a new one, so it has writes.
func TestDocumentsInUnreadableJournal(t *testing.T) {
	for name, settings := range map[string]shelf.Settings{"plain": plain(), "encrypted": {Keys: newKeys(t)}} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			s := open(t, d, settings)
			journalPath, dataPath := files(t, d, ".journal")[0], files(t, d, ".data")[0]
			empty := len(d.Content(journalPath))
			write(t, s, "", "")
			d.Restart()
			content := d.Content(journalPath)
			clear(content)
			d.SetContent(journalPath, content)
			d.SetContent(dataPath, d.Content(dataPath)[:record.HeaderSize])
			expectRefused(t, d, settings, record.ErrDamaged)
			d.SetContent(journalPath, content[:empty])
			expect(t, open(t, d, settings), map[string]string{})
		})
	}
}
