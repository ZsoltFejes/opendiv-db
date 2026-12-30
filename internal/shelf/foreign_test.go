package shelf_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"maps"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

const otherFolder = "db/Other"

// named returns the settings with the keys of the collection in this folder, like a database does.
func named(settings shelf.Settings, folder string) shelf.Settings {
	if keys, isEncrypted := settings.Keys.(*encryption.Keys); isEncrypted {
		settings.Keys = keys.ForCollection(folder)
	}
	return settings
}

// eachPair calls test with a disk that has two collections with the same names of files and the same IDs of documents, whose content is mine
// and them. Whoever puts a file of one into the other one must not get the wrong content. The settings are those of the collection with mine.
func eachPair(t *testing.T, fileCount int, test func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string)) {
	keys, err := encryption.NewKeys(strings.Repeat("k", 26), "")
	check(t, err)
	endings := map[string]func(s *shelf.Shelf) error{
		"not closed": (*shelf.Shelf).Flush, "closed": (*shelf.Shelf).Close, "closed with its journal": (*shelf.Shelf).CloseWithJournal,
	}
	for name, used := range map[string]record.Keys{"plain": encryption.Plain{}, "encrypted": keys} {
		for ending, end := range endings {
			t.Run(fmt.Sprintf("%d files, %s, %s", fileCount, name, ending), func(t *testing.T) {
				d := newDisk(t)
				settings := splitting()
				settings.Keys = used
				var ids []string
				for one, content := range map[string]string{folder: "mine", otherFolder: "them"} {
					s, err := shelf.Open(d, one, named(settings, one))
					check(t, err)
					ids = append(slices.Sorted(maps.Keys(split(t, s, fileCount))), "a", "b", "c") // One file needs no other documents.
					for _, id := range ids {
						write(t, s, id, content)
					}
					check(t, end(s))
				}
				d.Restart()
				test(t, d, named(settings, folder), ids)
			})
		}
	}
}

// useOther puts a file of the other collection in the place of the one with the same name.
func useOther(d *simulated.Disk, path string) {
	d.SetContent(path, d.Content(otherFolder+"/"+filepath.Base(path)))
}

// expectNothingWrong expects that each document is as it was, or unreadable, and returns how many are unreadable.
func expectNothingWrong(t *testing.T, s *shelf.Shelf, ids []string) (unreadable int) {
	t.Helper()
	if len(ids) == 0 {
		t.Fatal("there are no documents, so this test proves nothing")
	}
	for _, id := range ids {
		switch document, err := s.Read(id); {
		case errors.Is(err, shelf.ErrUnreadable):
			unreadable++
		case err != nil || string(document.Data) != "mine":
			t.Errorf("document %s is %q, %v, want mine or ErrUnreadable", id, document.Data, err)
		}
	}
	return unreadable
}

// expectNamed expects that the collection does not open, that the error has the names of these files, and that all files stay as they are. It
// returns the error.
func expectNamed(t *testing.T, d *simulated.Disk, settings shelf.Settings, names ...string) error {
	t.Helper()
	before := allFiles(t, d)
	_, err := shelf.Open(d, folder, settings)
	if !errors.Is(err, shelf.ErrUnavailable) {
		t.Fatalf("with the foreign files %v, Open returned %v, want ErrUnavailable", names, err)
	}
	for _, name := range names {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("Open returned %v, which does not name %s", err, name)
		}
	}
	if !maps.Equal(allFiles(t, d), before) {
		t.Errorf("with the foreign files %v, Open changed the files", names)
	}
	d.Restart()
	return err
}

// expectMine expects that the collection opens with all documents.
func expectMine(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
	t.Helper()
	s, err := shelf.Open(d, folder, settings)
	check(t, err)
	if count := expectNothingWrong(t, s, ids); count > 0 {
		t.Errorf("%d of %d documents are unreadable", count, len(ids))
	}
}

// Nobody can say which file is in the wrong place, so nothing may be changed before somebody has decided that.
func TestForeignFileStopsCollection(t *testing.T) {
	for _, fileCount := range []int{1, 4} {
		eachPair(t, fileCount, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
			for _, path := range append(files(t, d, journal.Suffix), files(t, d, datafile.Suffix)...) {
				own := d.Content(path)
				useOther(d, path)
				expectNamed(t, d, settings, filepath.Base(path))
				d.SetContent(path, own)
			}
			expectMine(t, d, settings, ids)
		})
	}
}

// The other collection has more files than this one. When they are gone again, everything is as before.
func TestCopiedAndRemovedFiles(t *testing.T) {
	for _, suffix := range []string{journal.Suffix, datafile.Suffix, ""} {
		eachPair(t, 1, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
			var added []string
			for number := uint64(40); number < 50; number++ { // more than this collection has
				for ending, kind := range map[string]record.FileKind{journal.Suffix: record.Journal, datafile.Suffix: record.DataFile} {
					if !strings.HasSuffix(ending, suffix) {
						continue
					}
					name := map[record.FileKind]string{record.Journal: journal.Name(number), record.DataFile: datafile.Name(number)}[kind]
					encoded, err := record.NewHeader(kind, number, record.CollectionID{4, 5, 6}).Encode(named(settings, "db/Another").Keys)
					check(t, err)
					d.SetContent(folder+"/"+name, encoded)
					added = append(added, name)
				}
			}
			expectNamed(t, d, settings, append(added, "040506")...)
			for _, name := range added {
				d.SetContent(folder+"/"+name, nil)
			}
			expectMine(t, d, settings, ids)
		})
	}
}

// The header does not say any more that the file belongs to another collection.
func TestForeignFileWithDamagedHeader(t *testing.T) {
	for _, fileCount := range []int{1, 4} {
		eachPair(t, fileCount, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
			for _, path := range append(files(t, d, journal.Suffix), files(t, d, datafile.Suffix)...) {
				copied := d.Clone(rand.New(rand.NewPCG(1, 1)))
				useOther(copied, path)
				content := copied.Content(path)
				content[20] ^= 1
				if strings.HasSuffix(path, journal.Suffix) {
					content[4096+20] ^= 1 // the second header
				}
				copied.SetContent(path, content)
				if s, err := shelf.Open(copied, folder, settings); err == nil {
					expectNothingWrong(t, s, ids)
				}
			}
		})
	}
}

// The header of a data file does not say to which collection it belongs. The journal still says how to read the file, if it is the right one.
func TestDataFileWithoutID(t *testing.T) {
	otherKeys, err := encryption.NewKeys(strings.Repeat("o", 26), "")
	check(t, err)
	for name, change := range map[string]struct {
		do     func(content []byte) []byte
		isLost bool
	}{
		"damaged header": {do: func(content []byte) []byte {
			content[20]++
			return content
		}},
		"another key": {isLost: true, do: func(content []byte) []byte {
			encoded, err := record.NewHeader(record.DataFile, 1, record.NewCollectionID()).Encode(otherKeys)
			check(t, err)
			return append(encoded, content[record.HeaderSize:]...)
		}},
	} {
		for _, fileCount := range []int{1, 4} { // The journal alone can say it too.
			eachPair(t, fileCount, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
				path := files(t, d, datafile.Suffix)[fileCount/4]
				d.SetContent(path, change.do(d.Content(path)))
				s, err := shelf.Open(d, folder, settings)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if count := expectNothingWrong(t, s, ids); fileCount > 1 && count == len(ids) || count > 0 && !change.isLost {
					t.Errorf("%s: %d of %d documents are unreadable", name, count, len(ids))
				}
			})
		}
	}
}

// The file is not damaged, so a newer version of the library must find it and the journal as they were, and read everything.
func TestDataFileOfNewerVersion(t *testing.T) {
	for _, fileCount := range []int{1, 4} {
		eachPair(t, fileCount, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
			found := files(t, d, datafile.Suffix)
			path := found[len(found)-1] // Earlier ones can be there although others took their place.
			own, newer := d.Content(path), d.Content(path)
			newer[7]++
			sum := crc32.Checksum(newer[:record.HeaderSize-4], crc32.MakeTable(crc32.Castagnoli))
			binary.LittleEndian.PutUint32(newer[record.HeaderSize-4:], sum)
			d.SetContent(path, newer)
			err := expectNamed(t, d, settings, filepath.Base(path))
			if !errors.Is(err, record.ErrNewerVersion) || errors.Is(err, record.ErrDamaged) {
				t.Errorf("Open returned %v, want ErrNewerVersion and not ErrDamaged", err)
			}
			d.SetContent(path, own)
			expectMine(t, d, settings, ids)
		})
	}
}

// While the collection is in use, the journals are only read when a data file is damaged.
func TestForeignFileOfRunningCollection(t *testing.T) {
	eachPair(t, 1, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
		s, err := shelf.Open(d, folder, settings)
		check(t, err)
		other, err := shelf.Open(d, otherFolder, named(settings, otherFolder))
		check(t, err)
		for _, one := range []*shelf.Shelf{s, other} {
			write(t, one, "new", map[bool]string{true: "mine", false: "them"}[one == s])
		}
		useOther(d, files(t, d, journal.Suffix)[0])
		d.SetContent(files(t, d, datafile.Suffix)[0], []byte("x"))
		expectNothingWrong(t, s, append(ids, "new"))
	})
	eachPair(t, 1, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
		s, err := shelf.Open(d, folder, settings)
		check(t, err)
		foreign := files(t, d, datafile.Suffix)[0]
		useOther(d, foreign)
		expectNothingWrong(t, s, ids)
		write(t, s, "new", "mine") // Another file follows this one.
		check(t, s.Flush())
		d.Restart()
		expectNamed(t, d, settings, filepath.Base(foreign))
		d.SetContent(foreign, nil)
		s, err = shelf.Open(d, folder, settings)
		check(t, err)
		if count := expectNothingWrong(t, s, append(ids, "new")); count > len(ids) {
			t.Error("the document that was written later is unreadable")
		}
	})
}

// A program ends between starting a journal and deleting the earlier one, and then one of the two is replaced by the journal of another
// collection.
func TestOneOfTwoJournalsIsForeign(t *testing.T) {
	for _, place := range []int{0, 1} {
		eachPair(t, 4, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
			for _, one := range []string{folder, otherFolder} {
				hook := &flushHook{Disk: d}
				s, err := shelf.Open(hook, one, named(settings, one))
				check(t, err)
				content := map[string]string{folder: "mine", otherFolder: "them"}[one]
				for number := 0; !s.IsJournalFull(); number++ {
					write(t, s, ids[number%len(ids)], content)
				}
				// A data file can only be flushed when the new journal is there.
				hook.before = func(path string) error {
					if strings.HasSuffix(path, datafile.Suffix) {
						return errTest
					}
					return nil
				}
				if err := s.Maintain(); !errors.Is(err, errTest) {
					t.Fatalf("Maintain returned %v, want the error of the drive", err)
				}
			}
			d.Restart()
			journals := files(t, d, journal.Suffix)
			if len(journals) != 2 || d.Content(otherFolder+"/"+filepath.Base(journals[place])) == nil {
				t.Fatalf("there are the journals %v, want the same two in both collections", journals)
			}
			own := d.Content(journals[place])
			useOther(d, journals[place])
			expectNamed(t, d, settings, filepath.Base(journals[place]))
			d.SetContent(journals[place], own)
			expectMine(t, d, settings, ids)
		})
	}
}

// A copy of a folder has the same ID, so only the name tells its files apart.
func TestFilesOfAnotherName(t *testing.T) {
	eachPair(t, 1, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
		if _, isEncrypted := settings.Keys.(*encryption.Keys); !isEncrypted {
			return // Without a key, a collection does not know its name.
		}
		const copied = "db/Copied"
		all := append(files(t, d, journal.Suffix), files(t, d, datafile.Suffix)...)
		check(t, d.CreateFolder(copied))
		for _, path := range all {
			d.SetContent(copied+"/"+filepath.Base(path), d.Content(path))
		}
		before := allFiles(t, d)
		if _, err := shelf.Open(d, copied, named(settings, copied)); !errors.Is(err, shelf.ErrOtherName) || errors.Is(err, record.ErrWrongKey) {
			t.Errorf("Open of the copy returned %v, want ErrOtherName", err)
		}
		if err := shelf.CheckKey(d, copied, idOf(t, d, copied), named(settings, copied).Keys); !errors.Is(err, shelf.ErrOtherName) {
			t.Errorf("CheckKey returned %v, want ErrOtherName", err)
		}
		if !maps.Equal(allFiles(t, d), before) {
			t.Error("Open changed the files")
		}
		d.Restart()
		// A single file with the ID of this collection and the key of another name gets into it.
		path := files(t, d, datafile.Suffix)[0]
		own := d.Content(path)
		header, err := record.DecodeHeader(own, settings.Keys)
		check(t, err)
		encoded, err := header.Encode(named(settings, copied).Keys)
		check(t, err)
		d.SetContent(path, append(encoded, own[record.HeaderSize:]...))
		if err := expectNamed(t, d, settings); !errors.Is(err, shelf.ErrOtherName) {
			t.Errorf("with a file of another name, Open returned %v, want ErrOtherName", err)
		}
		d.SetContent(path, own)
		expectMine(t, d, settings, ids)
	})
}

// Without a journal, nobody knows which data files there were.
func TestOnlyDataFilesAreLeft(t *testing.T) {
	eachPair(t, 4, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, _ []string) {
		d.SetContent(files(t, d, journal.Suffix)[0], nil)
		if _, err := shelf.Open(d, folder, settings); !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, record.ErrDamaged) {
			t.Errorf("Open returned %v, want ErrUnavailable and ErrDamaged", err)
		}
		foreign := files(t, d, datafile.Suffix)[0]
		useOther(d, foreign)
		expectNamed(t, d, settings, filepath.Base(foreign))
	})
}

// Files that a program began to create can be there again after a power failure, although they were removed. They have an ID that the next
// program does not know, and must not look like files of another collection.
func TestCreationAfterRemovedCreation(t *testing.T) {
	for seed := range uint64(200) {
		for failing, isCreated := 1, false; !isCreated; failing++ {
			d := diskOf(t, seed)
			check(t, d.CreateFolder(folder))
			removed, err := datafile.Create(d, folder, record.NewHeader(record.DataFile, 3, record.NewCollectionID()), false, encryption.Plain{})
			check(t, err)
			check(t, removed.Flush())
			check(t, removed.Close())
			check(t, d.FlushFolder(folder))
			check(t, d.FlushFolder("db"))
			check(t, d.Remove(files(t, d, datafile.Suffix)[0]))
			hook, flushes := &flushHook{Disk: d}, 0
			hook.before = func(string) error {
				if flushes++; flushes == failing {
					return errTest
				}
				return nil
			}
			_, err = shelf.Open(hook, folder, flushing())
			isCreated = err == nil
			d.FailPower()
			s, err := shelf.Open(d, folder, flushing())
			if err != nil {
				t.Fatalf("seed %d, flush %d failed: %v", seed, failing, err)
			}
			write(t, s, "new", "1")
		}
	}
}

// The journal is lost, or cannot be read, and there is only the file of a collection that was never used. Nothing is missing then.
func TestUnusedCollectionWithoutJournal(t *testing.T) {
	for name, content := range map[string][]byte{"no journal": nil, "empty journal": {}, "incomplete header": make([]byte, 20)} {
		d := newDisk(t)
		open(t, d, plain())
		d.Restart()
		d.SetContent(files(t, d, journal.Suffix)[0], content)
		s, err := shelf.Open(d, folder, plain())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		write(t, s, "new", "1")
	}
}

// A replaced file is only waiting for its removal, so it does not matter that it cannot be opened. If it could decide to which collection
// the files belong, nobody may guess.
func TestFileThatNobodyMayOpen(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	replaced := files(t, d, datafile.Suffix)[0]
	want := split(t, s, 2)
	check(t, s.Flush())
	d.Restart()
	if d.Content(replaced) == nil || len(files(t, d, datafile.Suffix)) != 3 {
		t.Fatalf("there are the files %v, want the first one and two in its place", files(t, d, ""))
	}
	locked := badFile{d, replaced, fs.ErrPermission}
	expect(t, open(t, locked, splitting()), want)

	d = newDisk(t)
	write(t, open(t, d, plain()), "apple", "1")
	d.Restart()
	locked = badFile{d, files(t, d, datafile.Suffix)[0], fs.ErrPermission}
	if _, err := shelf.Open(locked, folder, plain()); !errors.Is(err, fs.ErrPermission) || errors.Is(err, record.ErrDamaged) {
		t.Errorf("Open returned %v, want only ErrPermission", err)
	}
}

// Somebody put a file of another collection in the place of a replaced one, and it cannot be opened when the collection is. It is the
// only copy of what it has, so it must not be deleted with the replaced files.
func TestForeignFileInPlaceOfReplacedOne(t *testing.T) {
	const never, once, eachTime = 0, 1, math.MaxInt
	for _, one := range []struct {
		reason error
		// failures is how often the file cannot be opened, and isRenamed says that its header has another number.
		failures  int
		isRenamed bool
	}{
		{fs.ErrPermission, once, false}, {fs.ErrPermission, eachTime, false}, {fs.ErrNotExist, once, false}, {fs.ErrNotExist, eachTime, false},
		{nil, never, true}, {fs.ErrPermission, once, true},
	} {
		d := newDisk(t)
		s := open(t, d, splitting())
		replaced := files(t, d, datafile.Suffix)[0]
		want := split(t, s, 2)
		check(t, s.Flush())
		other, err := shelf.Open(d, otherFolder, splitting())
		check(t, err)
		split(t, other, 2)
		check(t, other.Flush())
		d.Restart()
		useOther(d, replaced)
		if one.isRenamed {
			d.SetContent(replaced, d.Content(otherFolder+"/"+filepath.Base(files(t, d, datafile.Suffix)[1])))
		}
		foreign := d.Content(replaced)
		failures := one.failures
		s = open(t, &awayHook{Disk: d, reason: one.reason, opening: func(path string) bool {
			if path != replaced || failures == 0 {
				return false
			}
			failures--
			return true
		}}, splitting())
		expect(t, s, want)
		check(t, s.Close())
		isKept := func(path string) bool { return bytes.Equal(d.Content(path), foreign) }
		if !slices.ContainsFunc(files(t, d, ""), isKept) {
			t.Errorf("%+v: the foreign file was deleted, there are %v", one, files(t, d, ""))
		}
	}
}

// There is no journal yet because the program that created the collection was interrupted, so only the data file knows the ID.
func TestOnlyFileCannotBeOpenedForAMoment(t *testing.T) {
	d := newDisk(t)
	open(t, d, plain())
	d.Restart()
	d.SetContent(files(t, d, journal.Suffix)[0], nil)
	before := allFiles(t, d)
	_, err := shelf.Open(&lockedHook{d, 1, syscall.EMFILE}, folder, plain())
	if !errors.Is(err, shelf.ErrUnavailable) || !errors.Is(err, syscall.EMFILE) {
		t.Errorf("Open returned %v, want ErrUnavailable and EMFILE", err)
	}
	if !maps.Equal(allFiles(t, d), before) {
		t.Error("Open changed the files")
	}
	d.Restart()
	write(t, open(t, d, plain()), "new", "1")
}

// lockedHook is a drive that cannot open data files for the first few times.
type lockedHook struct {
	disk.Disk
	remaining int
	reason    error
}

func (h *lockedHook) Open(path string) (disk.File, error) {
	if h.remaining > 0 && strings.HasSuffix(path, datafile.Suffix) {
		h.remaining--
		return nil, &fs.PathError{Op: "open", Path: path, Err: h.reason}
	}
	return h.Disk.Open(path)
}

// The journal is foreign, and just when Open compares it with the data file, that cannot be opened. The journal alone must not decide then.
func TestForeignJournalNextToLockedFile(t *testing.T) {
	eachPair(t, 1, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, _ []string) {
		useOther(d, files(t, d, journal.Suffix)[0])
		for _, reason := range []error{fs.ErrPermission, fs.ErrNotExist} {
			for attempts := range 6 {
				copied := d.Clone(rand.New(rand.NewPCG(1, 1)))
				if _, err := shelf.Open(&lockedHook{copied, attempts, reason}, folder, settings); !errors.Is(err, shelf.ErrUnavailable) {
					t.Errorf("after %d times %v, Open returned %v, want ErrUnavailable", attempts, reason, err)
				}
				if !maps.Equal(allFiles(t, copied), allFiles(t, d)) {
					t.Errorf("after %d times %v, Open changed the files", attempts, reason)
				}
			}
		}
	})
}

// The own data file cannot be opened, and only the foreign journal says that others took its place. That is no reason to go on without it.
func TestForeignJournalReplacesLockedFile(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, splitting())
	write(t, s, "apple", "mine")
	check(t, s.Flush())
	other, err := shelf.Open(d, otherFolder, splitting())
	check(t, err)
	split(t, other, 2)
	check(t, other.Flush())
	d.Restart()
	useOther(d, files(t, d, journal.Suffix)[0])
	for _, reason := range []error{fs.ErrPermission, fs.ErrNotExist} {
		for attempts := range 6 {
			copied := d.Clone(rand.New(rand.NewPCG(1, 1)))
			if _, err := shelf.Open(&lockedHook{copied, attempts, reason}, folder, splitting()); !errors.Is(err, shelf.ErrUnavailable) {
				t.Errorf("after %d times %v, Open returned %v, want ErrUnavailable", attempts, reason, err)
			}
			if !maps.Equal(allFiles(t, copied), allFiles(t, d)) {
				t.Errorf("after %d times %v, Open changed the files", attempts, reason)
			}
		}
	}
}

// Another file followed the foreign one, so nothing reads it any more. Whether the program closed the collection makes no difference.
func TestForeignFileThatWasFollowed(t *testing.T) {
	eachPair(t, 1, func(t *testing.T, d *simulated.Disk, settings shelf.Settings, ids []string) {
		s, err := shelf.Open(d, folder, settings)
		check(t, err)
		foreign := files(t, d, datafile.Suffix)[0]
		useOther(d, foreign)
		expectNothingWrong(t, s, ids)
		write(t, s, "new", "mine")
		check(t, s.Close())
		if d.Content(foreign) != nil {
			expectNamed(t, d, settings, filepath.Base(foreign))
		}
	})
}
