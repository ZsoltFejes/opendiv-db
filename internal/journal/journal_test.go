package journal_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

var path = "db/" + journal.Name(3)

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

func files() []journal.FileInfo {
	return []journal.FileInfo{
		{Number: 1, Part: part.Part{Depth: 1}, Salt: bytes.Repeat([]byte{1}, 32), Length: 100, Records: 5, Last: 9},
		{Number: 2, Part: part.Part{Depth: 1, Prefix: 1}, Salt: bytes.Repeat([]byte{2}, 32), Length: 1 << 40, Last: 9, Damaged: []uint64{1}},
	}
}

func document(number uint64, data string) record.Record {
	return record.Record{Kind: record.Document, Number: number, Proven: 9, ID: "apple", Time: time.Unix(1, 0).UTC(), Body: []byte(data)}
}

func write(t testing.TB, j *journal.Journal, r record.Record) {
	t.Helper()
	check(t, j.Write(r))
	j.Commit()
}

// sample has every kind of record that a journal can have.
func sample(t testing.TB, d disk.Disk, keys record.Keys) []record.Record {
	t.Helper()
	created, err := journal.Create(d, "db", newHeader(3), keys, journal.Start{First: 10, Files: files()})
	check(t, err)
	records := []record.Record{
		document(10, "1"),
		{Kind: record.Deletion, Number: 11, ID: "apple", Time: time.Unix(2, 0).UTC()},
		journal.ReplacementRecord(12, journal.Replacement{Old: 1, New: files()}),
		document(13, "2"),
		journal.ListRecord(14, files()),
		document(15, "3"),
		{Kind: record.Closed, Number: 16, Proven: 15},
	}
	for _, r := range records {
		write(t, created, r)
	}
	check(t, created.Flush())
	check(t, created.Close())
	return records
}

func newHeader(number uint64) record.Header {
	return record.NewHeader(record.Journal, number, record.CollectionID{1, 2, 3})
}

func read(t testing.TB, d disk.Disk, keys record.Keys) journal.Content {
	t.Helper()
	content, err := journal.Read(d, "db", 3, keys)
	check(t, err)
	return content
}

func newKeys(t testing.TB) record.Keys {
	t.Helper()
	keys, err := encryption.NewKeys("only for tests, 26 characters", "")
	check(t, err)
	return keys
}

func TestJournalComesBack(t *testing.T) {
	for name, keys := range map[string]record.Keys{"plain": encryption.Plain{}, "encrypted": newKeys(t)} {
		d := newDisk(t)
		records := sample(t, d, keys)
		content := read(t, d, keys)
		if content.Start == nil || !reflect.DeepEqual(*content.Start, journal.Start{First: 10, Files: files()}) {
			t.Errorf("%s: the start came back as %v", name, content.Start)
		}
		if !reflect.DeepEqual(content.Records, records) {
			t.Errorf("%s: the records came back as %v, want %v", name, content.Records, records)
		}
		if header := content.Header; header.Kind != record.Journal || header.Number != 3 || header.Collection != newHeader(3).Collection {
			t.Errorf("%s: the header came back as %v", name, header)
		}
		if content.Damaged || !content.Closed {
			t.Errorf("%s: damaged %t, closed %t, want only closed", name, content.Damaged, content.Closed)
		}
		if list, err := journal.Files(content.Records[4]); err != nil || !reflect.DeepEqual(list, files()) {
			t.Errorf("%s: the list came back as %v, %v", name, list, err)
		}
		if replacement, err := journal.ReplacementOf(content.Records[2]); err != nil || !reflect.DeepEqual(replacement, journal.Replacement{Old: 1, New: files()}) {
			t.Errorf("%s: the replacement came back as %v, %v", name, replacement, err)
		}
	}
}

// Without the header, the list or a replacement, the whole collection could not be read any more.
func TestOneDamagedSectorHitsOnlyOneCopy(t *testing.T) {
	t.Parallel()
	const sector = 4096
	d := newDisk(t)
	records := sample(t, d, newKeys(t))
	good := d.Content(path)
	for start := 0; start < len(good); start += 97 {
		for _, kind := range []string{"zeros", "garbage", "unreadable"} {
			damaged := bytes.Clone(good)
			hit := damaged[start:min(len(good), start+sector)]
			d.FailReads(path, 0, 0)
			switch kind {
			case "zeros":
				clear(hit)
			case "garbage":
				copy(hit, bytes.Repeat([]byte{0xAA}, sector))
			}
			d.SetContent(path, damaged)
			if kind == "unreadable" {
				// Drives report whole sectors, which begin at multiples of their size.
				first := int64(start / sector * sector)
				d.FailReads(path, first, first+sector)
			}
			content := read(t, d, newKeys(t))
			if content.Start == nil {
				t.Fatalf("%s from %d: the start is gone", kind, start)
			}
			found := map[uint64]bool{}
			for _, r := range content.Records {
				found[r.Number] = true
			}
			for _, r := range records {
				if (r.Kind == record.List || r.Kind == record.Replaced) && !found[r.Number] {
					t.Errorf("%s from %d: the record %d is gone", kind, start, r.Number)
				}
			}
		}
	}
}

func TestDamageIsSeen(t *testing.T) {
	t.Parallel()
	d := newDisk(t)
	sample(t, d, encryption.Plain{})
	good := d.Content(path)
	for place := range good {
		damaged := bytes.Clone(good)
		damaged[place] ^= 1
		d.SetContent(path, damaged)
		if content := read(t, d, encryption.Plain{}); !content.Damaged && !content.Unfinished {
			t.Fatalf("with byte %d changed, the journal looks undamaged", place)
		} else if content.Closed {
			t.Fatalf("with byte %d changed, the journal looks closed", place)
		}
	}
	for length := range good {
		d.SetContent(path, good[:length])
		content, err := journal.Read(d, "db", 3, encryption.Plain{})
		if err == nil && content.Closed || err != nil && !errors.Is(err, record.ErrDamaged) {
			t.Fatalf("with %d bytes, Read returned closed %t, %v", length, content.Closed, err)
		}
	}
}

// An interrupted write leaves something wrong only behind all other records.
func TestDamageDiffersFromInterruptedWrite(t *testing.T) {
	d := newDisk(t)
	created, err := journal.Create(d, "db", newHeader(3), encryption.Plain{}, journal.Start{First: 1})
	check(t, err)
	var ends []int64
	for number := range uint64(3) {
		write(t, created, document(number+1, "1"))
		ends = append(ends, created.Size())
	}
	good := d.Content(path)
	for _, test := range []struct {
		place   int64
		records int
		damaged bool
	}{{ends[1] - 1, 2, true}, {ends[2] - 1, 2, false}} {
		changed := bytes.Clone(good)
		changed[test.place] ^= 1
		d.SetContent(path, changed)
		if content := read(t, d, encryption.Plain{}); len(content.Records) != test.records || content.Damaged != test.damaged || !content.Unfinished {
			t.Errorf("with byte %d changed, there are %d records, damaged %t, unfinished %t", test.place, len(content.Records), content.Damaged, content.Unfinished)
		}
	}
}

func TestUnusableHeader(t *testing.T) {
	d := newDisk(t)
	sample(t, d, newKeys(t))
	if _, err := journal.Read(d, "db", 3, encryption.Plain{}); !errors.Is(err, record.ErrWrongKey) {
		t.Errorf("with another key, Read returned %v, want ErrWrongKey", err)
	}
	content := d.Content(path)
	clear(content[:5000])
	d.SetContent(path, content)
	if _, err := journal.Read(d, "db", 3, newKeys(t)); !errors.Is(err, record.ErrDamaged) {
		t.Errorf("without both headers, Read returned %v, want ErrDamaged", err)
	}
}

// failingDisk is a drive that opens no file.
type failingDisk struct {
	disk.Disk
	reason error
}

func (f failingDisk) Open(path string) (disk.File, error) {
	return nil, &fs.PathError{Op: "open", Path: path, Err: f.reason}
}

// Only one reason for not opening a journal says that its content is gone. The caller found the journal in the folder, so if it does not exist,
// it can be there again in a moment.
func TestJournalThatCannotBeOpened(t *testing.T) {
	for reason, isDamage := range map[error]bool{fs.ErrNotExist: false, syscall.EIO: true, syscall.EMFILE: false, fs.ErrPermission: false} {
		_, err := journal.Read(failingDisk{reason: reason}, "db", 3, newKeys(t))
		if !errors.Is(err, reason) || errors.Is(err, record.ErrDamaged) != isDamage {
			t.Errorf("after %v, Read returned %v, want that it is damage: %t", reason, err, isDamage)
		}
	}
}

func TestDiscardedWrite(t *testing.T) {
	d := newDisk(t)
	created, err := journal.Create(d, "db", newHeader(3), encryption.Plain{}, journal.Start{First: 1})
	check(t, err)
	write(t, created, document(1, "1"))
	d.SetSpace(created.Size() + 10)
	if err := created.Write(document(2, "failed")); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("Write returned %v, want ENOSPC", err)
	}
	check(t, created.Discard())
	d.SetSpace(-1)
	write(t, created, document(2, "2"))
	content := read(t, d, encryption.Plain{})
	if len(content.Records) != 2 || string(content.Records[1].Body) != "2" || content.Damaged || content.Unfinished {
		t.Errorf("the journal has %v, damaged %t, unfinished %t", content.Records, content.Damaged, content.Unfinished)
	}
}

// The next write gets the same number, so nothing of the discarded one may come back.
func TestDiscardedWriteStaysAwayAfterPowerFailure(t *testing.T) {
	for seed := range uint64(100) {
		d := simulated.New(rand.New(rand.NewPCG(seed, 1)))
		check(t, d.CreateFolder("db"))
		check(t, d.FlushFolder(""))
		created, err := journal.Create(d, "db", newHeader(3), encryption.Plain{}, journal.Start{First: 1})
		check(t, err)
		check(t, d.FlushFolder("db"))
		check(t, created.Write(document(1, "1")))
		check(t, created.Discard())
		d.FailPower()
		if size := int64(len(d.Content(path))); size != created.Size() {
			t.Fatalf("seed %d: the journal has %d bytes, want %d", seed, size, created.Size())
		}
	}
}

// The flush of the last record can have failed. A power failure would then leave a hole in front of everything that is behind it.
func TestGoingOnAfterClosingReplacesTheLastRecord(t *testing.T) {
	d := newDisk(t)
	records := sample(t, d, encryption.Plain{})
	size := len(d.Content(path))
	opened, err := journal.Open(d, "db", read(t, d, encryption.Plain{}), encryption.Plain{})
	check(t, err)
	if after := len(d.Content(path)); after != size {
		t.Errorf("Open changed the size from %d to %d", size, after)
	}
	check(t, opened.Discard())
	write(t, opened, document(16, "16"))
	content := read(t, d, encryption.Plain{})
	want := append(records[:len(records)-1], document(16, "16"))
	if !reflect.DeepEqual(content.Records, want) || content.Closed || content.Damaged || content.Unfinished {
		t.Errorf("the journal has %v, closed %t, damaged %t, unfinished %t, want %v", content.Records, content.Closed, content.Damaged, content.Unfinished, want)
	}
	if _, err := journal.Open(d, "db", content, encryption.Plain{}); err == nil {
		t.Error("Open accepted a journal that is not closed")
	}
}

// A field that this version does not know can change what the list means.
func TestListOfNewerVersion(t *testing.T) {
	r := record.Record{Kind: record.List, Body: []byte(`[{"Number":1,"Compressed":true}]`)}
	if _, err := journal.Files(r); !errors.Is(err, record.ErrNewerVersion) {
		t.Errorf("Files returned %v, want ErrNewerVersion", err)
	}
}

func BenchmarkJournal(b *testing.B) {
	folder := b.TempDir()
	created, err := journal.Create(disk.System{}, folder, newHeader(3), encryption.Plain{}, journal.Start{First: 1})
	check(b, err)
	r := document(1, strings.Repeat("x", 1000))
	b.Run("write", func(b *testing.B) {
		for b.Loop() {
			write(b, created, r)
		}
	})
	b.Run("write and flush", func(b *testing.B) {
		for b.Loop() {
			write(b, created, r)
			check(b, created.Flush())
		}
	})
	b.Run("read 64 MB", func(b *testing.B) {
		large, err := journal.Create(disk.System{}, folder, newHeader(4), encryption.Plain{}, journal.Start{First: 1})
		check(b, err)
		for number := uint64(1); large.Size() < 64<<20; number++ {
			r.Number, r.ID = number, fmt.Sprint(number)
			write(b, large, r)
		}
		for b.Loop() {
			_, err := journal.Read(disk.System{}, folder, 4, encryption.Plain{})
			check(b, err)
		}
	})
}

func TestEmptySize(t *testing.T) {
	for name, keys := range map[string]record.Keys{"plain": encryption.Plain{}, "encrypted": newKeys(t)} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			start := journal.Start{First: 1, Files: []journal.FileInfo{{Number: 1, Salt: make([]byte, 32), Length: 64}}}
			created, err := journal.Create(d, "db", newHeader(1), keys, start)
			check(t, err)
			if size, err := journal.EmptySize(start, keys); err != nil || size != created.Size() {
				t.Errorf("EmptySize returned %d, %v, want %d", size, err, created.Size())
			}
		})
	}
}

// The earlier writes were on the drive when the journal was created. If they are missing later, something is damaged.
func TestStartSaysWhatIsFlushed(t *testing.T) {
	d := newDisk(t)
	_, err := journal.Create(d, "db", newHeader(3), encryption.Plain{}, journal.Start{First: 12})
	check(t, err)
	whole := d.Content(path)
	for _, sector := range []int{-1, 0, 4096} { // Each sector has at most one of the two copies.
		damaged := bytes.Clone(whole)
		if sector >= 0 {
			damaged[sector+len(damaged)-4096-1] ^= 1
		}
		d.SetContent(path, damaged)
		if content := read(t, d, encryption.Plain{}); content.Proven != 11 || content.Start == nil || content.Start.First != 12 {
			t.Errorf("with the sector at %d damaged, write %d is flushed, and the start is %+v, want 11 and 12", sector, content.Proven, content.Start)
		}
	}
}

// Recovery repeats the start behind everything that it copied and flushed. The copies can end with record.Closed, but the journal is
// not closed then.
func TestRepeatedStartSaysWhatIsFlushed(t *testing.T) {
	d := newDisk(t)
	start := journal.Start{First: 1, Files: []journal.FileInfo{{Number: 1, Salt: []byte("salt"), Length: 64}}}
	created, err := journal.Create(d, "db", newHeader(3), encryption.Plain{}, start)
	check(t, err)
	write(t, created, document(1, "1"))
	write(t, created, record.Record{Kind: record.Closed, Number: 2, Proven: 1})
	if content := read(t, d, encryption.Plain{}); !content.Closed || content.Proven != 0 {
		t.Errorf("the journal is closed: %t, and its start says that write %d is flushed", content.Closed, content.Proven)
	}
	before := int(created.Size())
	write(t, created, journal.RepeatedStart(start, 2))
	expectOpenRefused := func(content journal.Content) {
		t.Helper()
		if _, err := journal.Open(d, "db", content, encryption.Plain{}); err == nil || content.Closed {
			t.Errorf("the journal is closed: %t, and Open returned %v", content.Closed, err)
		}
	}
	content := read(t, d, encryption.Plain{})
	if content.Proven != 2 || len(content.Records) != 2 || content.Damaged || content.Unfinished || !reflect.DeepEqual(*content.Start, start) {
		t.Errorf("the journal has %+v", content)
	}
	expectOpenRefused(content)
	whole := d.Content(path)
	d.SetContent(path, whole[:before])
	if content := read(t, d, encryption.Plain{}); !content.Closed || content.Proven != 0 {
		t.Error("cut exactly behind record.Closed, the journal must look closed. This is why nobody may copy that record")
	}
	for length := before + 1; length < len(whole); length++ {
		d.SetContent(path, whole[:length])
		expectOpenRefused(read(t, d, encryption.Plain{}))
	}
	// One sector has at most one of the two copies.
	for sector := before / 4096 * 4096; sector < len(whole); sector += 4096 {
		damaged := bytes.Clone(whole)
		clear(damaged[max(before, sector):min(len(whole), sector+4096)])
		d.SetContent(path, damaged)
		if content := read(t, d, encryption.Plain{}); content.Proven != 2 {
			t.Errorf("with the sector at %d damaged, the starts say that write %d is flushed, want 2", sector, content.Proven)
		}
		expectOpenRefused(read(t, d, encryption.Plain{}))
	}
}
