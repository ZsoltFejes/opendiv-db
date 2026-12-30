package shelf_test

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

func TestDocuments(t *testing.T) {
	s := open(t, newDisk(t), plain())
	if _, err := s.Read("apple"); !errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Read of a missing document returned %v, want ErrNotFound", err)
	}
	written, err := s.Write("apple", []byte(`{"Price":1}`))
	check(t, err)
	if got, err := s.Read("apple"); err != nil || got.ID != "apple" || string(got.Data) != `{"Price":1}` || !got.Time.Equal(written) {
		t.Errorf("Read returned %v, %v", got, err)
	}
	write(t, s, "apple", `{"Price":2}`)
	write(t, s, "Apple", `{"Price":3}`)
	if got := contents(t, s); !maps.Equal(got, map[string]string{"apple": `{"Price":2}`, "Apple": `{"Price":3}`}) {
		t.Errorf("the collection has %v", got)
	}
	check(t, s.Delete("apple"))
	if _, err := s.Read("apple"); !errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Read of a deleted document returned %v, want ErrNotFound", err)
	}
	if got := contents(t, s); !maps.Equal(got, map[string]string{"Apple": `{"Price":3}`}) {
		t.Errorf("after Delete, the collection has %v", got)
	}
}

func TestDeletingNothingWritesNothing(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	path := files(t, d, ".journal")[0]
	before := len(d.Content(path))
	if err := s.Delete("apple"); !errors.Is(err, shelf.ErrNotFound) {
		t.Errorf("Delete returned %v, want ErrNotFound", err)
	}
	if after := len(d.Content(path)); after != before {
		t.Errorf("the journal grew from %d to %d bytes", before, after)
	}
}

func TestStore(t *testing.T) {
	var announced []string
	settings := plain()
	settings.Changed = func(id string) { announced = append(announced, id) }
	s := open(t, newDisk(t), settings)
	first := shelf.Document{ID: "apple", Time: time.Unix(1000, 5).UTC(), Data: []byte("1")}
	newer, other := first, first
	newer.Time = newer.Time.Add(1)
	other.Data = []byte("2")
	for _, test := range []struct {
		document shelf.Document
		changed  bool
	}{{first, true}, {first, false}, {newer, true}, {first, true}, {other, true}, {other, false}} {
		before := len(announced)
		check(t, s.Store(test.document))
		if changed := len(announced) > before; changed != test.changed {
			t.Errorf("Store of %v announced a change: %t, want %t", test.document, changed, test.changed)
		}
		if got, err := s.Read("apple"); err != nil || !got.Time.Equal(test.document.Time) || string(got.Data) != string(test.document.Data) {
			t.Errorf("after Store of %v, Read returned %v, %v", test.document, got, err)
		}
	}
	check(t, s.Delete("apple"))
	if len(announced) != 5 {
		t.Errorf("there were notices for %v, want 5", announced)
	}
}

func TestTimeNeverGoesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := open(t, newDisk(t), plain())
		var last time.Time
		for range 5 {
			written, err := s.Write("apple", []byte("1"))
			check(t, err)
			if written.Before(last) || written.Location() != time.UTC {
				t.Errorf("a write at %v came after one at %v", written, last)
			}
			last = written
			time.Sleep(time.Second)
		}
		if want := last.Add(time.Second); !time.Now().Equal(want) {
			t.Errorf("the last write was at %v, a second before %v", last, time.Now())
		}
	})
}

type place struct {
	hash uint64
	id   string
}

func compare(a, b place) int {
	if a.hash != b.hash {
		if a.hash < b.hash {
			return -1
		}
		return 1
	}
	return strings.Compare(a.id, b.id)
}

func TestAfterGoesByHash(t *testing.T) {
	s := open(t, newDisk(t), plain())
	var want []place
	for number := range 100 {
		id := fmt.Sprint(number)
		write(t, s, id, id)
		want = append(want, place{part.Hash(id), id})
	}
	slices.SortFunc(want, compare)
	read := func(after place) []place {
		var found []place
		for document, err := range s.After(after.hash, after.id) {
			check(t, err)
			if document.ID != string(document.Data) {
				t.Errorf("document %s has %s", document.ID, document.Data)
			}
			found = append(found, place{part.Hash(document.ID), document.ID})
		}
		return found
	}
	if got := read(place{}); !slices.Equal(got, want) {
		t.Errorf("After returned %v, want %v", got, want)
	}
	for index, after := range want {
		if got := read(after); !slices.Equal(got, want[index+1:]) {
			t.Errorf("after %v, there are %v, want %v", after, got, want[index+1:])
		}
	}
	for range s.After(0, "") {
		break
	}
}

func TestScanEnds(t *testing.T) {
	s := open(t, newDisk(t), plain())
	for number := range 10 {
		write(t, s, fmt.Sprint(number), "1")
	}
	visits := 0
	visit := func(shelf.Document) error {
		visits++
		if visits == 3 {
			return errTest
		}
		return nil
	}
	if err := s.Scan(func() error { return nil }, visit); !errors.Is(err, errTest) || visits != 3 {
		t.Errorf("Scan returned %v after %d documents, want the error of the third", err, visits)
	}
	if err := s.Scan(func() error { return errTest }, func(shelf.Document) error { return nil }); !errors.Is(err, errTest) {
		t.Errorf("Scan returned %v, want the error of ended", err)
	}
}

func TestReopening(t *testing.T) {
	keys, err := encryption.NewKeys("only for tests, 26 characters", "salt")
	check(t, err)
	for name, settings := range map[string]shelf.Settings{"plain": plain(), "encrypted": {Keys: keys}} {
		t.Run(name, func(t *testing.T) {
			d := newDisk(t)
			want := map[string]string{}
			for round := range 4 {
				s := open(t, d, settings)
				if got := contents(t, s); !maps.Equal(got, want) {
					t.Errorf("in round %d, the collection has %v, want %v", round, got, want)
				}
				if round == 2 {
					check(t, s.Close()) // Nothing was written.
					continue
				}
				write(t, s, "apple", fmt.Sprint(round))
				write(t, s, fmt.Sprint(round), "1")
				want["apple"], want[fmt.Sprint(round)] = fmt.Sprint(round), "1"
				check(t, s.Close())
			}
		})
	}
}

func TestReadingChangesNoFile(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	write(t, s, "apple", "1")
	check(t, s.Close())
	before := d.Operations()
	s = open(t, d, plain())
	contents(t, s)
	check(t, s.Close())
	if after := d.Operations(); after != before {
		t.Errorf("opening, reading and closing changed the disk %d times", after-before)
	}
}

func TestInUse(t *testing.T) {
	d := newDisk(t)
	s := open(t, d, plain())
	if _, err := shelf.Open(d, folder, plain()); !errors.Is(err, disk.ErrInUse) || !errors.Is(err, shelf.ErrUnavailable) {
		t.Errorf("the second Open returned %v, want ErrInUse and ErrUnavailable", err)
	}
	check(t, s.Close())
	check(t, open(t, d, plain()).Close())
}

func TestClosed(t *testing.T) {
	s := open(t, newDisk(t), plain())
	write(t, s, "apple", "1")
	check(t, s.Close())
	check(t, s.Close())
	for name, use := range map[string]func() error{
		"Write":  func() error { _, err := s.Write("apple", []byte("2")); return err },
		"Store":  func() error { return s.Store(shelf.Document{ID: "apple", Data: []byte("2")}) },
		"Delete": func() error { return s.Delete("apple") },
		"Read":   func() error { _, err := s.Read("apple"); return err },
		"Flush":  s.Flush,
		"Scan": func() error {
			return s.Scan(func() error { return nil }, func(shelf.Document) error { return nil })
		},
		"After": func() error {
			for _, err := range s.After(0, "") {
				return err
			}
			return nil
		},
	} {
		if err := use(); !errors.Is(err, shelf.ErrClosed) {
			t.Errorf("after Close, %s returned %v, want ErrClosed", name, err)
		}
	}
}

// The callback for flushing comes once, and again only for what is written after a flush.
func TestNeedsFlush(t *testing.T) {
	calls := 0
	settings := plain()
	settings.NeedsFlush = func() { calls++ }
	s := open(t, newDisk(t), settings)
	for round := range 3 {
		write(t, s, "apple", "1")
		write(t, s, "apple", "2")
		if calls != round+1 {
			t.Errorf("there were %d calls in round %d, want %d", calls, round, round+1)
		}
		check(t, s.Flush())
	}
}

// Several goroutines use a collection on the real disk, each its own documents and all a shared one. Its files are split and cleaned
// meanwhile.
func TestManyUsers(t *testing.T) {
	d, path := disk.System{}, t.TempDir()+"/Orders"
	settings := flushing()
	settings.Limits = shelf.Limits{Documents: 10, Bytes: 10_000, OldBytes: 500}
	work := make(chan struct{}, 1)
	settings.NeedsWork = func() {
		select {
		case work <- struct{}{}:
		default:
		}
	}
	s, err := shelf.Open(d, path, settings)
	check(t, err)
	var done replacements
	stop, maintained := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(maintained)
		for {
			select {
			case <-work:
				if err := done.maintain(s); err != nil {
					t.Error(err)
				}
			case <-stop:
				return
			}
		}
	}()
	want, mutex := map[string]string{}, sync.Mutex{}
	var group sync.WaitGroup
	for user := range 8 {
		group.Go(func() {
			random := rand.New(rand.NewPCG(uint64(user), 1))
			own := map[string]string{}
			for number := range 40 {
				id, data := fmt.Sprint(user, "/", random.IntN(10)), fmt.Sprint(number)
				if _, exists := own[id]; exists && random.IntN(3) == 0 {
					if err := s.Delete(id); err != nil {
						t.Error(err)
					}
					delete(own, id)
				} else {
					if _, err := s.Write(id, []byte(data)); err != nil {
						t.Error(err)
					}
					own[id] = data
				}
				if _, err := s.Write("shared", []byte("1")); err != nil {
					t.Error(err)
				}
				if got, err := s.Read(id); err == nil && string(got.Data) != own[id] || err != nil && own[id] != "" {
					t.Errorf("document %s has %s, %v, want %q", id, got.Data, err, own[id])
				}
				if number%10 == 0 {
					if err := s.Scan(func() error { return nil }, func(shelf.Document) error { return nil }); err != nil {
						t.Error(err)
					}
				}
			}
			mutex.Lock()
			defer mutex.Unlock()
			maps.Copy(want, own)
		})
	}
	group.Wait()
	want["shared"] = "1"
	close(stop)
	<-maintained
	for range 5 {
		check(t, done.maintain(s)) // What was not done yet when the last user finished.
	}
	if done.splits.Load() < 3 || done.cleanings.Load() == 0 {
		t.Errorf("%v, want both", &done)
	}
	if got := contents(t, s); !maps.Equal(got, want) {
		t.Errorf("the collection has %v, want %v", got, want)
	}
	check(t, s.Close())
	s, err = shelf.Open(d, path, settings)
	check(t, err)
	if got := contents(t, s); !maps.Equal(got, want) {
		t.Errorf("after opening it again, the collection has %v, want %v", got, want)
	}
	check(t, s.Close())
}

// lateDisk lets another program create the folder at the same moment.
type lateDisk struct {
	disk.Disk
	other func()
}

func (l *lateDisk) CreateFolder(path string) error {
	if do := l.other; do != nil {
		l.other = nil
		do()
	}
	return l.Disk.CreateFolder(path)
}

func TestTwoProgramsCreateTheSameCollection(t *testing.T) {
	d := newDisk(t)
	other := make(chan *shelf.Shelf, 1)
	_, err := shelf.Open(&lateDisk{Disk: d, other: func() { other <- open(t, d, plain()) }}, folder, plain())
	if !errors.Is(err, disk.ErrInUse) {
		t.Errorf("Open returned %v, want ErrInUse", err)
	}
	write(t, <-other, "apple", "1")
	// If the other one has ended already, its collection is opened.
	d = newDisk(t)
	s, err := shelf.Open(&lateDisk{Disk: d, other: func() {
		s := open(t, d, plain())
		write(t, s, "apple", "1")
		check(t, s.Close())
	}}, folder, plain())
	check(t, err)
	expect(t, s, map[string]string{"apple": "1"})
}

// Files of others can have any name. If a name of the library itself has the highest number, there is none for the next file.
func TestHighestNumber(t *testing.T) {
	const highest = "18446744073709551615"
	for name, isEnd := range map[string]bool{
		highest + ".txt": false, highest: false, highest + ".data.copy": false, "+1.data": false, highest + ".data.damaged": true,
		highest + ".data.2.damaged": true, highest + ".text.damaged": false,
	} {
		d := newDisk(t)
		s := open(t, d, plain())
		write(t, s, "apple", "1")
		check(t, s.Close())
		d.SetContent(folder+"/"+name, []byte("x"))
		s = open(t, d, plain())
		write(t, s, "pear", "1")
		d.Restart()
		before := allFiles(t, d)
		if isEnd {
			if _, err := shelf.Open(d, folder, plain()); !errors.Is(err, shelf.ErrUnavailable) || !strings.Contains(err.Error(), "number") {
				t.Errorf("with %s, Open returned %v, want ErrUnavailable because there are no more numbers", name, err)
			}
			if !maps.Equal(allFiles(t, d), before) {
				t.Errorf("with %s, Open changed the files", name)
			}
			continue
		}
		for range 2 {
			expect(t, open(t, d, plain()), map[string]string{"apple": "1", "pear": "1"})
			d.Restart()
		}
	}
}
