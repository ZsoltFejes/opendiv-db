package shelf_test

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

// sample is a small collection as a program left it.
type sample struct {
	settings shelf.Settings
	disk     *simulated.Disk
	files    map[string]string
	// want has the state of each document as state returns it.
	want map[string]string
}

// newSample has old documents that are only in the data file, and later writes that are in the journal too.
func newSample(t *testing.T, settings shelf.Settings, isClosed bool) *sample {
	t.Helper()
	d := newDisk(t)
	s := open(t, d, settings)
	write(t, s, "old", "1")
	write(t, s, "changed", "1")
	write(t, s, "deleted", "1")
	d.Restart()
	s = open(t, d, settings)
	write(t, s, "changed", "2")
	check(t, s.Delete("deleted"))
	check(t, s.Flush())
	write(t, s, "new", "1")
	write(t, s, "new", "2")
	if isClosed {
		check(t, s.Close())
	}
	d.Restart()
	want := map[string]string{"old": "1", "changed": "2", "deleted": "missing", "new": "2", "other": "missing"}
	return &sample{settings, d, allFiles(t, d), want}
}

// reset brings back all files as they were, except for one with other content.
func (s *sample) reset(t *testing.T, path, content string) {
	t.Helper()
	s.disk.Restart()
	for _, old := range files(t, s.disk, "") {
		if _, exists := s.files[old]; !exists {
			s.disk.SetContent(old, nil)
		}
	}
	for old, right := range s.files {
		s.disk.SetContent(old, []byte(right))
	}
	s.disk.SetContent(path, []byte(content))
}

// check opens the collection twice after a file was damaged. Each document must be right or unreadable, and no file may get worse.
func (s *sample) check(t *testing.T, path, content string) (isOpen bool) {
	t.Helper()
	s.reset(t, path, content)
	before := allFiles(t, s.disk)
	known := map[string]bool{}
	for attempt := range 2 {
		opened, err := shelf.Open(s.disk, folder, s.settings)
		if err != nil {
			if !errors.Is(err, shelf.ErrUnavailable) || attempt > 0 || !strings.HasSuffix(path, journal.Suffix) {
				t.Fatalf("Open returned %v", err)
			}
			if after := allFiles(t, s.disk); !maps.Equal(after, before) {
				t.Fatalf("Open returned %v and changed files", err)
			}
			return false
		}
		for id, wanted := range s.want {
			switch got := state(t, opened, id); {
			case got == wanted:
				known[id] = true
			case got != "unreadable":
				t.Fatalf("document %s is %s, want %s", id, got, wanted)
			case known[id]:
				t.Fatalf("document %s became unreadable", id)
			}
		}
		if s.settings.Keys == plain().Keys {
			s.checkFiles(t, path)
		}
		s.disk.Restart()
	}
	return true
}

// checkFiles expects that the data files are as before the damage, apart from the damaged one.
func (s *sample) checkFiles(t *testing.T, damaged string) {
	t.Helper()
	for path, right := range s.files {
		if strings.HasSuffix(path, datafile.Suffix) && path != damaged && string(s.disk.Content(path)) != right {
			t.Fatalf("%s was changed", path)
		}
	}
}

func samples(t *testing.T, use func(t *testing.T, s *sample)) {
	for name, settings := range map[string]shelf.Settings{"plain": plain(), "encrypted": {Keys: newKeys(t)}} {
		for _, isClosed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, closed %t", name, isClosed), func(t *testing.T) {
				t.Parallel()
				use(t, newSample(t, settings, isClosed))
			})
		}
	}
}

func TestEveryChangedByte(t *testing.T) {
	t.Parallel()
	samples(t, func(t *testing.T, s *sample) {
		for _, path := range slices.Sorted(maps.Keys(s.files)) {
			for place := range len(s.files[path]) {
				changed := []byte(s.files[path])
				changed[place] ^= 1 << (place % 8)
				if !s.check(t, path, string(changed)) {
					t.Fatalf("with byte %d of %s changed, the collection does not open", place, path)
				}
			}
		}
	})
}

func TestEveryCut(t *testing.T) {
	t.Parallel()
	samples(t, func(t *testing.T, s *sample) {
		for _, path := range slices.Sorted(maps.Keys(s.files)) {
			for length := range len(s.files[path]) {
				s.check(t, path, s.files[path][:length])
			}
		}
	})
}
