package shelf_test

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/datafile"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/journal"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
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

// sampleKinds are the ways in which newSample leaves a collection, with those that are tested with encryption too.
var sampleKinds = map[string]bool{"killed": true, "closed": true, "renewed": false, "recovered": false, "followed": false}

// newSample has old documents that are only in the data file, and later writes that are in the journal too. A renewed one has a new journal
// without them. A recovered one was closed before, and then the journal was damaged. The data file of a followed one was missing for a
// while.
func newSample(t *testing.T, settings shelf.Settings, kind string) *sample {
	t.Helper()
	d := newDisk(t)
	s := open(t, d, settings)
	write(t, s, "old", "1")
	write(t, s, "changed", "1")
	write(t, s, "deleted", "1")
	want := map[string]string{"old": "1", "changed": "2", "deleted": "missing", "new": "2", "other": "missing"}
	switch kind {
	case "recovered":
		check(t, s.CloseWithJournal())
		path := files(t, d, ".journal")[0]
		content := d.Content(path)
		content[4096+20] ^= 1 // in the second header, so that all records are still there
		d.SetContent(path, content)
	case "followed":
		check(t, s.CloseWithJournal())
		path := files(t, d, ".data")[0]
		content := d.Content(path)
		d.SetContent(path, nil)
		check(t, open(t, d, settings).CloseWithJournal())
		d.SetContent(path, content)
		want["other"] = "unreadable" // The missing file could have had more documents.
	default:
		d.Restart()
	}
	s = open(t, d, settings)
	write(t, s, "changed", "2")
	check(t, s.Delete("deleted"))
	check(t, s.Flush())
	write(t, s, "new", "1")
	write(t, s, "new", "2")
	switch kind {
	case "killed":
	case "renewed":
		check(t, s.Close())
	default:
		check(t, s.CloseWithJournal())
	}
	d.Restart()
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
		if attempt == 0 && maps.Equal(allFiles(t, s.disk), before) {
			break // The second program would find the same files as the first one.
		}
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

// journalSeen is what Open gets to know from a journal.
type journalSeen struct {
	content journal.Content
	err     string
}

// seeJournal reads a journal with other content, which stays in it.
func seeJournal(t *testing.T, d *simulated.Disk, keys record.Keys, path, content string) journalSeen {
	t.Helper()
	var number uint64
	_, err := fmt.Sscanf(path, folder+"/%d", &number)
	check(t, err)
	d.SetContent(path, []byte(content))
	seen, err := journal.Read(d, folder, number, keys)
	if err != nil {
		return journalSeen{err: err.Error()}
	}
	return journalSeen{content: seen}
}

// damageEverywhere calls damage and check for each place in each file of each kind of sample. A journal is mostly the space between two
// copies. If it reads exactly like the one before, Open cannot tell them apart, so the collection is not opened again.
func damageEverywhere(t *testing.T, damage func(content string, place int) string, isAlwaysOpen bool) {
	const shares = 4 // They run side by side, each with its own disk.
	for name, settings := range map[string]shelf.Settings{"plain": plain(), "encrypted": {Keys: countingKeys{}}} {
		for kind, isEncryptedToo := range sampleKinds {
			if name == "encrypted" && !isEncryptedToo {
				continue
			}
			for share := range shares {
				t.Run(fmt.Sprintf("%s, %s, share %d", name, kind, share), func(t *testing.T) {
					t.Parallel()
					s := newSample(t, settings, kind)
					opened, places := 0, 0
					for _, path := range slices.Sorted(maps.Keys(s.files)) {
						var previous journalSeen
						for place := share; place < len(s.files[path]); place += shares {
							places++
							content := damage(s.files[path], place)
							if strings.HasSuffix(path, journal.Suffix) {
								seen := seeJournal(t, s.disk, settings.Keys, path, content)
								if place > share && reflect.DeepEqual(seen, previous) {
									continue
								}
								previous = seen
							}
							opened++
							if !s.check(t, path, content) && isAlwaysOpen {
								t.Fatalf("with damage at byte %d of %s, the collection does not open", place, path)
							}
						}
					}
					t.Logf("RESULT %d places, opened for %d of them", places, opened)
				})
			}
		}
	}
}

func TestEveryChangedByte(t *testing.T) {
	t.Parallel()
	damageEverywhere(t, func(content string, place int) string {
		changed := []byte(content)
		changed[place] ^= 1 << (place % 8)
		return string(changed)
	}, true)
}

func TestEveryCut(t *testing.T) {
	t.Parallel()
	damageEverywhere(t, func(content string, place int) string { return content[:place] }, false)
}

// countingKeys encrypt like those of the library, but with counted nonces. Thousands of random ones would take most of the time.
type countingKeys struct{}

type countingCipher struct {
	cipher.AEAD
	count *atomic.Uint64
}

func (countingKeys) ForFile(context []byte) (record.Cipher, [16]byte, error) {
	key := sha256.Sum256(context)
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, [16]byte{}, err
	}
	aead, err := cipher.NewGCM(block)
	return countingCipher{aead, new(atomic.Uint64)}, [16]byte{1}, err
}

func (c countingCipher) Overhead() int { return c.NonceSize() + c.AEAD.Overhead() }

func (c countingCipher) Seal(target, plain, additional []byte) []byte {
	nonce := make([]byte, c.NonceSize())
	binary.LittleEndian.PutUint64(nonce, c.count.Add(1))
	return c.AEAD.Seal(append(target, nonce...), nonce, plain, additional)
}

func (c countingCipher) Open(sealed, additional []byte) ([]byte, error) {
	if len(sealed) < c.NonceSize() {
		return nil, errors.New("there is no nonce")
	}
	return c.AEAD.Open(nil, sealed[:c.NonceSize()], sealed[c.NonceSize():], additional)
}
