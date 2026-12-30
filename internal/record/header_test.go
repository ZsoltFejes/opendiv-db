package record_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

const testKey = "only for tests, 26 characters"

var testCollection = record.CollectionID{1, 2, 3, 15: 16}

func newKeys(t testing.TB, key string) *encryption.Keys {
	t.Helper()
	keys, err := encryption.NewKeys(key, "salt")
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// withAndWithoutKey runs a test for encrypted files and for others.
func withAndWithoutKey(t *testing.T, test func(t *testing.T, keys record.Keys)) {
	t.Run("encrypted", func(t *testing.T) { test(t, newKeys(t, testKey)) })
	t.Run("plain", func(t *testing.T) { test(t, encryption.Plain{}) })
}

func encodeHeader(t testing.TB, header record.Header, keys record.Keys) []byte {
	t.Helper()
	encoded, err := header.Encode(keys)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func TestHeaderComesBack(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		for _, header := range []record.Header{record.NewHeader(record.DataFile, 7, testCollection), record.NewHeader(record.Journal, 1<<40, testCollection)} {
			encoded := encodeHeader(t, header, keys)
			if len(encoded) != record.HeaderSize {
				t.Errorf("the header has %d bytes, want %d", len(encoded), record.HeaderSize)
			}
			if decoded, err := record.DecodeHeader(append(encoded, "more"...), keys); err != nil || decoded != header {
				t.Errorf("the header came back as %v, %v, want %v", decoded, err, header)
			}
		}
	})
}

// Whoever wants to know only which collection a file belongs to may not have its key.
func TestCollectionOf(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		encoded := encodeHeader(t, record.NewHeader(record.DataFile, 7, testCollection), keys)
		if id, err := record.CollectionOf(append(encoded, "more"...)); err != nil || id != testCollection {
			t.Errorf("CollectionOf returned %x, %v, want %x", id, err, testCollection)
		}
		for index := range encoded {
			damaged := bytes.Clone(encoded)
			damaged[index]++
			if id, err := record.CollectionOf(damaged); !errors.Is(err, record.ErrDamaged) || id != (record.CollectionID{}) {
				t.Errorf("with byte %d damaged, CollectionOf returned %x, %v, want ErrDamaged", index, id, err)
			}
		}
		if _, err := record.CollectionOf(encoded[:record.HeaderSize-1]); !errors.Is(err, record.ErrDamaged) {
			t.Errorf("CollectionOf of a part returned %v, want ErrDamaged", err)
		}
	})
}

func TestSaltsDiffer(t *testing.T) {
	if one, other := record.NewHeader(record.DataFile, 1, testCollection), record.NewHeader(record.DataFile, 1, testCollection); one.Salt == other.Salt {
		t.Error("two files have the same salt")
	}
}

// Damage must not look like a wrong key.
func TestDamagedHeaderIsNoWrongKey(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		encoded := encodeHeader(t, record.NewHeader(record.DataFile, 7, testCollection), keys)
		for place := range encoded {
			damaged := bytes.Clone(encoded)
			damaged[place] ^= 0x10
			if _, err := record.DecodeHeader(damaged, keys); !errors.Is(err, record.ErrDamaged) || errors.Is(err, record.ErrWrongKey) {
				t.Errorf("with byte %d changed, DecodeHeader returned %v, want only ErrDamaged", place, err)
			}
		}
		for length := range encoded {
			if _, err := record.DecodeHeader(encoded[:length], keys); !errors.Is(err, record.ErrDamaged) {
				t.Errorf("with %d bytes, DecodeHeader returned %v, want ErrDamaged", length, err)
			}
		}
	})
}

func TestCollectionIDsDiffer(t *testing.T) {
	if one, other := record.NewCollectionID(), record.NewCollectionID(); one == other || one == (record.CollectionID{}) {
		t.Errorf("two collections have the IDs %x and %x", one, other)
	}
}

// Somebody changes the ID and the checksum. Without encryption, nobody can notice that.
func TestCollectionIDIsAuthenticated(t *testing.T) {
	withAndWithoutKey(t, func(t *testing.T, keys record.Keys) {
		header := record.NewHeader(record.DataFile, 7, testCollection)
		encoded := encodeHeader(t, header, keys)
		header.Collection[5]++
		place := bytes.Index(encoded, testCollection[:])
		if place < 0 {
			t.Fatal("the header does not have the ID")
		}
		encoded[place+5]++
		sum := crc32.Checksum(encoded[:record.HeaderSize-4], crc32.MakeTable(crc32.Castagnoli))
		binary.LittleEndian.PutUint32(encoded[record.HeaderSize-4:], sum)
		decoded, err := record.DecodeHeader(encoded, keys)
		if _, isPlain := keys.(encryption.Plain); isPlain {
			if err != nil || decoded != header {
				t.Errorf("DecodeHeader returned %v, %v, want the header with the other ID", decoded, err)
			}
		} else if !errors.Is(err, record.ErrWrongKey) {
			t.Errorf("DecodeHeader returned %v, want ErrWrongKey", err)
		}
	})
}

func TestWrongKey(t *testing.T) {
	right, wrong := newKeys(t, testKey), newKeys(t, testKey+"!")
	encrypted := encodeHeader(t, record.NewHeader(record.Journal, 7, testCollection), right)
	plain := encodeHeader(t, record.NewHeader(record.Journal, 7, testCollection), encryption.Plain{})
	for name, test := range map[string]struct {
		content []byte
		keys    record.Keys
	}{
		"another key":                         {encrypted, wrong},
		"no key for an encrypted file":        {encrypted, encryption.Plain{}},
		"a key for a file without encryption": {plain, right},
	} {
		if _, err := record.DecodeHeader(test.content, test.keys); !errors.Is(err, record.ErrWrongKey) {
			t.Errorf("%s: DecodeHeader returned %v, want ErrWrongKey", name, err)
		}
	}
}

func TestHeaderOfNewerVersion(t *testing.T) {
	encoded := encodeHeader(t, record.NewHeader(record.Journal, 7, testCollection), encryption.Plain{})
	encoded[7]++
	sum := crc32.Checksum(encoded[:record.HeaderSize-4], crc32.MakeTable(crc32.Castagnoli))
	binary.LittleEndian.PutUint32(encoded[record.HeaderSize-4:], sum)
	if _, err := record.DecodeHeader(encoded, encryption.Plain{}); !errors.Is(err, record.ErrNewerVersion) || errors.Is(err, record.ErrDamaged) {
		t.Errorf("DecodeHeader returned %v, want only ErrNewerVersion", err)
	}
}
