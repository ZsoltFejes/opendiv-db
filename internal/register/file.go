package register

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

// Each file begins with the same bytes in all versions of the format, so that a newer version can be told from damage:
//
//	0-5    ODIVDB
//	6      L
//	7      version of the format
//	8-15   number of the change, little-endian
//	16-47  SHA-256 of all other bytes
//
// In this version, a JSON array of listed follows, sorted by name.
const (
	magic         = "ODIVDBL"
	formatVersion = 4
	checksumStart = 16
	bodyStart     = checksumStart + sha256.Size
)

var errDamaged = errors.New("the file is damaged")

// content is what one copy of the file has.
type content struct {
	revision uint64
	entries  map[string]Entry
}

// listed is an entry in the file.
type listed struct {
	Name      string
	State     State
	IsNew     bool          `json:",omitempty"`
	DeletedAt time.Time     `json:",omitzero"`
	Passed    time.Duration `json:",omitzero"`  // nanoseconds
	ID        string        `json:",omitempty"` // hexadecimal

	FinalDeletedAt time.Time `json:",omitzero"`
	// Documents is missing if nobody counted them.
	Documents *int `json:",omitempty"`
	IsAbsent  bool `json:",omitempty"`
}

func encodeEntries(revision uint64, entries map[string]Entry) ([]byte, error) {
	all := make([]listed, 0, len(entries))
	for _, name := range slices.Sorted(maps.Keys(entries)) {
		entry := entries[name]
		one := listed{
			Name: name, State: entry.State, IsNew: entry.IsNew, DeletedAt: entry.DeletedAt, Passed: entry.Passed,
			FinalDeletedAt: entry.FinalDeletedAt, IsAbsent: entry.IsAbsent,
		}
		if entry.IsCounted {
			one.Documents = &entry.Documents
		}
		if entry.ID != ([16]byte{}) {
			one.ID = hex.EncodeToString(entry.ID[:])
		}
		all = append(all, one)
	}
	body, err := json.Marshal(all)
	if err != nil {
		return nil, fmt.Errorf("encoding the list of the collections: %w", err)
	}
	return encode(formatVersion, revision, body), nil
}

func encode(version byte, revision uint64, body []byte) []byte {
	encoded := append([]byte(magic), version)
	encoded = binary.LittleEndian.AppendUint64(encoded, revision)
	sum := checksum(encoded, body)
	return append(append(encoded, sum[:]...), body...)
}

func checksum(start, body []byte) [sha256.Size]byte { return sha256.Sum256(slices.Concat(start, body)) }

// readCopy returns errDamaged if the content cannot be used, and ErrNewerVersion if only a newer version can use it.
func readCopy(d disk.Disk, path string) (content, error) {
	file, err := d.Open(path)
	if err != nil {
		return content{}, err
	}
	size, err := file.Size()
	var encoded []byte
	isComplete := false
	if err == nil {
		encoded, isComplete, err = disk.ReadAround(file, 0, size)
	}
	if err = errors.Join(err, file.Close()); err != nil {
		return content{}, err
	}
	if !isComplete {
		return content{}, errDamaged
	}
	return decode(encoded)
}

func decode(encoded []byte) (content, error) {
	if len(encoded) < bodyStart || !bytes.HasPrefix(encoded, []byte(magic)) {
		return content{}, errDamaged
	}
	start, body := encoded[:checksumStart], encoded[bodyStart:]
	if sum := checksum(start, body); !bytes.Equal(encoded[checksumStart:bodyStart], sum[:]) {
		return content{}, errDamaged
	}
	if version := start[len(magic)]; version != formatVersion {
		return content{}, fmt.Errorf("%w: it has version %d", ErrNewerVersion, version)
	}
	// The checksum is right, so whatever is unknown here was written on purpose.
	var all []listed
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&all); err != nil {
		return content{}, fmt.Errorf("%w: %w", ErrNewerVersion, err)
	}
	found := content{revision: binary.LittleEndian.Uint64(start[len(magic)+1:]), entries: make(map[string]Entry, len(all))}
	for _, one := range all {
		if !slices.Contains([]State{Live, Deleted, Removing, Gone}, one.State) {
			return content{}, fmt.Errorf("%w: collection %q is %q", ErrNewerVersion, one.Name, one.State)
		}
		entry := Entry{
			State: one.State, IsNew: one.IsNew, DeletedAt: one.DeletedAt, Passed: one.Passed,
			FinalDeletedAt: one.FinalDeletedAt, IsAbsent: one.IsAbsent,
		}
		if one.Documents != nil {
			entry.Documents, entry.IsCounted = *one.Documents, true
		}
		id, err := hex.DecodeString(one.ID)
		if err != nil || len(id) != 0 && len(id) != len(entry.ID) {
			return content{}, fmt.Errorf("%w: collection %q has the ID %q", ErrNewerVersion, one.Name, one.ID)
		}
		copy(entry.ID[:], id)
		found.entries[one.Name] = entry
	}
	return found, nil
}
