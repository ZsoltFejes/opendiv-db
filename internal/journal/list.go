package journal

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/part"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// FileInfo describes a data file of the collection.
type FileInfo struct {
	Number uint64
	// Part has the hashes of the IDs that belong to the file.
	Part part.Part
	// Salt is that of the header of the file, so that the file can be read although its header is damaged.
	Salt []byte
	// Length and Records are how much of the file is known to be flushed.
	Length  int64
	Records int
	// Last is a write of the collection. If it or an earlier one belongs to the part, it is in the flushed content of the file.
	Last uint64
	// Damaged are the files that this one follows, because they were damaged. They can have newer versions of all documents that
	// this one does not have.
	Damaged []uint64 `json:",omitempty"`
}

// Start is the beginning of a journal.
type Start struct {
	// First is the number of the first write in the journal. All earlier ones were on the drive when it was created.
	First uint64
	// Files are all data files when the journal started. It is nil if the previous journal is still needed to know them.
	Files []FileInfo `json:",omitempty"`
	// Damaged are the data files that recovery found damaged before it wrote the journal. They can have writes that got lost and whose
	// numbers were used again.
	Damaged []uint64 `json:",omitempty"`
	// Copied is the last write except lists that recovery took from older journals, or 0. They are removed only when all of these writes
	// are on the drive in this journal.
	Copied uint64 `json:",omitempty"`
}

// Replacement says that the files New have the documents of the file Old from now on.
type Replacement struct {
	Old uint64
	New []FileInfo
}

// ListRecord returns the record with the list of all data files.
func ListRecord(number uint64, files []FileInfo) record.Record {
	return record.Record{Kind: record.List, Number: number, Body: encode(files)}
}

// ReplacementRecord returns the record of a replacement.
func ReplacementRecord(number uint64, replacement Replacement) record.Record {
	return record.Record{Kind: record.Replaced, Number: number, Body: encode(replacement)}
}

// RepeatedStart returns the start of a journal once more, for a place behind records that are flushed. It says so without using a
// number.
func RepeatedStart(start Start, proven uint64) record.Record {
	return record.Record{Kind: record.Start, Proven: proven, Body: encode(start)}
}

// encode cannot fail, because the values have nothing that JSON does not know.
func encode(value any) []byte {
	encoded, _ := json.Marshal(value)
	return encoded
}

// Files returns the content of a record of ListRecord.
func Files(list record.Record) ([]FileInfo, error) { return decode[[]FileInfo](list) }

// ReplacementOf returns the content of a record of ReplacementRecord.
func ReplacementOf(replaced record.Record) (Replacement, error) {
	return decode[Replacement](replaced)
}

// decode refuses fields that it does not know. The checksum is right, so they come from a newer version and are no damage.
func decode[Value any](from record.Record) (Value, error) {
	var value Value
	decoder := json.NewDecoder(bytes.NewReader(from.Body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, fmt.Errorf("%w: record %d of the journal: %w", record.ErrNewerVersion, from.Number, err)
	}
	return value, nil
}

// isTwice reports whether a kind of record is written twice, because the whole collection depends on it.
func isTwice(kind record.Kind) bool {
	return kind == record.List || kind == record.Replaced || kind == record.Start
}
