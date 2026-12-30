package record

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"
)

// Kind says what a record means.
type Kind byte

// The kinds of records. Their numbers are in the files, so they never change.
const (
	// Document has the current data of a document.
	Document Kind = iota + 1
	// Deletion says that a document was deleted.
	Deletion
	// Unreadable stands for a document whose data was damaged when its file was replaced.
	Unreadable
	// List has the data files of a collection.
	List
	// Replaced says which data files took the place of another one.
	Replaced
	// Start is the first record of a journal. It has no number. Repeated later, its Proven says what is flushed.
	Start
	// Closed is the last record of a journal after which everything was flushed.
	Closed
)

// Record is one entry of a file. Which fields are used depends on the kind.
type Record struct {
	Kind Kind
	// Number counts the writes of a collection without gaps.
	Number uint64
	// Proven is the last write that was known to be flushed when this record was written.
	Proven uint64
	ID     string
	Time   time.Time
	Body   []byte
}

// The fields of a head. Their numbers are in the files, so they never change.
const (
	kindField = iota + 1
	numberField
	provenField
	idField
	timeField
	bodyCheckField
)

const timeSize = 12

// head is the part of a record that says what the body is.
type head struct {
	Record
	hasBody   bool
	bodyCheck uint32
}

func appendField(target []byte, field byte, content []byte) []byte {
	target = append(target, field)
	target = binary.AppendUvarint(target, uint64(len(content)))
	return append(target, content...)
}

func appendNumber(target []byte, field byte, number uint64) []byte {
	var encoded [binary.MaxVarintLen64]byte
	return appendField(target, field, encoded[:binary.PutUvarint(encoded[:], number)])
}

// append writes the fields in ascending order and leaves out those that are empty, so that each head has only one encoding.
func (h head) append(target []byte) []byte {
	target = appendField(target, kindField, []byte{byte(h.Kind)})
	target = appendNumber(target, numberField, h.Number)
	if h.Proven > 0 {
		target = appendNumber(target, provenField, h.Proven)
	}
	if h.ID != "" {
		target = append(target, idField)
		target = binary.AppendUvarint(target, uint64(len(h.ID)))
		target = append(target, h.ID...)
	}
	if !h.Time.IsZero() {
		var encoded [timeSize]byte
		binary.LittleEndian.PutUint64(encoded[:], uint64(h.Time.Unix()))
		binary.LittleEndian.PutUint32(encoded[8:], uint32(h.Time.Nanosecond()))
		target = appendField(target, timeField, encoded[:])
	}
	if h.hasBody {
		var encoded [4]byte
		binary.LittleEndian.PutUint32(encoded[:], h.bodyCheck)
		target = appendField(target, bodyCheckField, encoded[:])
	}
	return target
}

// decodeHead returns ErrNewerVersion for fields and kinds that it does not know, because ignoring them could give a document
// another meaning.
func decodeHead(content []byte) (head, error) {
	var decoded head
	for rest := content; len(rest) > 0; {
		field := rest[0]
		length, size := binary.Uvarint(rest[1:])
		if size <= 0 || length > uint64(len(rest)-1-size) {
			return head{}, fmt.Errorf("%w: a field is longer than its head", ErrDamaged)
		}
		value := rest[1+size:][:length]
		rest = rest[1+size+int(length):]
		if field > bodyCheckField {
			return head{}, fmt.Errorf("%w: it has the unknown field %d", ErrNewerVersion, field)
		}
		if !decoded.set(field, value) {
			return head{}, fmt.Errorf("%w: field %d is wrong", ErrDamaged, field)
		}
	}
	if decoded.Kind > Closed {
		return head{}, fmt.Errorf("%w: it has the unknown kind of record %d", ErrNewerVersion, decoded.Kind)
	}
	// This refuses missing, repeated and unordered fields, and numbers that are written in another way.
	if decoded.Kind == 0 || !bytes.Equal(decoded.append(nil), content) {
		return head{}, fmt.Errorf("%w: a head is wrong", ErrDamaged)
	}
	return decoded, nil
}

func (h *head) set(field byte, value []byte) (valid bool) {
	switch field {
	case kindField:
		if len(value) != 1 {
			return false
		}
		h.Kind = Kind(value[0])
	case numberField:
		h.Number, valid = decodeNumber(value)
		return valid
	case provenField:
		h.Proven, valid = decodeNumber(value)
		return valid
	case idField:
		h.ID = string(value)
	case timeField:
		if len(value) != timeSize {
			return false
		}
		h.Time = time.Unix(int64(binary.LittleEndian.Uint64(value)), int64(binary.LittleEndian.Uint32(value[8:]))).UTC()
	case bodyCheckField:
		if len(value) != 4 {
			return false
		}
		h.hasBody, h.bodyCheck = true, binary.LittleEndian.Uint32(value)
	default:
		return false
	}
	return true
}

func decodeNumber(value []byte) (uint64, bool) {
	number, size := binary.Uvarint(value)
	return number, size == len(value) && size > 0
}
