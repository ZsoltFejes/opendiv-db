package record

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"iter"
)

const (
	// marker is the beginning of each record. The byte 0xFF is in no text in UTF-8, so neither an ID nor JSON contains it.
	marker = "\xffODR"

	headLengthPlace = 4
	bodyLengthPlace = 8
	frameCheckPlace = 12

	// FrameSize is the size of the beginning of each record, which has the size of the rest.
	FrameSize = 16
	// largestBody is the size of the largest body that a record can have.
	largestBody = 1 << 30

	// placeSize is the size of the kind and number of the file, the position and the ID of the collection.
	placeSize = 1 + 8 + 8 + 16
	// contextSize is the size of what is authenticated with each head: the place and both lengths.
	contextSize = placeSize + 8
)

// Codec writes and reads the records of one file. It is safe for concurrent use.
type Codec struct {
	header Header
	cipher Cipher
}

// Stored is a record together with its place in the file.
type Stored struct {
	Record
	Position, Length int64
}

// NewCodec returns the Codec for the file with this header.
func NewCodec(header Header, keys Keys) (*Codec, error) {
	cipher, _, err := header.cipher(keys)
	if err != nil {
		return nil, fmt.Errorf("preparing file %d: %w", header.Number, err)
	}
	return &Codec{header: header, cipher: cipher}, nil
}

// context returns what ties a record to its place. The first placeSize bytes are the place.
func (c *Codec) context(position int64, headLength, bodyLength uint32) [contextSize]byte {
	var context [contextSize]byte
	context[0] = byte(c.header.Kind)
	binary.LittleEndian.PutUint64(context[1:], c.header.Number)
	binary.LittleEndian.PutUint64(context[9:], uint64(position))
	copy(context[17:], c.header.Collection[:])
	binary.LittleEndian.PutUint32(context[placeSize:], headLength)
	binary.LittleEndian.PutUint32(context[placeSize+4:], bodyLength)
	return context
}

func checksum(first, second []byte) uint32 {
	return crc32.Update(crc32.Checksum(first, checksums), checksums, second)
}

// Append appends the record to target, for writing it at position.
func (c *Codec) Append(target []byte, position int64, record Record) ([]byte, error) {
	if len(record.Body) > largestBody {
		return nil, fmt.Errorf("the content has %d bytes, and at most %d are possible", len(record.Body), largestBody)
	}
	overhead := c.cipher.Overhead()
	written := head{Record: record, hasBody: len(record.Body) > 0}
	bodyLength := 0
	if written.hasBody {
		place := c.context(position, 0, 0)
		written.bodyCheck = checksum(place[:placeSize], record.Body)
		bodyLength = len(record.Body) + overhead
	}
	plainHead := written.append(make([]byte, 0, 128))
	headLength := len(plainHead) + overhead
	context := c.context(position, uint32(headLength), uint32(bodyLength))

	start := len(target)
	target = append(target, marker...)
	target = append(target, context[placeSize:]...)
	target = append(target, 0, 0, 0, 0) // The checksum follows below.
	target = c.cipher.Seal(target, plainHead, context[:])
	storedHead := target[start+FrameSize:]
	binary.LittleEndian.PutUint32(target[start+frameCheckPlace:], checksum(context[:], storedHead))
	if written.hasBody {
		target = c.cipher.Seal(target, record.Body, append(context[:], storedHead...))
	}
	return target, nil
}

// decoded is a record whose body was not looked at.
type decoded struct {
	head
	stored    Stored // without the body
	bodyStart int64
	// additional is what the body is authenticated with.
	additional []byte
}

// decodeHead needs only the frame and the head in content. Available is the size of the file from position on.
func (c *Codec) decodeHead(content []byte, position, available int64) (decoded, error) {
	size, valid := HeadSize(content)
	if !valid {
		return decoded{}, fmt.Errorf("%w: there is no record at %d", ErrDamaged, position)
	}
	headLength, bodyLength := binary.LittleEndian.Uint32(content[headLengthPlace:]), binary.LittleEndian.Uint32(content[bodyLengthPlace:])
	end := size + int64(bodyLength)
	if end > available || size > int64(len(content)) {
		return decoded{}, fmt.Errorf("%w: the record at %d has no end", ErrDamaged, position)
	}
	context := c.context(position, headLength, bodyLength)
	storedHead := content[FrameSize:size]
	if checksum(context[:], storedHead) != binary.LittleEndian.Uint32(content[frameCheckPlace:]) {
		return decoded{}, fmt.Errorf("%w: the record at %d has a wrong checksum", ErrDamaged, position)
	}
	plainHead, err := c.cipher.Open(storedHead, context[:])
	if err != nil {
		return decoded{}, fmt.Errorf("%w: the record at %d: %w", ErrDamaged, position, err)
	}
	head, err := decodeHead(plainHead)
	if err != nil {
		return decoded{}, fmt.Errorf("the record at %d: %w", position, err)
	}
	if head.hasBody != (bodyLength > 0) {
		return decoded{}, fmt.Errorf("%w: the record at %d has a wrong length", ErrDamaged, position)
	}
	return decoded{
		head:       head,
		stored:     Stored{Record: head.Record, Position: position, Length: end},
		bodyStart:  size,
		additional: append(context[:], storedHead...),
	}, nil
}

// HeadSize returns how many bytes at the beginning of content are needed for DecodeHead. It is not valid if there is no record.
func HeadSize(content []byte) (size int64, valid bool) {
	if len(content) < FrameSize || string(content[:len(marker)]) != marker {
		return 0, false
	}
	return FrameSize + int64(binary.LittleEndian.Uint32(content[headLengthPlace:])), true
}

// DecodeHead reads the record at the beginning of content without its body, and does not check that. Position is the place of
// content in the file, and available is the size of the file from there on, because content does not need to have the body.
func (c *Codec) DecodeHead(content []byte, position, available int64) (Stored, error) {
	found, err := c.decodeHead(content, position, available)
	return found.stored, err
}

// Decode reads the record at the beginning of content. If only the body is damaged, it returns the rest and ErrBodyDamaged.
func (c *Codec) Decode(content []byte, position int64) (Stored, error) {
	found, err := c.decodeHead(content, position, int64(len(content)))
	if err != nil || !found.hasBody {
		return found.stored, err
	}
	body, err := c.cipher.Open(content[found.bodyStart:found.stored.Length], found.additional)
	if err != nil {
		return found.stored, fmt.Errorf("%w: the record at %d: %w", ErrBodyDamaged, position, err)
	}
	place := c.context(position, 0, 0)
	if len(body) == 0 || checksum(place[:placeSize], body) != found.bodyCheck {
		return found.stored, fmt.Errorf("%w: the record at %d has a wrong checksum", ErrBodyDamaged, position)
	}
	stored := found.stored
	stored.Body = body
	return stored, nil
}

// Search returns all records in content, also those after a damaged part. If only the body of a record is damaged, it comes with
// ErrBodyDamaged. For a record that this version does not know, there is only ErrNewerVersion.
func (c *Codec) Search(content []byte, position int64) iter.Seq2[Stored, error] {
	return func(yield func(Stored, error) bool) {
		for offset := 0; ; {
			next := bytes.Index(content[offset:], []byte(marker))
			if next < 0 {
				return
			}
			offset += next
			stored, err := c.Decode(content[offset:], position+int64(offset))
			switch {
			case errors.Is(err, ErrDamaged):
				offset += len(marker)
				continue
			case stored.Length == 0:
				offset += len(marker)
			default:
				offset += int(stored.Length)
			}
			if !yield(stored, err) {
				return
			}
		}
	}
}
