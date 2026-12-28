// Package record has the format of the files: a header, and records with checksums, encrypted or not.
package record

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// HeaderSize is the size of the header of each file.
	HeaderSize = 72
	// formatVersion is part of the header. Later versions must keep the place of the first 8 bytes and of the checksum, so that
	// this one can tell a newer file from a damaged one.
	formatVersion = 4

	magic            = "ODIVDB"
	kindPlace        = 6
	versionPlace     = 7
	numberPlace      = 8
	saltPlace        = 16
	encryptedPlace   = 48
	keyCheckPlace    = 52
	headerCheckPlace = 68
)

var (
	// ErrDamaged reports content that is not what was written.
	ErrDamaged = errors.New("the file is damaged")
	// ErrBodyDamaged reports a record whose head is right, so that it is known what is damaged.
	ErrBodyDamaged = errors.New("the content of the record is damaged")
	// ErrNewerVersion reports a file that a newer version of the library wrote. It is not damaged.
	ErrNewerVersion = errors.New("the file was written by a newer version of the library")
	// ErrWrongKey reports a file that is encrypted with another key, or encrypted although there is no key, or not encrypted
	// although there is one.
	ErrWrongKey = errors.New("the file has another encryption key")
)

var checksums = crc32.MakeTable(crc32.Castagnoli)

// Cipher encrypts the content of one file.
type Cipher interface {
	// Seal appends the encrypted content to target. Additional is not encrypted, but Open needs the same.
	Seal(target, plain, additional []byte) []byte
	// Open returns the content in its own memory, or an error if anything was changed.
	Open(sealed, additional []byte) ([]byte, error)
	// Overhead is how many bytes longer the encrypted content is. It is 0 if nothing is encrypted.
	Overhead() int
}

// Keys has the encryption of all files of a database.
type Keys interface {
	// ForFile returns the cipher of the file with this salt, and a value by which its key can be recognised.
	ForFile(salt []byte) (cipher Cipher, check [16]byte, err error)
}

// FileKind says what a file is for.
type FileKind byte

// The kinds of files.
const (
	DataFile FileKind = 'D'
	Journal  FileKind = 'J'
)

// Header is the beginning of a file.
type Header struct {
	Kind   FileKind
	Number uint64
	// Salt is random and makes the encryption key of each file another one.
	Salt [32]byte
}

// NewHeader returns the header of a new file.
func NewHeader(kind FileKind, number uint64) Header {
	header := Header{Kind: kind, Number: number}
	// It never returns an error.
	_, _ = rand.Read(header.Salt[:])
	return header
}

// Encode returns the HeaderSize bytes of the header.
func (h Header) Encode(keys Keys) ([]byte, error) {
	cipher, check, err := keys.ForFile(h.Salt[:])
	if err != nil {
		return nil, fmt.Errorf("creating header of file %d: %w", h.Number, err)
	}
	encoded := make([]byte, HeaderSize)
	copy(encoded, magic)
	encoded[kindPlace], encoded[versionPlace] = byte(h.Kind), formatVersion
	binary.LittleEndian.PutUint64(encoded[numberPlace:], h.Number)
	copy(encoded[saltPlace:], h.Salt[:])
	if cipher.Overhead() > 0 {
		encoded[encryptedPlace] = 1
	}
	copy(encoded[keyCheckPlace:], check[:])
	binary.LittleEndian.PutUint32(encoded[headerCheckPlace:], crc32.Checksum(encoded[:headerCheckPlace], checksums))
	return encoded, nil
}

// DecodeHeader reads the header at the beginning of content. It returns ErrDamaged, ErrNewerVersion or ErrWrongKey if the file
// cannot be used.
func DecodeHeader(content []byte, keys Keys) (Header, error) {
	if len(content) < HeaderSize {
		return Header{}, fmt.Errorf("%w: it has no complete header", ErrDamaged)
	}
	content = content[:HeaderSize]
	sum := binary.LittleEndian.Uint32(content[headerCheckPlace:])
	if string(content[:len(magic)]) != magic || crc32.Checksum(content[:headerCheckPlace], checksums) != sum {
		return Header{}, fmt.Errorf("%w: its header is wrong", ErrDamaged)
	}
	if version := content[versionPlace]; version != formatVersion {
		return Header{}, fmt.Errorf("%w: it has format %d, and this version reads format %d", ErrNewerVersion, version, formatVersion)
	}
	header := Header{Kind: FileKind(content[kindPlace]), Number: binary.LittleEndian.Uint64(content[numberPlace:])}
	copy(header.Salt[:], content[saltPlace:])
	cipher, check, err := keys.ForFile(header.Salt[:])
	if err != nil {
		return Header{}, fmt.Errorf("reading header of file %d: %w", header.Number, err)
	}
	if isEncrypted := content[encryptedPlace] == 1; isEncrypted != (cipher.Overhead() > 0) || check != [16]byte(content[keyCheckPlace:]) {
		return Header{}, ErrWrongKey
	}
	return header, nil
}
