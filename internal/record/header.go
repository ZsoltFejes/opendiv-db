// Package record has the format of the files: a header, and records with checksums, encrypted or not.
package record

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// HeaderSize is the size of the header of each file.
	HeaderSize = 88
	// formatVersion is part of the header. Later versions must keep the place of the first 8 bytes and of the checksum, so that
	// this one can tell a newer file from a damaged one.
	formatVersion = 4

	magic            = "ODIVDB"
	kindPlace        = 6
	versionPlace     = 7
	numberPlace      = 8
	saltPlace        = 16
	collectionPlace  = 48
	encryptedPlace   = 64
	keyCheckPlace    = 68
	nameCheckPlace   = 76
	headerCheckPlace = 84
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
	// ForFile returns the cipher of a file, and a value whose first half shows whether the key of the database is right, and whose second
	// half shows whether the name of the collection is. Context has the salt of the file and the ID of its collection.
	ForFile(context []byte) (cipher Cipher, check [16]byte, err error)
}

// FileKind says what a file is for.
type FileKind byte

// The kinds of files.
const (
	DataFile FileKind = 'D'
	Journal  FileKind = 'J'
)

// CollectionID is random, and all files of a collection have the same. So nobody takes a file of another collection for one of this. If the
// folder of a collection is copied, the copy has the same ID, so the files of the two are not told apart.
type CollectionID [16]byte

// NewCollectionID returns the ID of a new collection.
func NewCollectionID() CollectionID {
	var id CollectionID
	// It never returns an error.
	_, _ = rand.Read(id[:])
	return id
}

// Header is the beginning of a file.
type Header struct {
	Kind   FileKind
	Number uint64
	// Salt is random and makes the encryption key of each file another one.
	Salt       [32]byte
	Collection CollectionID
	// HasOtherName says that the file was written for a collection with another name, so its records cannot be read. Only DecodeHeader sets it.
	HasOtherName bool
}

// NewHeader returns the header of a new file.
func NewHeader(kind FileKind, number uint64, collection CollectionID) Header {
	header := Header{Kind: kind, Number: number, Collection: collection}
	// It never returns an error.
	_, _ = rand.Read(header.Salt[:])
	return header
}

// cipher returns the cipher of the file, and the value by which its key can be recognised. The key depends on the collection too, so nobody
// can change that in an encrypted file.
func (h Header) cipher(keys Keys) (cipher Cipher, check [16]byte, err error) {
	return keys.ForFile(append(h.Salt[:], h.Collection[:]...))
}

// Encode returns the HeaderSize bytes of the header.
func (h Header) Encode(keys Keys) ([]byte, error) {
	cipher, check, err := h.cipher(keys)
	if err != nil {
		return nil, fmt.Errorf("creating header of file %d: %w", h.Number, err)
	}
	encoded := make([]byte, HeaderSize)
	copy(encoded, magic)
	encoded[kindPlace], encoded[versionPlace] = byte(h.Kind), formatVersion
	binary.LittleEndian.PutUint64(encoded[numberPlace:], h.Number)
	copy(encoded[saltPlace:], h.Salt[:])
	copy(encoded[collectionPlace:], h.Collection[:])
	if cipher.Overhead() > 0 {
		encoded[encryptedPlace] = 1
	}
	copy(encoded[keyCheckPlace:], check[:])
	binary.LittleEndian.PutUint32(encoded[headerCheckPlace:], crc32.Checksum(encoded[:headerCheckPlace], checksums))
	return encoded, nil
}

// CollectionOf returns the ID in the header at the beginning of content. It needs no key, because the ID is not encrypted. It returns
// ErrDamaged or ErrNewerVersion if the header cannot be read.
func CollectionOf(content []byte) (CollectionID, error) {
	if err := checkHeader(content); err != nil {
		return CollectionID{}, err
	}
	return CollectionID(content[collectionPlace:encryptedPlace]), nil
}

// checkHeader returns an error if content does not begin with a complete header of this version.
func checkHeader(content []byte) error {
	if len(content) < HeaderSize {
		return fmt.Errorf("%w: it has no complete header", ErrDamaged)
	}
	sum := binary.LittleEndian.Uint32(content[headerCheckPlace:])
	if string(content[:len(magic)]) != magic || crc32.Checksum(content[:headerCheckPlace], checksums) != sum {
		return fmt.Errorf("%w: its header is wrong", ErrDamaged)
	}
	if version := content[versionPlace]; version != formatVersion {
		return fmt.Errorf("%w: it has format %d, and this version reads format %d", ErrNewerVersion, version, formatVersion)
	}
	return nil
}

// DecodeHeader reads the header at the beginning of content. It returns ErrDamaged, ErrNewerVersion or ErrWrongKey if the file
// cannot be used. The header of a file of another collection is no error, so that the caller can say whose it is.
func DecodeHeader(content []byte, keys Keys) (Header, error) {
	if err := checkHeader(content); err != nil {
		return Header{}, err
	}
	header := Header{Kind: FileKind(content[kindPlace]), Number: binary.LittleEndian.Uint64(content[numberPlace:])}
	copy(header.Salt[:], content[saltPlace:])
	copy(header.Collection[:], content[collectionPlace:])
	cipher, check, err := header.cipher(keys)
	if err != nil {
		return Header{}, fmt.Errorf("reading header of file %d: %w", header.Number, err)
	}
	if isEncrypted := content[encryptedPlace] == 1; isEncrypted != (cipher.Overhead() > 0) || !bytes.Equal(check[:8], content[keyCheckPlace:nameCheckPlace]) {
		return Header{}, ErrWrongKey
	}
	header.HasOtherName = !bytes.Equal(check[8:], content[nameCheckPlace:headerCheckPlace])
	return header, nil
}
