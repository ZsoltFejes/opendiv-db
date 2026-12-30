// Package encryption encrypts the records of files, with a key of its own for each file.
package encryption

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

const (
	// shortestKey is the length of crypto/rand.Text, which nobody can guess.
	shortestKey = 26
	keySize     = 32
	checkSize   = 16

	// Each purpose has its own key, so that none of them says anything about the others.
	databasePurpose = "opendiv-db 4 database"
	filePurpose     = "opendiv-db 4 file"
	checkPurpose    = "opendiv-db 4 check"
)

var errChanged = errors.New("the content was changed")

// Keys derives a key for each file, so that no key is used for so many records that random nonces could repeat.
type Keys struct {
	main []byte
}

// NewKeys returns the keys of a database.
func NewKeys(encryptionKey, salt string) (*Keys, error) {
	if len(encryptionKey) < shortestKey {
		return nil, fmt.Errorf("the encryption key has %d characters and needs at least %d", len(encryptionKey), shortestKey)
	}
	main, err := hkdf.Key(sha256.New, []byte(encryptionKey), []byte(salt), databasePurpose, keySize)
	if err != nil {
		return nil, fmt.Errorf("deriving the key of the database: %w", err)
	}
	return &Keys{main: main}, nil
}

// ForFile returns the encryption of a file, and a value by which its key can be recognised. The value says nothing about the key. Context
// has the salt of the file and the ID of its collection, so another ID leads to another key.
func (k *Keys) ForFile(context []byte) (fileCipher record.Cipher, check [checkSize]byte, err error) {
	key, keyErr := hkdf.Key(sha256.New, k.main, context, filePurpose, keySize)
	derivedCheck, checkErr := hkdf.Key(sha256.New, k.main, context, checkPurpose, checkSize)
	if err := errors.Join(keyErr, checkErr); err != nil {
		return nil, check, fmt.Errorf("deriving the key of a file: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, check, fmt.Errorf("creating AES cipher: %w", err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, check, fmt.Errorf("creating GCM: %w", err)
	}
	return sealer{aead}, [checkSize]byte(derivedCheck), nil
}

// sealer encrypts with AES-256-GCM. The random nonce is in front of the encrypted content.
type sealer struct {
	aead cipher.AEAD
}

func (s sealer) Seal(target, plain, additional []byte) []byte {
	return s.aead.Seal(target, nil, plain, additional)
}

func (s sealer) Open(sealed, additional []byte) ([]byte, error) {
	plain, err := s.aead.Open(nil, nil, sealed, additional)
	if err != nil {
		return nil, errChanged
	}
	return plain, nil
}

func (s sealer) Overhead() int { return s.aead.Overhead() }
