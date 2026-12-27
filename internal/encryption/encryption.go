// Package encryption turns document content into the bytes stored on disk and back.
package encryption

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"errors"
	"fmt"
)

// header marks content encrypted with AES-GCM. The last byte is the version of the format.
const header = "ODIVDB\x00\x01"

var errUnreadable = errors.New("wrong key or damaged content")

// None stores content without encrypting it.
type None struct{}

// Encrypt returns plain unchanged.
func (None) Encrypt(plain []byte) ([]byte, error) { return plain, nil }

// Decrypt returns stored unchanged.
func (None) Decrypt(stored []byte) ([]byte, error) { return stored, nil }

// AESGCM encrypts content with AES-256-GCM, which also detects a wrong key and changed content.
type AESGCM struct {
	aead      cipher.AEAD
	oldFormat oldFormat
}

// NewAESGCM returns an AESGCM whose key is the SHA-256 hash of secret.
func NewAESGCM(secret string) (*AESGCM, error) {
	key := sha256.Sum256([]byte(secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, fmt.Errorf("creating AES cipher: %w", err)
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("creating GCM: %w", err)
	}
	return &AESGCM{aead: aead, oldFormat: oldFormat{block: block}}, nil
}

// Encrypt returns the header followed by a random nonce and the encrypted content.
func (a *AESGCM) Encrypt(plain []byte) ([]byte, error) {
	stored := make([]byte, 0, len(header)+len(plain)+a.aead.Overhead())
	return a.aead.Seal(append(stored, header...), nil, plain, nil), nil
}

// Decrypt reverses Encrypt. It also reads content written by versions before v3, which has no header.
func (a *AESGCM) Decrypt(stored []byte) ([]byte, error) {
	encrypted, found := bytes.CutPrefix(stored, []byte(header))
	if !found {
		return a.oldFormat.decrypt(stored)
	}
	plain, err := a.aead.Open(nil, nil, encrypted, nil)
	if err != nil {
		return nil, errUnreadable
	}
	return plain, nil
}
