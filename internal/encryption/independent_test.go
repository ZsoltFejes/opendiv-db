package encryption_test

import (
	"crypto/aes"
	"crypto/cipher"
	"testing"
)

// openWith opens sealed content without the package: a nonce of 12 bytes, the encrypted content and a tag of 16 bytes.
func openWith(t *testing.T, key, sealed, additional []byte) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		t.Fatal(err)
	}
	plain, err := aead.Open(nil, sealed[:12], sealed[12:], additional)
	if err != nil {
		t.Fatal(err)
	}
	return plain
}
