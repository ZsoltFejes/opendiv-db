package encryption_test

import (
	"bytes"
	"crypto/aes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
)

const secret = "a test secret"

func newCipher(t *testing.T, secret string) *encryption.AESGCM {
	t.Helper()
	cipher, err := encryption.NewAESGCM(secret)
	if err != nil {
		t.Fatalf("NewAESGCM: %v", err)
	}
	return cipher
}

func encrypt(t *testing.T, cipher *encryption.AESGCM, plain []byte) []byte {
	t.Helper()
	stored, err := cipher.Encrypt(plain)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	return stored
}

func TestAESGCMRoundTrip(t *testing.T) {
	cipher := newCipher(t, secret)
	for number := range 3000 {
		plain := fmt.Appendf(nil, `{"ID": "%06d", "Data": %d}`, number, number)
		decrypted, err := cipher.Decrypt(encrypt(t, cipher, plain))
		if err != nil {
			t.Fatalf("Decrypt of document %d: %v", number, err)
		}
		if !bytes.Equal(decrypted, plain) {
			t.Fatalf("document %d changed: got %q, want %q", number, decrypted, plain)
		}
	}
}

func TestAESGCMLargeContent(t *testing.T) {
	cipher := newCipher(t, secret)
	plain := bytes.Repeat([]byte("large document "), 3<<20/15)
	decrypted, err := cipher.Decrypt(encrypt(t, cipher, plain))
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Equal(decrypted, plain) {
		t.Fatal("large content changed")
	}
}

func TestAESGCMHidesRepeatedContent(t *testing.T) {
	cipher := newCipher(t, secret)
	plain := []byte(`{"a":1}`)
	if bytes.Equal(encrypt(t, cipher, plain), encrypt(t, cipher, plain)) {
		t.Error("encrypting the same content twice gave the same result")
	}
}

func TestAESGCMRejectsChangedContent(t *testing.T) {
	cipher := newCipher(t, secret)
	stored := encrypt(t, cipher, []byte(`{"a":1}`))
	for position := range stored {
		changed := bytes.Clone(stored)
		changed[position] ^= 1
		if _, err := cipher.Decrypt(changed); err == nil {
			t.Errorf("Decrypt accepted content with byte %d changed", position)
		}
	}
	for length := range stored {
		if _, err := cipher.Decrypt(stored[:length]); err == nil {
			t.Errorf("Decrypt accepted content cut to %d bytes", length)
		}
	}
}

func TestAESGCMRejectsWrongSecret(t *testing.T) {
	stored := encrypt(t, newCipher(t, secret), []byte(`{"a":1}`))
	if _, err := newCipher(t, "another secret").Decrypt(stored); err == nil {
		t.Error("Decrypt accepted the wrong secret")
	}
}

type sampleDatabase struct {
	EncryptionKey string `json:"encryptionKey"`
	Salt          string `json:"salt"`
	Encrypted     []struct {
		Collection string          `json:"collection"`
		ID         string          `json:"id"`
		Data       json.RawMessage `json:"data"`
		Damaged    bool            `json:"damaged"`
	} `json:"encrypted"`
}

func TestAESGCMReadsSampleDatabases(t *testing.T) {
	for _, version := range []string{"v1", "v2", "v3"} {
		t.Run(version, func(t *testing.T) {
			directory := filepath.Join("..", "..", "testdata", version)
			content, err := os.ReadFile(filepath.Join(directory, "manifest.json"))
			if err != nil {
				t.Fatal(err)
			}
			var sample sampleDatabase
			if err := json.Unmarshal(content, &sample); err != nil {
				t.Fatal(err)
			}
			cipher := newCipher(t, sample.EncryptionKey+sample.Salt)
			wrongCipher := newCipher(t, "another secret")
			for _, entry := range sample.Encrypted {
				stored, err := os.ReadFile(filepath.Join(directory, "encrypted", entry.Collection, entry.ID))
				if err != nil {
					t.Fatal(err)
				}
				decrypted, err := cipher.Decrypt(stored)
				if err != nil {
					t.Errorf("%s/%s (damaged: %t): %v", entry.Collection, entry.ID, entry.Damaged, err)
					continue
				}
				var document struct{ Data json.RawMessage }
				if err := json.Unmarshal(decrypted, &document); err != nil {
					t.Errorf("%s/%s: %v", entry.Collection, entry.ID, err)
					continue
				}
				if got, want := compact(t, document.Data), compact(t, entry.Data); got != want {
					t.Errorf("%s/%s: got %s, want %s", entry.Collection, entry.ID, got, want)
				}
				if _, err := wrongCipher.Decrypt(stored); err == nil {
					t.Errorf("%s/%s: Decrypt accepted the wrong secret", entry.Collection, entry.ID)
				}
			}
		})
	}
}

func compact(t *testing.T, content []byte) string {
	t.Helper()
	var buffer bytes.Buffer
	if err := json.Compact(&buffer, content); err != nil {
		t.Fatal(err)
	}
	return buffer.String()
}

// encryptOldFormat repeats the algorithm of the versions before v3.
func encryptOldFormat(t *testing.T, plain []byte) (stored []byte, complete []byte) {
	t.Helper()
	key := sha256.Sum256([]byte(secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		t.Fatal(err)
	}
	padded := make([]byte, (len(plain)+aes.BlockSize-1)/aes.BlockSize*aes.BlockSize)
	copy(padded, plain)
	complete = make([]byte, len(padded))
	for offset := 0; offset < len(padded); offset += aes.BlockSize {
		block.Encrypt(complete[offset:], padded[offset:])
	}
	return bytes.Trim(complete, "\x00"), complete
}

func TestAESGCMRestoresZerosAtBothEnds(t *testing.T) {
	cipher := newCipher(t, secret)
	for number := range 2_000_000 {
		plain := fmt.Appendf(nil, `{"a":%d,"text":"some content","b":%d}`, number, number)
		stored, complete := encryptOldFormat(t, plain)
		if complete[0] != 0 || complete[len(complete)-1] != 0 {
			continue
		}
		decrypted, err := cipher.Decrypt(stored)
		if err != nil {
			t.Fatalf("Decrypt: %v", err)
		}
		if !bytes.Equal(decrypted, plain) {
			t.Fatalf("got %q, want %q", decrypted, plain)
		}
		return
	}
	t.Fatal("found no document with zeros at both ends")
}

func TestNoneKeepsContent(t *testing.T) {
	plain := []byte(`{"a":1}`)
	stored, err := encryption.None{}.Encrypt(plain)
	if err != nil {
		t.Fatalf("Encrypt: %v", err)
	}
	decrypted, err := encryption.None{}.Decrypt(stored)
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	if !bytes.Equal(stored, plain) || !bytes.Equal(decrypted, plain) {
		t.Errorf("stored %q and decrypted %q, want %q", stored, decrypted, plain)
	}
}
