package encryption_test

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

const testKey = "only for tests, 26 characters"

func forFile(t *testing.T, key, salt string, fileSalt []byte) (record.Cipher, [16]byte) {
	t.Helper()
	keys, err := encryption.NewKeys(key, salt)
	if err != nil {
		t.Fatal(err)
	}
	cipher, check, err := keys.ForFile(fileSalt)
	if err != nil {
		t.Fatal(err)
	}
	return cipher, check
}

func TestSealAndOpen(t *testing.T) {
	fileSalt := []byte("salt of the file")
	cipher, _ := forFile(t, testKey, "salt", fileSalt)
	plain, additional := []byte("some content"), []byte("place")
	sealed := cipher.Seal([]byte("before"), plain, additional)
	sealed, found := bytes.CutPrefix(sealed, []byte("before"))
	if !found || len(sealed) != len(plain)+cipher.Overhead() {
		t.Fatalf("Seal returned %x", sealed)
	}
	if bytes.Contains(sealed, plain) {
		t.Error("the content is not encrypted")
	}
	if again := cipher.Seal(nil, plain, additional); bytes.Equal(again, sealed) {
		t.Error("the same content is encrypted to the same bytes")
	}
	if opened, err := cipher.Open(sealed, additional); err != nil || !bytes.Equal(opened, plain) {
		t.Errorf("Open returned %q, %v", opened, err)
	}

	otherKey, _ := forFile(t, testKey+"!", "salt", fileSalt)
	otherSalt, _ := forFile(t, testKey, "Salt", fileSalt)
	otherFile, _ := forFile(t, testKey, "salt", []byte("salt of another"))
	for name, open := range map[string]func() ([]byte, error){
		"another key":    func() ([]byte, error) { return otherKey.Open(sealed, additional) },
		"another salt":   func() ([]byte, error) { return otherSalt.Open(sealed, additional) },
		"another file":   func() ([]byte, error) { return otherFile.Open(sealed, additional) },
		"another place":  func() ([]byte, error) { return cipher.Open(sealed, []byte("Place")) },
		"too short":      func() ([]byte, error) { return cipher.Open(sealed[:10], additional) },
		"nothing at all": func() ([]byte, error) { return cipher.Open(nil, additional) },
	} {
		if opened, err := open(); err == nil {
			t.Errorf("%s: Open returned %q", name, opened)
		}
	}
	for place := range sealed {
		sealed[place] ^= 1
		if opened, err := cipher.Open(sealed, additional); err == nil {
			t.Errorf("with byte %d changed, Open returned %q", place, opened)
		}
		sealed[place] ^= 1
	}
}

// Another program calculated these keys, following RFC 5869. If this fails, existing databases can no longer be read.
func TestKeysStayTheSame(t *testing.T) {
	fileSalt := make([]byte, 32)
	for place := range fileSalt {
		fileSalt[place] = byte(place)
	}
	cipher, check := forFile(t, testKey, "salt", fileSalt)
	if got := hex.EncodeToString(check[:]); got != "e7584ea42357e393bea61e69383c8904" {
		t.Errorf("the check of the key is %s", got)
	}
	fileKey, err := hex.DecodeString("b9ede4923ffcd32907533359e1bfef51be70ab9fff41e8246d283fbe90c8fb38")
	if err != nil {
		t.Fatal(err)
	}
	if plain := openWith(t, fileKey, cipher.Seal(nil, []byte("content"), []byte("place")), []byte("place")); string(plain) != "content" {
		t.Errorf("the content was %q", plain)
	}
}

func TestNewKeysRefuses(t *testing.T) {
	for name, test := range map[string]struct{ key, salt string }{
		"short key":          {testKey[:25], "salt"},
		"salt without a key": {"", "salt"},
		"nothing":            {"", ""},
	} {
		if _, err := encryption.NewKeys(test.key, test.salt); err == nil {
			t.Errorf("%s: NewKeys returned no error", name)
		}
	}
	if _, err := encryption.NewKeys(testKey[:26], ""); err != nil {
		t.Errorf("a key of 26 characters without a salt: %v", err)
	}
}

func TestPlainKeepsContent(t *testing.T) {
	cipher, check, err := encryption.Plain{}.ForFile([]byte("salt"))
	if err != nil || check != [16]byte{} || cipher.Overhead() != 0 {
		t.Fatalf("ForFile returned %v, %x, %v", cipher, check, err)
	}
	sealed := cipher.Seal([]byte("before "), []byte("content"), nil)
	if string(sealed) != "before content" {
		t.Errorf("Seal returned %q", sealed)
	}
	if opened, err := cipher.Open([]byte("content"), nil); err != nil || string(opened) != "content" {
		t.Errorf("Open returned %q, %v", opened, err)
	}
}
