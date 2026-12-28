package opendivdb

import (
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

// callingCipher does not encrypt. It calls decrypting while a document is read.
type callingCipher struct {
	decrypting func()
}

func (c callingCipher) Encrypt(content []byte) ([]byte, error) { return content, nil }

func (c callingCipher) Decrypt(stored []byte) ([]byte, error) {
	c.decrypting()
	return stored, nil
}

// Windows refuses to replace or delete a file while it is read, so a write has to wait.
func TestReadingForBackupHoldsTheLock(t *testing.T) {
	var documents *repository
	reads, unlocked := 0, 0
	store, err := storage.New(t.TempDir(), callingCipher{decrypting: func() {
		reads++
		if lock := documents.lockFor(documentKey("Fruits", "apple")); lock.TryLock() {
			lock.Unlock()
			unlocked++
		}
	}}, false)
	if err != nil {
		t.Fatal(err)
	}
	documents = newRepository(store, 1, time.Minute, func(string) error { return nil })
	if _, err := documents.write("Fruits", "apple", []byte("1")); err != nil {
		t.Fatal(err)
	}
	collection := &Collection{name: "Fruits", repository: documents}
	if _, err := collection.Stored("apple"); err != nil {
		t.Errorf("Stored: %v", err)
	}
	for document, err := range collection.All() {
		if err != nil {
			t.Errorf("All: %v", err)
		}
		if lock := documents.lockFor(documentKey("Fruits", document.ID)); !lock.TryLock() {
			t.Error("All holds the lock while the program works with the document")
		} else {
			lock.Unlock()
		}
	}
	if reads != 2 || unlocked != 0 {
		t.Errorf("%d of %d reads were without the lock, want 0 of 2", unlocked, reads)
	}
}
