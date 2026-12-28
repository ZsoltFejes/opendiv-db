//go:build unix

package storage_test

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

func TestNamedPipeIsNoDocument(t *testing.T) {
	directory := t.TempDir()
	store := newStore(t, directory, encryption.None{})
	pipe := filepath.Join(directory, "Fruits", "pipe")
	if err := errors.Join(os.Mkdir(filepath.Dir(pipe), 0o755), syscall.Mkfifo(pipe, 0o644)); err != nil {
		t.Skip(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := store.Read("Fruits", "pipe")
		result <- err
	}()
	select {
	case err := <-result:
		if !errors.Is(err, storage.ErrNotFound) {
			t.Errorf("Read returned %v, want ErrNotFound", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Read waits for the pipe")
	}
	if err := store.CheckFree("Fruits", "pipe"); !errors.Is(err, storage.ErrUnreadable) {
		t.Errorf("CheckFree returned %v, want ErrUnreadable", err)
	}
}
