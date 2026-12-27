// Package storage keeps content in files: one folder per collection and one file per document.
package storage

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

const (
	folderPermissions = 0o755
	filePermissions   = 0o644
)

var (
	// ErrNotFound reports that a document does not exist.
	ErrNotFound = errors.New("document not found")
	// ErrUnreadable reports that the stored content of a document cannot be read.
	ErrUnreadable = errors.New("document is not readable")
)

// Cipher turns content into the bytes stored on disk and back.
type Cipher interface {
	Encrypt(plain []byte) ([]byte, error)
	Decrypt(stored []byte) ([]byte, error)
}

// Store reads and writes documents below one folder. Writing the same document from several goroutines at once is safe:
// readers see the content of one of the writes, never a mixture.
type Store struct {
	directory string
	cipher    Cipher
}

// New returns a Store for directory and creates the folder if it does not exist.
func New(directory string, cipher Cipher) (*Store, error) {
	if err := os.MkdirAll(directory, folderPermissions); err != nil {
		return nil, fmt.Errorf("creating database folder: %w", err)
	}
	return &Store{directory: directory, cipher: cipher}, nil
}

// Read returns the content of a document.
func (s *Store) Read(collection, id string) ([]byte, error) {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return nil, err
	}
	stored, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) || (err != nil && isFolder(path)) {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, collection, id)
	}
	if err != nil {
		return nil, fmt.Errorf("reading document: %w", err)
	}
	content, err := s.cipher.Decrypt(stored)
	if err != nil {
		return nil, fmt.Errorf("%w: %s/%s: %w", ErrUnreadable, collection, id, err)
	}
	return content, nil
}

// Write stores the content of a document and replaces what was there before.
func (s *Store) Write(collection, id string, content []byte) error {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return err
	}
	stored, err := s.cipher.Encrypt(content)
	if err != nil {
		return fmt.Errorf("encrypting document %s/%s: %w", collection, id, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), folderPermissions); err != nil {
		return fmt.Errorf("creating collection folder: %w", err)
	}
	return s.replaceFile(path, stored)
}

// replaceFile writes to a temporary file first, because renaming is the only way to replace a file in one step.
func (s *Store) replaceFile(path string, stored []byte) error {
	temporaryFolder := filepath.Join(s.directory, temporaryFolderName)
	if err := os.MkdirAll(temporaryFolder, folderPermissions); err != nil {
		return fmt.Errorf("creating temporary folder: %w", err)
	}
	temporaryPath := filepath.Join(temporaryFolder, rand.Text())
	err := os.WriteFile(temporaryPath, stored, filePermissions)
	if err == nil {
		err = os.Rename(temporaryPath, path)
	}
	if err != nil {
		return fmt.Errorf("writing document: %w", errors.Join(err, removeFile(temporaryPath)))
	}
	return nil
}

// Delete removes a document. Deleting a document that does not exist is not an error.
func (s *Store) Delete(collection, id string) error {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return err
	}
	if isFolder(path) {
		return nil
	}
	if err := removeFile(path); err != nil {
		return fmt.Errorf("deleting document: %w", err)
	}
	return nil
}

// IDs returns the names of all files in a collection in alphabetical order. A missing collection has none.
func (s *Store) IDs(collection string) ([]string, error) {
	if err := CheckCollectionName(collection); err != nil {
		return nil, err
	}
	entries, err := readFolder(filepath.Join(s.directory, collection))
	if err != nil {
		return nil, fmt.Errorf("listing collection: %w", err)
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && checkName(entry.Name()) == nil {
			ids = append(ids, entry.Name())
		}
	}
	return ids, nil
}

// Collections returns the names of all collections in alphabetical order.
func (s *Store) Collections() ([]string, error) {
	entries, err := readFolder(s.directory)
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	collections := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() && CheckCollectionName(entry.Name()) == nil {
			collections = append(collections, entry.Name())
		}
	}
	return collections, nil
}

func (s *Store) documentPath(collection, id string) (string, error) {
	if err := CheckCollectionName(collection); err != nil {
		return "", err
	}
	if err := checkName(id); err != nil {
		return "", err
	}
	return filepath.Join(s.directory, collection, id), nil
}

func readFolder(path string) ([]fs.DirEntry, error) {
	entries, err := os.ReadDir(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return entries, err
}

func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func isFolder(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}
