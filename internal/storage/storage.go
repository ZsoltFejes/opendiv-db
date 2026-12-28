// Package storage keeps content in files: one folder per collection and one file per document.
package storage

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"syscall"
	"time"
)

const (
	folderPermissions = 0o755
	filePermissions   = 0o644
	// unfinishedWriteAge is the age from which a temporary file is seen as left behind. A younger one can belong to a
	// program that is still running, for example while its next version starts.
	unfinishedWriteAge = time.Hour
)

var (
	// ErrNotFound reports that a document does not exist.
	ErrNotFound = errors.New("document not found")
	// ErrUnreadable reports that the stored content of a document cannot be read.
	ErrUnreadable = errors.New("document is not readable")
	// ErrEmpty comes with ErrUnreadable if the file has nothing in it, or only zero bytes. A power failure can leave such
	// files behind.
	ErrEmpty = errors.New("the file is empty")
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
	// flush makes sure that the content of a file is on the drive, or does nothing.
	flush func(file *os.File) error
}

// New returns a Store for directory and creates the folder if it does not exist. It also removes what interrupted writes
// left behind. With flushWrites, a document is on the drive before it replaces the old one, so that a power failure
// cannot damage it.
func New(directory string, cipher Cipher, flushWrites bool) (*Store, error) {
	// A relative path would lead to another folder after the program changes its working directory.
	absolute, err := filepath.Abs(directory)
	if err != nil {
		return nil, fmt.Errorf("finding database folder: %w", err)
	}
	if err := os.MkdirAll(absolute, folderPermissions); err != nil {
		return nil, fmt.Errorf("creating database folder: %w", err)
	}
	if err := checkPermissions(absolute); err != nil {
		return nil, err
	}
	store := &Store{
		directory: absolute,
		cipher:    cipher,
		flush:     func(*os.File) error { return nil },
	}
	if flushWrites {
		store.flush = (*os.File).Sync
	}
	if err := store.removeUnfinishedWrites(); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) removeUnfinishedWrites() error {
	collections, err := s.Collections()
	if err != nil {
		return err
	}
	for _, collection := range collections {
		temporaryFolder := filepath.Join(s.directory, collection, temporaryFolderName)
		// Files that cannot be listed or removed only take up space, which is no reason to refuse the database.
		entries, _ := os.ReadDir(temporaryFolder)
		for _, entry := range entries {
			if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) > unfinishedWriteAge {
				_ = os.Remove(filepath.Join(temporaryFolder, entry.Name()))
			}
		}
	}
	return nil
}

// Read returns the content of a document.
func (s *Store) Read(collection, id string) ([]byte, error) {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return nil, err
	}
	stored, err := readFile(path)
	if isMissing(err) {
		return nil, fmt.Errorf("%w: %s/%s", ErrNotFound, collection, id)
	}
	if err != nil {
		return nil, describe("reading document", collection+"/"+id, err)
	}
	if len(bytes.Trim(stored, "\x00")) == 0 {
		return nil, fmt.Errorf("%w: %s/%s: %w", ErrUnreadable, collection, id, ErrEmpty)
	}
	content, err := s.cipher.Decrypt(stored)
	if err != nil {
		return nil, fmt.Errorf("%w: %s/%s: %w", ErrUnreadable, collection, id, err)
	}
	return content, nil
}

// readFile treats everything that is not a file with content as missing. Reading a named pipe would wait forever.
func readFile(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fs.ErrNotExist
	}
	return os.ReadFile(path)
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
	if err := s.replaceFile(path, stored); err != nil {
		return describe("writing document", collection+"/"+id, err)
	}
	return nil
}

// replaceFile writes to a temporary file first, because renaming is the only way to replace a file in one step. The
// temporary file is inside the collection, because renaming does not work across volumes and a collection can be a link
// to another one.
func (s *Store) replaceFile(path string, stored []byte) error {
	temporaryFolder := filepath.Join(filepath.Dir(path), temporaryFolderName)
	if err := os.MkdirAll(temporaryFolder, folderPermissions); err != nil {
		return err
	}
	temporaryPath := filepath.Join(temporaryFolder, rand.Text())
	err := createFile(temporaryPath, stored, s.flush)
	if err == nil {
		err = os.Rename(temporaryPath, path)
	}
	if err != nil {
		return errors.Join(err, removeFile(temporaryPath))
	}
	return nil
}

func createFile(path string, stored []byte, flush func(file *os.File) error) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, filePermissions)
	if err != nil {
		return err
	}
	_, err = file.Write(stored)
	if err == nil {
		err = flush(file)
	}
	return errors.Join(err, file.Close())
}

// Delete removes a document. Deleting a document that does not exist is not an error.
func (s *Store) Delete(collection, id string) error {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return err
	}
	if info, err := os.Stat(path); err == nil && !info.Mode().IsRegular() {
		return nil // This is not a document, so the document does not exist.
	}
	if err := removeFile(path); err != nil {
		return describe("deleting document", collection+"/"+id, err)
	}
	return nil
}

// SameFile reports whether two documents of a collection have the same file.
func (s *Store) SameFile(collection, firstID, secondID string) bool {
	first, firstErr := s.stat(collection, firstID)
	second, secondErr := s.stat(collection, secondID)
	return firstErr == nil && secondErr == nil && os.SameFile(first, second)
}

// HasNoFile reports whether something that is not a file is in the place of a document.
func (s *Store) HasNoFile(collection, id string) bool {
	info, err := s.stat(collection, id)
	return err == nil && !info.Mode().IsRegular()
}

// CheckFree returns nil if there is nothing in the place of a document, and ErrUnreadable if there is anything, also things
// for which Read returns ErrNotFound: a folder, for example, or a link that leads nowhere. If the folder of the database is
// missing, it returns another error, because then nobody knows which documents there are.
func (s *Store) CheckFree(collection, id string) error {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return err
	}
	if _, err := os.Stat(s.directory); err != nil {
		return fmt.Errorf("finding database folder: %w", err)
	}
	_, err = os.Lstat(path)
	switch {
	case isMissing(err):
		return nil
	case err != nil:
		return describe("finding document", collection+"/"+id, err)
	}
	return fmt.Errorf("%w: %s/%s: something else is in the place of its file", ErrUnreadable, collection, id)
}

// HasNoFolder reports whether something that is not a folder is in the place of a collection.
func (s *Store) HasNoFolder(collection string) bool {
	info, err := os.Stat(filepath.Join(s.directory, collection))
	return err == nil && !info.IsDir()
}

func (s *Store) stat(collection, id string) (fs.FileInfo, error) {
	path, err := s.documentPath(collection, id)
	if err != nil {
		return nil, err
	}
	return os.Stat(path)
}

// IDs returns the names of all files in a collection in alphabetical order. A missing collection has none.
func (s *Store) IDs(collection string) ([]string, error) {
	if err := CheckCollection(collection); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(s.directory, collection))
	if err != nil && !isMissing(err) {
		return nil, describe("listing collection", collection, err)
	}
	ids := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && checkID(entry.Name()) == nil {
			ids = append(ids, entry.Name())
		}
	}
	return ids, nil
}

// Collections returns the names of all collections in alphabetical order, including links to folders.
func (s *Store) Collections() ([]string, error) {
	entries, err := os.ReadDir(s.directory)
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	collections := make([]string, 0, len(entries))
	for _, entry := range entries {
		if isFolder(filepath.Join(s.directory, entry.Name())) && CheckCollection(entry.Name()) == nil {
			collections = append(collections, entry.Name())
		}
	}
	return collections, nil
}

// Folder is a collection in the folder of the database. Err says why it cannot be used, or is nil.
type Folder struct {
	Name string
	Err  error
}

// Folders returns all collections in alphabetical order. Unlike Collections, it includes links that lead nowhere, and it looks
// whether the folders can be read.
func (s *Store) Folders() ([]Folder, error) {
	entries, err := os.ReadDir(s.directory)
	if err != nil {
		return nil, fmt.Errorf("listing collections: %w", err)
	}
	folders := make([]Folder, 0, len(entries))
	for _, entry := range entries {
		if entry.Type().IsRegular() || CheckCollection(entry.Name()) != nil {
			continue
		}
		path := filepath.Join(s.directory, entry.Name())
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			continue
		}
		folders = append(folders, Folder{Name: entry.Name(), Err: tryListing(path)})
	}
	return folders, nil
}

// TryCollection returns nil if there is a folder with exactly the name of the collection that can be read, and ErrNotFound if
// there is none.
func (s *Store) TryCollection(collection string) error {
	name, err := s.FolderName(collection)
	if err != nil {
		return err
	}
	path := filepath.Join(s.directory, collection)
	_, missing := os.Lstat(path) // Not Stat, because a link that leads nowhere is not missing.
	info, err := os.Stat(path)
	if name != collection || isMissing(missing) || err == nil && !info.IsDir() {
		return fmt.Errorf("%w: collection %s", ErrNotFound, collection)
	}
	return tryListing(path)
}

func tryListing(path string) error {
	folder, err := os.Open(path)
	if err != nil {
		return err
	}
	_, err = folder.Readdirnames(1)
	if errors.Is(err, io.EOF) {
		err = nil // The folder is empty.
	}
	return errors.Join(err, folder.Close())
}

// FolderName returns the name that the folder of a collection has on the disk, which can differ from collection on disks that
// ignore letter case or how Unicode builds the letters. A missing folder would be called like the collection.
func (s *Store) FolderName(collection string) (string, error) {
	if err := CheckCollection(collection); err != nil {
		return "", err
	}
	// Lstat and not Stat, because a link to the folder of another collection is a folder of its own.
	folder, err := os.Lstat(filepath.Join(s.directory, collection))
	if isMissing(err) {
		return collection, nil
	}
	if err != nil {
		return "", describe("finding collection", collection, err)
	}
	entries, err := os.ReadDir(s.directory)
	if err != nil {
		return "", fmt.Errorf("listing collections: %w", err)
	}
	if slices.ContainsFunc(entries, func(entry fs.DirEntry) bool { return entry.Name() == collection }) {
		return collection, nil
	}
	for _, entry := range entries {
		if info, err := entry.Info(); err == nil && os.SameFile(folder, info) {
			return entry.Name(), nil
		}
	}
	return collection, nil
}

func (s *Store) documentPath(collection, id string) (string, error) {
	if err := CheckCollection(collection); err != nil {
		return "", err
	}
	if err := checkID(id); err != nil {
		return "", err
	}
	return filepath.Join(s.directory, collection, id), nil
}

// describe adds to an error of the file system what was done and to which document or collection.
func describe(action, name string, err error) error {
	if refusesName(err) {
		return fmt.Errorf("%w: %q: %w", ErrInvalidName, name, err)
	}
	return fmt.Errorf("%s %s: %w", action, name, err)
}

// refusesName reports whether err says that the disk cannot have a file with this name: it is too long, not valid UTF-8, or
// has a character that the disk does not allow.
func refusesName(err error) bool {
	const windowsInvalidName = syscall.Errno(123)
	switch {
	case errors.Is(err, syscall.ENAMETOOLONG), errors.Is(err, syscall.EILSEQ):
		return true
	case runtime.GOOS == "windows":
		return errors.Is(err, windowsInvalidName)
	case !errors.Is(err, syscall.EINVAL):
		return false
	}
	// Other operations return EINVAL for other reasons. A document gets its name when its temporary file is renamed.
	var renaming *os.LinkError
	var creating *os.PathError
	return errors.As(err, &renaming) || errors.As(err, &creating) && creating.Op == "mkdir"
}

func removeFile(path string) error {
	if err := os.Remove(path); err != nil && !isMissing(err) {
		return err
	}
	return nil
}

// isMissing also recognises a path that leads through a file, because that file is not a collection.
func isMissing(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

func isFolder(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}
