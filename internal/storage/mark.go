package storage

import (
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// The mark of a collection is the file .opendivdb/mark/id in its folder. It needs a folder of its own, because New removes
// old files that are directly inside .opendivdb.
const (
	markFolderName = "mark"
	markFileName   = "id"
)

// Mark returns the mark in the folder of a collection. It is empty if there is none, also if the folder is missing.
func (s *Store) Mark(collection string) (string, error) {
	if err := CheckCollection(collection); err != nil {
		return "", err
	}
	mark, err := readFile(filepath.Join(s.directory, collection, temporaryFolderName, markFolderName, markFileName))
	if err != nil && !isMissing(err) {
		return "", describe("reading mark of collection", collection, err)
	}
	return string(mark), nil
}

// SetMark puts a mark into the folder of a collection. The folder must exist, because the purpose of the mark is to recognise
// it. The mark is on the drive when SetMark returns.
func (s *Store) SetMark(collection, mark string) error {
	if err := CheckCollection(collection); err != nil {
		return err
	}
	if err := s.writeMark(filepath.Join(s.directory, collection), mark); err != nil {
		return describe("marking collection", collection, err)
	}
	return nil
}

func (s *Store) writeMark(collectionFolder, mark string) error {
	libraryFolder := filepath.Join(collectionFolder, temporaryFolderName)
	markFolder := filepath.Join(libraryFolder, markFolderName)
	for _, folder := range []string{libraryFolder, markFolder} {
		if err := os.Mkdir(folder, folderPermissions); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
	}
	temporaryPath := filepath.Join(markFolder, rand.Text())
	err := createFile(temporaryPath, []byte(mark), s.flushMark)
	if err == nil {
		err = os.Rename(temporaryPath, filepath.Join(markFolder, markFileName))
	}
	if err != nil {
		return errors.Join(err, removeFile(temporaryPath))
	}
	for _, folder := range []string{markFolder, libraryFolder, collectionFolder} {
		if err := s.flushFolder(folder); err != nil {
			return err
		}
	}
	return nil
}
