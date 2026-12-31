// Package opendivdb stores JSON documents in files, for use inside one Go program. A collection is a folder whose files have many
// documents each.
//
// Open returns a Database, whose collections can be read, changed, queried and subscribed to:
//
//	database, err := opendivdb.Open(opendivdb.Config{Path: "db"})
//	defer database.Close()
//	fruits := database.Collection("Fruits")
//	written, err := fruits.Write("apple", Fruit{Name: "Apple", Count: 3})
//	documents, err := fruits.Where("Count", ">", 2).OrderBy("Name", opendivdb.Ascending).Documents()
//
// If several programs need the same database, one offers it with the package server or is the command opendivdb, and the
// others use the package client, which has the same methods.
package opendivdb

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Database gives access to the collections in one folder. It is safe for concurrent use. Nobody else can use the folder until Close is
// called or the program ends.
type Database struct {
	repository *repository
}

// Open returns the database described by config and creates its folder if it does not exist. It returns ErrInUse if somebody else uses the
// folder, ErrWrongKey if the database has documents but config has the wrong key for them, and ErrUnavailable if it notices that another folder
// has taken the place of this one.
// If the list of the collections is damaged, or missing although there are collections, Open returns ErrUnavailable, see RebuildList. A folder
// that cannot be read counts as a collection then, unless its name is lost+found, is not valid UTF-8,
// begins with a dot or ends in .tmp.
// It also returns an error if the program has no permission to list the folder or to create files in it.
//
// A collection that cannot be used does not keep Open from returning the others: Database.Collections says which ones these are.
func Open(config Config) (*Database, error) {
	database, err := openDatabase(disk.System{}, config)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	return database, nil
}

func openDatabase(d disk.Disk, config Config) (*Database, error) {
	locked, keysFor, err := lockDatabase(d, config)
	if err != nil {
		return nil, err
	}
	documents, err := newRepository(locked, keysFor, config)
	if err != nil {
		return nil, errors.Join(err, locked.Close())
	}
	return &Database{repository: documents}, nil
}

// lockDatabase locks the folder of a database, and creates it if necessary. It also returns the keys of each collection.
func lockDatabase(d disk.Disk, config Config) (locked *folder.Folder, keysFor func(collection string) record.Keys, err error) {
	if err := config.validate(); err != nil {
		return nil, nil, err
	}
	if keysFor, err = newKeys(config); err != nil {
		return nil, nil, err
	}
	// A relative path would lead to another folder after the program changes its working directory.
	path, err := filepath.Abs(config.Path)
	if err != nil {
		return nil, nil, fmt.Errorf("finding database folder: %w", err)
	}
	if locked, err = folder.Lock(d, path); err != nil {
		return nil, nil, err
	}
	return locked, keysFor, nil
}

// newKeys returns a function with the keys of each collection.
func newKeys(config Config) (keysFor func(collection string) record.Keys, err error) {
	if config.EncryptionKey == "" {
		return func(string) record.Keys { return encryption.Plain{} }, nil
	}
	keys, err := encryption.NewKeys(config.EncryptionKey, config.Salt)
	if err != nil {
		return nil, err
	}
	return func(collection string) record.Keys { return keys.ForCollection(collection) }, nil
}

// Close ends every call of Subscription.Next, waits for all other calls, brings every write to the drive and lets others use the folder. All
// later calls return ErrClosed, except Close itself, which does nothing then.
//
// If Close returns an error, some of the latest writes may not be on the drive, but the folder is no longer in use.
func (d *Database) Close() error {
	if err := d.repository.close(); err != nil {
		return fmt.Errorf("closing database: %w", err)
	}
	return nil
}

// Collection returns the collection called name. It does not have to exist: writing its first document creates it.
func (d *Database) Collection(name string) *Collection {
	return &Collection{repository: d.repository, name: name}
}
