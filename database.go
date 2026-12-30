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
// others use the package client, which has the same methods. The package replication keeps a live backup. Source, Replica,
// WatchChanges and what else is about copying exist for it, and most programs don't need them.
package opendivdb

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
)

// Database gives access to the collections in one folder. It is safe for concurrent use. Nobody else can use the folder until Close is
// called or the program ends.
type Database struct {
	path       string
	repository *repository

	sourceMutex sync.Mutex
	// source is nil until somebody asks for it.
	source *Source
}

// Open returns the database described by config and creates its folder if it does not exist. It returns ErrInUse if somebody else uses the
// folder, ErrWrongKey if the database has documents but config has the wrong key for them, and ErrReplica if the folder belongs to a replica.
// If a newer version of this library wrote the identity file, nobody knows whether it does, and Open returns ErrIdentity. It does the same if
// another folder takes the place of this one at that moment.
// If the list of the collections is damaged, or missing although there are collections, Open returns ErrUnavailable, see RebuildList. A folder
// that cannot be read counts as a collection then, unless its name is lost+found, is not valid UTF-8,
// begins with a dot or ends in .tmp.
// It also returns an error if the program has no permission to list the folder or to create files in it.
//
// A collection that cannot be used does not keep Open from returning the others: Database.Collections says which ones these are.
func Open(config Config) (*Database, error) {
	database, err := openDatabase(disk.System{}, config, asMainCopy)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	return database, nil
}

// isUsable returns ErrReplica if a folder belongs to a replica, and ErrIdentity if only a newer version can tell. It returns nil for a folder
// without an identity file or with a damaged one. The documents do not depend on the file, so it must not keep a program from using them.
func isUsable(path string) error {
	file, err := identity.Load(path)
	switch {
	case errors.Is(err, identity.ErrNewerVersion):
		return identityError(err)
	case err == nil && file.State().Role == identity.Backup:
		return fmt.Errorf("%w: %s", ErrReplica, path)
	}
	return nil
}

// access says how a folder is opened.
type access struct {
	isReadOnly bool
	// check returns an error if the folder must not be used.
	check func(path string) error
	// prepare is called with the lock, before anything in the folder is used. It can be nil.
	prepare func(locked *folder.Folder, path string) error
}

var asMainCopy = access{check: isUsable}

func openDatabase(d disk.Disk, config Config, wanted access) (*Database, error) {
	locked, path, keysFor, err := lockDatabase(d, config, wanted.check)
	if err != nil {
		return nil, err
	}
	if wanted.prepare != nil {
		if err := wanted.prepare(locked, path); err != nil {
			return nil, errors.Join(err, locked.Close())
		}
	}
	documents, err := newRepository(locked, keysFor, config, wanted.isReadOnly)
	if err != nil {
		return nil, errors.Join(identityError(err), locked.Close())
	}
	return &Database{path: path, repository: documents}, nil
}

// lockDatabase locks the folder of a database with lockFolder. It also returns the absolute path of the folder, and the keys of each collection.
func lockDatabase(d disk.Disk, config Config, check func(path string) error) (
	locked *folder.Folder, path string, keysFor func(collection string) record.Keys, err error,
) {
	if err := config.validate(); err != nil {
		return nil, "", nil, err
	}
	if keysFor, err = newKeys(config); err != nil {
		return nil, "", nil, err
	}
	// A relative path would lead to another folder after the program changes its working directory.
	if path, err = filepath.Abs(config.Path); err != nil {
		return nil, "", nil, fmt.Errorf("finding database folder: %w", err)
	}
	if locked, err = lockFolder(d, path, check); err != nil {
		return nil, "", nil, err
	}
	return locked, path, keysFor, nil
}

// lockFolder calls check before it locks the folder, so that nothing changes in a folder that must not be used, and again with the lock,
// because somebody else can have changed the answer in between.
func lockFolder(d disk.Disk, path string, check func(path string) error) (*folder.Folder, error) {
	if err := check(path); err != nil {
		return nil, err
	}
	locked, err := folder.Lock(d, path)
	if err != nil {
		return nil, err
	}
	if err := check(path); err != nil {
		return nil, errors.Join(err, locked.Close())
	}
	return locked, nil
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

// Close ends every call of Subscription.Next and Changes.Next, waits for all other calls, brings every write to the drive and lets others use
// the folder. All later calls return ErrClosed, except Close itself, which does nothing then.
//
// If Close returns an error, some of the latest writes may not be on the drive, but the folder is no longer in use. The database of a replica
// is closed with Replica.Close, so Close returns ErrReplica for it and changes nothing.
func (d *Database) Close() error {
	if d.repository.isReadOnly {
		return fmt.Errorf("closing database: %w", ErrReplica)
	}
	return d.close()
}

func (d *Database) close() error {
	if err := d.repository.close(); err != nil {
		return fmt.Errorf("closing database: %w", err)
	}
	return nil
}

// Collection returns the collection called name. It does not have to exist: writing its first document creates it.
func (d *Database) Collection(name string) *Collection {
	return &Collection{repository: d.repository, name: name}
}
