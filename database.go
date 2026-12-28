// Package opendivdb stores JSON documents in files, for use inside one Go program. A collection is a folder and a
// document is one file in it.
package opendivdb

import (
	"fmt"
	"path/filepath"
	"sync"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

// Database gives access to the collections in one folder. It is safe for concurrent use. Only one Database may use a
// folder at a time.
type Database struct {
	folder     string
	repository *repository

	sourceMutex sync.Mutex
	// source is nil until somebody asks for it.
	source *Source
}

// Open returns the database described by config and creates its folder if it does not exist. It returns ErrWrongKey if
// the database has documents but config has the wrong key for them, and ErrReplica if the folder belongs to a replica.
func Open(config Config) (*Database, error) {
	if err := config.validate(); err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	config, err := withAbsolutePath(config)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	if belongsToReplica(config.Path) {
		return nil, fmt.Errorf("opening database: %w: %s", ErrReplica, config.Path)
	}
	guard := &folderGuard{folder: config.Path}
	database, err := newDatabase(config, guard.mayChange)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	// Without the file or with a damaged one, there are no marks. Source returns the error if it is needed.
	if file, err := identity.Load(config.Path); err == nil {
		database.repository.marks.load(file)
	}
	return database, nil
}

// withAbsolutePath is needed because a relative path leads to another folder after the program changes its working directory.
func withAbsolutePath(config Config) (Config, error) {
	folder, err := filepath.Abs(config.Path)
	if err != nil {
		return Config{}, fmt.Errorf("finding database folder: %w", err)
	}
	config.Path = folder
	return config, nil
}

// newDatabase opens a folder whatever it belongs to. mayChange is asked before a document of a collection is changed.
func newDatabase(config Config, mayChange func(collection string) error) (*Database, error) {
	config = config.withDefaults()
	cipher, err := newCipher(config)
	if err != nil {
		return nil, err
	}
	store, err := storage.New(config.Path, cipher, config.FlushWrites)
	if err != nil {
		return nil, err
	}
	documents := newRepository(store, config.CacheLimit, config.CacheTimeout, mayChange)
	if err := documents.checkKey(); err != nil {
		return nil, err
	}
	return &Database{folder: config.Path, repository: documents}, nil
}

func newCipher(config Config) (storage.Cipher, error) {
	secret := config.EncryptionKey + config.Salt
	if secret == "" {
		return encryption.None{}, nil
	}
	return encryption.NewAESGCM(secret)
}

// Collection returns the collection called name. It does not have to exist: writing its first document creates it.
func (d *Database) Collection(name string) *Collection {
	return &Collection{repository: d.repository, name: name}
}
