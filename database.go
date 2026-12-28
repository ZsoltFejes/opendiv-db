// Package opendivdb stores JSON documents in files, for use inside one Go program. A collection is a folder and a
// document is one file in it.
package opendivdb

import (
	"fmt"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/encryption"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

// Database gives access to the collections in one folder. It is safe for concurrent use. Only one Database may use a
// folder at a time.
type Database struct {
	repository *repository
}

// Open returns the database described by config and creates its folder if it does not exist. It returns ErrWrongKey if
// the database has documents but config has the wrong key for them, and ErrReplica if the folder belongs to a replica.
func Open(config Config) (*Database, error) {
	if err := config.validate(); err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	// Any error means that the folder has no identity file or a damaged one. The documents do not depend on it.
	if file, err := identity.Load(config.Path); err == nil && file.State().Role == identity.Backup {
		return nil, fmt.Errorf("opening database: %w: %s", ErrReplica, config.Path)
	}
	database, err := newDatabase(config)
	if err != nil {
		return nil, fmt.Errorf("opening database: %w", err)
	}
	return database, nil
}

func newDatabase(config Config) (*Database, error) {
	config = config.withDefaults()
	cipher, err := newCipher(config)
	if err != nil {
		return nil, err
	}
	store, err := storage.New(config.Path, cipher, config.FlushWrites)
	if err != nil {
		return nil, err
	}
	documents := newRepository(store, config.CacheLimit, config.CacheTimeout)
	if err := documents.checkKey(); err != nil {
		return nil, err
	}
	return &Database{repository: documents}, nil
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
