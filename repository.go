package opendivdb

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
	"sync"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/cache"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

const (
	// lockCount is the number of locks shared by all documents. More locks let more documents be written at once.
	lockCount = 256
	// keyCheckLimit is the number of documents read in each collection to find out whether the key is right.
	keyCheckLimit = 10
)

// repository coordinates the files, the documents in memory and the change notices, so that they always agree.
type repository struct {
	store     *storage.Store
	documents *cache.Cache[Document]
	changes   *changeNotices
	locks     [lockCount]sync.Mutex
	lockSeed  maphash.Seed
}

func newRepository(store *storage.Store, cacheLimit int, cacheTimeout time.Duration) *repository {
	return &repository{
		store:     store,
		documents: cache.New[Document](cacheLimit, cacheTimeout),
		changes:   newChangeNotices(),
		lockSeed:  maphash.MakeSeed(),
	}
}

// checkKey returns ErrWrongKey if there are documents but none of the first few in each collection can be read. Names that
// may belong to other files say nothing about the key, and neither do folders and files without permission to read them.
func (r *repository) checkKey() error {
	collections, err := r.store.Collections()
	if err != nil {
		return err
	}
	var wrongKey error
	for _, collection := range collections {
		if mayBeOtherFile(collection) {
			continue
		}
		readable, unreadable := r.tryDocuments(collection)
		if readable {
			return nil
		}
		if wrongKey == nil && unreadable != nil {
			wrongKey = fmt.Errorf("%w: %w", ErrWrongKey, unreadable)
		}
	}
	return wrongKey
}

// tryDocuments reports whether one of the first documents of a collection is readable. If not, it returns the error of
// one whose content could not be read, if there is any.
func (r *repository) tryDocuments(collection string) (readable bool, unreadable error) {
	ids, err := r.store.IDs(collection)
	if err != nil {
		return false, nil
	}
	ids = slices.DeleteFunc(ids, mayBeOtherFile)
	for _, id := range ids[:min(len(ids), keyCheckLimit)] {
		_, err := r.read(collection, id)
		if err == nil {
			return true, nil
		}
		if errors.Is(err, ErrUnreadable) {
			unreadable = err
		}
	}
	return false, unreadable
}

func (r *repository) read(collection, id string) (Document, error) {
	key := documentKey(collection, id)
	if document, found := r.cached(key, collection, id); found {
		return document, nil
	}
	// Reading the file and caching it must not overlap with a write, or the old version could replace the new one in
	// the cache.
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	if document, found := r.cached(key, collection, id); found {
		return document, nil
	}
	content, err := r.store.Read(collection, id)
	if err != nil {
		return Document{}, err
	}
	document, err := decodeDocument(collection, id, content)
	if err != nil {
		return Document{}, fmt.Errorf("%w: %s/%s: %w", ErrUnreadable, collection, id, err)
	}
	r.documents.Put(key, document.clone())
	return document, nil
}

func (r *repository) write(collection, id string, data json.RawMessage) (Document, error) {
	document, err := r.replace(collection, id, data)
	if err != nil {
		return Document{}, err
	}
	r.changes.announce(collection)
	return document, nil
}

func (r *repository) replace(collection, id string, data json.RawMessage) (Document, error) {
	key := documentKey(collection, id)
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	// The time is taken while holding the lock, so that a later write never has an earlier time.
	document := Document{ID: id, Collection: collection, UpdatedAt: time.Now().UTC(), Data: data}
	content, err := encodeDocument(document)
	if err != nil {
		return Document{}, err
	}
	if err := r.store.Write(collection, id, content); err != nil {
		return Document{}, err
	}
	r.documents.Put(key, document.clone())
	return document, nil
}

func (r *repository) delete(collection, id string) error {
	if err := r.remove(collection, id); err != nil {
		return err
	}
	r.changes.announce(collection)
	return nil
}

func (r *repository) remove(collection, id string) error {
	key := documentKey(collection, id)
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	if err := r.store.Delete(collection, id); err != nil {
		return err
	}
	r.documents.Remove(key)
	return nil
}

// list returns all documents of a collection in the order of their file names. It asks ended before each document, and
// returns its error if there is one.
func (r *repository) list(collection string, ended func() error) ([]Document, error) {
	ids, err := r.store.IDs(collection)
	if err != nil {
		return nil, err
	}
	documents := make([]Document, 0, len(ids))
	for _, id := range ids {
		if err := ended(); err != nil {
			return nil, err
		}
		document, err := r.read(collection, id)
		if errors.Is(err, ErrNotFound) {
			continue // deleted since the folder was read
		}
		if mayBeOtherFile(id) && errors.Is(err, ErrUnreadable) {
			continue
		}
		if err != nil {
			return nil, err
		}
		documents = append(documents, document)
	}
	return documents, nil
}

// listen returns ErrInvalidName if no collection can have this name. See changeNotices for the results.
func (r *repository) listen(collection string) (changed chan struct{}, stop func(), err error) {
	if err := storage.CheckCollection(collection); err != nil {
		return nil, nil, err
	}
	changed, stop = r.changes.listen(collection)
	return changed, stop, nil
}

// cached compares the names, because similar names share a key but can be different documents.
func (r *repository) cached(key, collection, id string) (Document, bool) {
	document, found := r.documents.Get(key)
	if !found || document.Collection != collection || document.ID != id {
		return Document{}, false
	}
	return document.clone(), true
}

func (r *repository) lockFor(key string) *sync.Mutex {
	return &r.locks[maphash.String(r.lockSeed, key)%lockCount]
}
