package opendivdb

import (
	"errors"
	"fmt"
	"hash/maphash"
	"strings"
	"sync"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/cache"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

const (
	// lockCount is the number of locks shared by all documents. More locks let more documents be written at once.
	lockCount = 256
	// keyCheckLimit is the number of documents read to find out whether the key is right.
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

// checkKey returns ErrWrongKey if there are documents but none of the first few can be read.
func (r *repository) checkKey() error {
	collections, err := r.store.Collections()
	if err != nil {
		return err
	}
	var unreadable []error
	for _, collection := range collections {
		ids, err := r.store.IDs(collection)
		if err != nil {
			return err
		}
		for _, id := range ids {
			_, err := r.read(collection, id)
			if err == nil {
				return nil
			}
			if errors.Is(err, ErrNotFound) || mayBeOtherFile(id) {
				continue
			}
			unreadable = append(unreadable, err)
			if len(unreadable) == keyCheckLimit {
				return fmt.Errorf("%w: %w", ErrWrongKey, unreadable[0])
			}
		}
	}
	if len(unreadable) > 0 {
		return fmt.Errorf("%w: %w", ErrWrongKey, unreadable[0])
	}
	return nil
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
	document, err := decodeDocument(collection, content)
	if err != nil {
		return Document{}, fmt.Errorf("%w: %s/%s: %w", ErrUnreadable, collection, id, err)
	}
	r.documents.Put(key, document.clone())
	return document, nil
}

func (r *repository) write(document Document) error {
	content, err := encodeDocument(document)
	if err != nil {
		return err
	}
	if err := r.replace(document, content); err != nil {
		return err
	}
	r.changes.announce(document.Collection)
	return nil
}

func (r *repository) replace(document Document, content []byte) error {
	key := documentKey(document.Collection, document.ID)
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	if err := r.store.Write(document.Collection, document.ID, content); err != nil {
		return err
	}
	r.documents.Put(key, document.clone())
	return nil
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

// list returns all documents of a collection in the order of their file names.
func (r *repository) list(collection string) ([]Document, error) {
	ids, err := r.store.IDs(collection)
	if err != nil {
		return nil, err
	}
	documents := make([]Document, 0, len(ids))
	for _, id := range ids {
		document, err := r.read(collection, id)
		if errors.Is(err, ErrNotFound) {
			continue // deleted since the folder was read
		}
		if mayBeOtherFile(id) && (errors.Is(err, ErrUnreadable) || err == nil && !strings.EqualFold(document.ID, id)) {
			continue
		}
		if err != nil {
			return nil, err
		}
		documents = append(documents, document)
	}
	return documents, nil
}

// cached compares the names, because names that differ only in case share a key.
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

// documentKey returns the same key for names that differ only in case, because some disks store them in the same file.
func documentKey(collection, id string) string {
	return strings.ToLower(collection + "/" + id)
}

// mayBeOtherFile reports whether id looks like a file of the operating system or an unfinished write of a version
// before v3. Such a file is a document only if it contains one with this ID, in any letter case.
func mayBeOtherFile(id string) bool {
	return strings.HasPrefix(id, ".") || strings.HasSuffix(id, ".tmp")
}
