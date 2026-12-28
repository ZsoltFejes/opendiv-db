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
	// mayChange returns an error if write and delete must not touch a collection.
	mayChange func(collection string) error
}

func newRepository(store *storage.Store, cacheLimit int, cacheTimeout time.Duration, mayChange func(collection string) error) *repository {
	return &repository{
		store:     store,
		documents: cache.New[Document](cacheLimit, cacheTimeout),
		changes:   newChangeNotices(),
		lockSeed:  maphash.MakeSeed(),
		mayChange: mayChange,
	}
}

// checkKey returns ErrWrongKey if there are documents but none of the first few in each collection can be read. Files that
// may not be documents cannot show that the key is wrong, but one that is a readable document shows that it is right.
func (r *repository) checkKey() error {
	collections, err := r.store.Collections()
	if err != nil {
		return err
	}
	readable, unreadable := r.tryDocuments(collections, false)
	if readable || unreadable == nil {
		return nil
	}
	if readable, _ := r.tryDocuments(collections, true); readable {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrWrongKey, unreadable)
}

// tryDocuments reports whether one of the first documents of any collection is readable. If not, it returns the error of
// one whose content could not be read, if there is any. It looks only at names that may belong to other files, or only
// at the rest. Folders and files without permission to read them are ignored, because they say nothing about the key.
func (r *repository) tryDocuments(collections []string, otherFiles bool) (readable bool, unreadable error) {
	for _, collection := range collections {
		ids, err := r.store.IDs(collection)
		if err != nil {
			continue
		}
		ids = slices.DeleteFunc(ids, func(id string) bool {
			return (mayBeOtherFile(collection) || mayBeOtherFile(id)) != otherFiles
		})
		for _, id := range ids[:min(len(ids), keyCheckLimit)] {
			_, err := r.read(collection, id)
			if err == nil {
				return true, nil
			}
			// A power failure can leave empty files behind, whatever the key is.
			if errors.Is(err, ErrUnreadable) && !errors.Is(err, storage.ErrEmpty) {
				unreadable = err
			}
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
	document, err := r.load(collection, id)
	if err != nil {
		return Document{}, err
	}
	r.documents.Put(key, document.clone())
	return document, nil
}

// loadUncached reads a document from its file, whatever the cache has. It holds the lock while it does so, because Windows
// refuses to replace or delete a file that is being read.
func (r *repository) loadUncached(collection, id string) (Document, error) {
	lock := r.lockFor(documentKey(collection, id))
	lock.Lock()
	defer lock.Unlock()
	return r.load(collection, id)
}

// load reads a document from its file and leaves the cache alone. It is called with the lock of the document held.
func (r *repository) load(collection, id string) (Document, error) {
	content, err := r.store.Read(collection, id)
	if err != nil {
		return Document{}, err
	}
	document, err := decodeDocument(collection, id, content)
	if err != nil {
		return Document{}, fmt.Errorf("%w: %s/%s: %w", ErrUnreadable, collection, id, err)
	}
	return document, nil
}

func (r *repository) write(collection, id string, data json.RawMessage) (Document, error) {
	return r.writeIf(collection, id, data, func() error { return nil })
}

// writeIfUnchanged returns ErrChanged if the document is not the version previous any more. Both are empty if the document
// does not exist.
func (r *repository) writeIfUnchanged(collection, id string, previous Document, data json.RawMessage) (Document, error) {
	return r.writeIf(collection, id, data, func() error {
		current, err := r.current(collection, id)
		if err != nil {
			return err
		}
		if !sameVersion(current, previous) {
			return fmt.Errorf("%w: %s/%s", ErrChanged, collection, id)
		}
		return nil
	})
}

// current returns the document in the file, or an empty one if it does not exist. The version in the cache can be outdated if
// the file has another name with a cache entry of its own, for example because two collections are the same folder. So
// current brings the entry up to date, or whoever reads again after ErrChanged would get the old version again. It is called
// with the lock of the document held.
func (r *repository) current(collection, id string) (Document, error) {
	key := documentKey(collection, id)
	document, err := r.load(collection, id)
	if err == nil {
		r.documents.Put(key, document)
		return document, nil
	}
	r.documents.Remove(key)
	if errors.Is(err, ErrNotFound) {
		return Document{}, r.store.CheckFree(collection, id)
	}
	return Document{}, err
}

// writeIf writes nothing if check returns an error. It calls check with the lock of the document held, so that nothing can
// change between the check and the write.
func (r *repository) writeIf(collection, id string, data json.RawMessage, check func() error) (Document, error) {
	if err := r.mayChange(collection); err != nil {
		return Document{}, fmt.Errorf("writing document %s/%s: %w", collection, id, err)
	}
	document, err := r.replace(collection, id, data, check)
	if err != nil {
		return Document{}, err
	}
	r.changes.announce(Change{DocumentName: DocumentName{Collection: collection, ID: id}})
	return document, nil
}

func (r *repository) replace(collection, id string, data json.RawMessage, check func() error) (Document, error) {
	key := documentKey(collection, id)
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	if err := check(); err != nil {
		return Document{}, err
	}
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
	if err := r.mayChange(collection); err != nil {
		return fmt.Errorf("deleting document %s/%s: %w", collection, id, err)
	}
	if err := r.remove(collection, id); err != nil {
		return err
	}
	r.changes.announce(Change{DocumentName: DocumentName{Collection: collection, ID: id}, Deleted: true})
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

// storeCopy takes over a document of another database as it is. It returns an OccupiedError if the file belongs to a document with
// another ID.
func (r *repository) storeCopy(document Document) error {
	changed, err := r.replaceByCopy(document)
	if changed {
		r.changes.announce(Change{DocumentName: DocumentName{Collection: document.Collection, ID: document.ID}})
	}
	return err
}

func (r *repository) replaceByCopy(document Document) (changed bool, err error) {
	key := documentKey(document.Collection, document.ID)
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	current, loadErr := r.load(document.Collection, document.ID)
	if errors.Is(loadErr, ErrInvalidName) {
		return false, loadErr
	}
	if id, found := r.occupant(document, current, loadErr); found {
		return false, &OccupiedError{Collection: document.Collection, ID: id}
	}
	id := document.ID
	content, err := encodeDocument(document)
	if err != nil {
		return false, err
	}
	// Encoding can write the same data in another way, for example "<" as "\u003c". This is how it will be read.
	document, err = decodeDocument(document.Collection, document.ID, content)
	if err != nil {
		return false, fmt.Errorf("storing document %s/%s: %w", document.Collection, id, err)
	}
	if document.ID != id {
		return false, fmt.Errorf("%w: document ID %q is not valid UTF-8", ErrInvalidName, id)
	}
	// A file that cannot be read for any reason is replaced. If the reason is the whole disk, writing fails too.
	changed = loadErr != nil || !sameVersion(current, document)
	if changed {
		if err := r.store.Write(document.Collection, document.ID, content); err != nil {
			return false, r.explainFailedWrite(document, err)
		}
	}
	r.documents.Put(key, document)
	return changed, nil
}

// occupant returns the ID of the other document that is in the file for a document. The arguments are what loading the
// document returned.
func (r *repository) occupant(document, current Document, loadErr error) (id string, found bool) {
	if loadErr == nil {
		return current.ID, current.ID != document.ID
	}
	// The names are not similar, but some systems lead from both to the same file, for example Windows from "apple." and
	// "apple". Otherwise the file is a copy of another one and does not belong here.
	var misnamed *misnamedError
	if errors.As(loadErr, &misnamed) && r.store.SameFile(document.Collection, misnamed.id, document.ID) {
		return misnamed.id, true
	}
	return "", false
}

// explainFailedWrite returns an OccupiedError if something that is not a document is in the way, and err otherwise.
func (r *repository) explainFailedWrite(document Document, err error) error {
	switch {
	case r.store.HasNoFolder(document.Collection):
		return &OccupiedError{Collection: document.Collection}
	case r.store.HasNoFile(document.Collection, document.ID):
		return &OccupiedError{Collection: document.Collection, ID: document.ID}
	}
	return err
}

// removeCopy removes the file only if it certainly belongs to this document: because it holds the document, or because it is
// unreadable and has exactly this name.
func (r *repository) removeCopy(collection, id string) error {
	changed, err := r.removeExactly(collection, id)
	if changed {
		r.changes.announce(Change{DocumentName: DocumentName{Collection: collection, ID: id}, Deleted: true})
	}
	return err
}

func (r *repository) removeExactly(collection, id string) (changed bool, err error) {
	key := documentKey(collection, id)
	lock := r.lockFor(key)
	lock.Lock()
	defer lock.Unlock()
	current, err := r.load(collection, id)
	switch {
	case errors.Is(err, ErrInvalidName):
		return false, err
	case errors.Is(err, ErrNotFound):
		r.documents.Remove(key)
		return false, nil
	case err == nil && current.ID != id:
		return false, nil
	case err != nil:
		names, err := r.store.IDs(collection)
		if err != nil || !slices.Contains(names, id) {
			return false, err
		}
	}
	if err := r.store.Delete(collection, id); err != nil {
		return false, err
	}
	r.documents.Remove(key)
	return true, nil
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
		if isNoDocument(id, err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		documents = append(documents, document)
	}
	return documents, nil
}

// isNoDocument reports whether an error from reading a file that was in the listing of its folder means that there is no
// document: it was deleted since, or the file belongs to somebody else.
func isNoDocument(fileName string, err error) bool {
	return errors.Is(err, ErrNotFound) || mayBeOtherFile(fileName) && errors.Is(err, ErrUnreadable)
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
