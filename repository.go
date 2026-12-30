package opendivdb

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/identity"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

const (
	// longestID is the most bytes of an ID.
	longestID = 1024
	// largestDocument is the most bytes of the JSON of a document.
	largestDocument = 1 << 30
)

// repository gives access to the documents of a database until it is closed, and tells listeners about changes.
type repository struct {
	folder   *folder.Folder
	changes  *changeNotices
	lifetime *lifetime
	// isReadOnly keeps everybody except a Replica from changing documents.
	isReadOnly bool

	// flusher brings the writes of the last second to the drive, and maintainer splits and cleans data files and removes those of deleted
	// collections.
	flusher, maintainer *worker
	// keepDeleted is how long deleted collections can be restored.
	keepDeleted time.Duration
	// timeNotedAt is when the time of the deleted collections was last written down. Only the maintainer uses it.
	timeNotedAt time.Time
	workers     sync.WaitGroup
	// released is closed when close has done everything.
	released chan struct{}
}

// newRepository opens the collections of a locked folder. After an error, the folder must still be closed.
func newRepository(locked *folder.Folder, keysFor func(collection string) record.Keys, config Config, isReadOnly bool) (*repository, error) {
	r := &repository{
		folder:     locked,
		changes:    newChangeNotices(),
		lifetime:   newLifetime(),
		isReadOnly: isReadOnly,
		released:   make(chan struct{}),

		keepDeleted: cmp.Or(config.KeepDeleted, defaultKeepDeleted),
		timeNotedAt: time.Now(),
	}
	// Whoever changes a collection after a failed flush gets the error, so the flusher does not have to try again.
	r.flusher = newWorker(r.inCollection((*shelf.Shelf).Flush), flushDelay, 0)
	r.flusher.isParallel = true
	// The maintainer does one thing after another, because each can write a whole data file, and Close waits for all that has begun.
	maintain := r.inCollection((*shelf.Shelf).Maintain)
	r.maintainer = newWorker(func(collection string) error {
		if collection == deletedCollections {
			return r.maintainDeleted()
		}
		return maintain(collection)
	}, 0, maintenanceRetry)
	budget := shelf.NewBudget(config.MemoryLimit, 0)
	locked.NotifyArrivals(r.changes.arrive)
	locked.NotifyChanges(r.changes.wake)
	locked.NotifyUnsettled(func() { r.maintainer.request(deletedCollections) })
	if config.CollectionChanged != nil {
		locked.NotifyDeletions(func(collection string, state register.State, reason error) {
			config.CollectionChanged(collection, MarkState(state), reason)
		})
	}
	if isReadOnly {
		locked.SetReplica()
	}
	err := locked.OpenCollections(func(collection string) shelf.Settings {
		return shelf.Settings{
			Keys:        keysFor(collection),
			FlushWrites: config.FlushWrites,
			Budget:      budget,
			Changed:     func(id string) { r.changes.announce(DocumentName{Collection: collection, ID: id}) },
			NeedsFlush:  func() { r.flusher.request(collection) },
			NeedsWork:   func() { r.maintainer.request(collection) },
			Stopped:     r.lifetime.ended,
		}
	})
	if err != nil {
		return nil, err
	}
	if len(locked.Deletions()) > 0 {
		r.maintainer.request(deletedCollections)
	}
	for _, background := range []*worker{r.flusher, r.maintainer} {
		r.workers.Go(func() { background.run(r.lifetime.ended) })
	}
	return r, nil
}

// checkPlace returns ErrIdentity if the folder of the database is no longer the one that was opened. A copy has the same identity file.
func (r *repository) checkPlace() error { return identityError(r.folder.CheckPlace()) }

// beginInPlace returns ErrClosed after Close, the error of checkPlace, or a function that must be called when the call ends.
func (r *repository) beginInPlace() (end func(), err error) {
	end, err = r.lifetime.begin()
	if err != nil {
		return nil, err
	}
	if err := r.checkPlace(); err != nil {
		end()
		return nil, err
	}
	return end, nil
}

// identityInPlace returns what load does. It returns ErrIdentity if the identity file can be that of another folder, because this one was
// replaced.
func (r *repository) identityInPlace(load func() (*identity.File, error)) (*identity.File, error) {
	if err := r.checkPlace(); err != nil {
		return nil, err
	}
	file, err := load()
	if replaced := r.checkPlace(); replaced != nil {
		return nil, replaced
	}
	return file, err
}

func (r *repository) inCollection(do func(opened *shelf.Shelf) error) func(collection string) error {
	return func(collection string) error {
		err := r.use(collection, r.folder.Collection, do)
		if errors.Is(err, ErrCollectionDeleted) {
			return nil // There is nothing to do until it is restored, and opening it asks for what is necessary.
		}
		return err
	}
}

// use calls do with the collection that find returns. If the collection is deleted meanwhile, do gets shelf.ErrClosed from it, which means that
// it changed nothing. Then use returns ErrCollectionDeleted, or calls do again if the collection was restored since. It is called while a call
// of the lifetime or a worker is running, so the database is not closed meanwhile.
func (r *repository) use(collection string, find func(name string) (*shelf.Shelf, error), do func(opened *shelf.Shelf) error) error {
	var before *shelf.Shelf
	for {
		opened, err := find(collection)
		if err != nil {
			return err
		}
		err = do(opened)
		switch {
		case errors.Is(err, shelf.ErrMoved) && !r.isReadOnly && r.folder.CheckPlace() == nil:
			// Its files are open, so nobody looked for the folder before.
			return movedError(err, opened.CheckFolder())
		case !errors.Is(err, shelf.ErrClosed) || opened == before:
			return err
		}
		before = opened
	}
}

// movedError explains why a collection cannot be used whose folder was not in its place when it returned err. Now is what its folder has now.
func movedError(err, now error) error {
	if !errors.Is(err, ErrUnavailable) {
		err = fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if now == nil {
		// Nobody knows what happened to the files meanwhile.
		return fmt.Errorf("%w for a while. It is there again, but the collection takes no changes until the database is opened again", err)
	}
	return fmt.Errorf("%w: %w", err, folder.ErrMissing)
}

// close returns when nothing uses the folder any more. Only the first call returns an error.
func (r *repository) close() error {
	if !r.lifetime.close() {
		<-r.released
		return nil
	}
	defer close(r.released)
	r.workers.Wait()
	r.lifetime.wait()
	return r.folder.Close()
}

// checkID returns ErrInvalidName if no document can have this ID.
func checkID(id string) error {
	switch {
	case id == "":
		return fmt.Errorf("%w: the ID of the document is empty", ErrInvalidName)
	case len(id) > longestID:
		return fmt.Errorf("%w: the ID of the document has %d bytes, and the most is %d", ErrInvalidName, len(id), longestID)
	case !utf8.ValidString(id):
		return fmt.Errorf("%w: the document ID %q is not valid UTF-8", ErrInvalidName, id)
	}
	return nil
}

func checkSize(length int) error {
	if length > largestDocument {
		return fmt.Errorf("the document has %d bytes, and the most is %d", length, largestDocument)
	}
	return nil
}

func (r *repository) checkWritable() error {
	if r.isReadOnly {
		return ErrReadOnly
	}
	return nil
}

func (r *repository) read(collection, id string) (Document, error) {
	end, err := r.lifetime.begin()
	if err != nil {
		return Document{}, err
	}
	defer end()
	if err := checkID(id); err != nil {
		return Document{}, err
	}
	var stored shelf.Document
	err = r.use(collection, r.folder.Collection, func(opened *shelf.Shelf) (err error) {
		stored, err = opened.Read(id)
		return err
	})
	if err != nil {
		return Document{}, explain(collection, err)
	}
	return documentFrom(collection, stored), nil
}

func documentFrom(collection string, stored shelf.Document) Document {
	return Document{ID: stored.ID, Collection: collection, UpdatedAt: stored.Time, Data: stored.Data}
}

func (r *repository) write(collection, id string, data json.RawMessage) (Document, error) {
	return r.change(collection, id, data, r.folder.CreateCollection, func(opened *shelf.Shelf) (Document, error) {
		written, err := opened.Write(id, data)
		return Document{ID: id, Collection: collection, UpdatedAt: written, Data: data}, err
	})
}

// writeIfUnchanged returns ErrChanged if the document is not the version previous any more. That is empty if the document must not exist.
func (r *repository) writeIfUnchanged(collection, id string, previous Document, data json.RawMessage) (Document, error) {
	find := r.folder.CreateCollection
	if !sameVersion(previous, Document{}) {
		// Without the collection, the document was deleted, and nothing will be written.
		find = func(name string) (*shelf.Shelf, error) {
			opened, err := r.folder.Collection(name)
			if errors.Is(err, ErrNotFound) {
				return nil, ErrChanged
			}
			return opened, err
		}
	}
	return r.change(collection, id, data, find, func(opened *shelf.Shelf) (Document, error) {
		written, err := opened.WriteIf(id, data, func(stored shelf.Document) error {
			current := Document{}
			if stored.ID != "" {
				current = documentFrom(collection, stored)
			}
			if !sameVersion(current, previous) {
				return ErrChanged
			}
			return nil
		})
		return Document{ID: id, Collection: collection, UpdatedAt: written, Data: data}, err
	})
}

// change calls write with the collection that find returns, if the document can be stored at all.
func (r *repository) change(
	collection, id string, data json.RawMessage, find func(name string) (*shelf.Shelf, error), write func(opened *shelf.Shelf) (Document, error),
) (Document, error) {
	end, err := r.lifetime.begin()
	if err != nil {
		return Document{}, err
	}
	defer end()
	if err := errors.Join(r.checkWritable(), checkID(id), checkSize(len(data))); err != nil {
		return Document{}, fmt.Errorf("writing to collection %q: %w", collection, err)
	}
	var document Document
	err = r.use(collection, find, func(opened *shelf.Shelf) (err error) {
		document, err = write(opened)
		return err
	})
	if err != nil {
		return Document{}, explain(collection, err)
	}
	return document, nil
}

// delete tells the listeners even if the document does not exist, because another call can be deleting it at this moment, and whoever gets
// no error from Delete can rely on the notice.
func (r *repository) delete(collection, id string) error {
	end, err := r.lifetime.begin()
	if err != nil {
		return err
	}
	defer end()
	if err := errors.Join(r.checkWritable(), checkID(id)); err != nil {
		return fmt.Errorf("deleting from collection %q: %w", collection, err)
	}
	isDeleted, err := r.remove(collection, id)
	if err == nil && !isDeleted {
		r.changes.announce(DocumentName{Collection: collection, ID: id})
	}
	return err
}

// remove reports whether there was such a document.
func (r *repository) remove(collection, id string) (isDeleted bool, err error) {
	err = r.use(collection, r.folder.Collection, func(opened *shelf.Shelf) error { return opened.Delete(id) })
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	return err == nil, explain(collection, err)
}

// storeCopy takes over a document of another database as it is. It is called while a call of the lifetime is running.
func (r *repository) storeCopy(document Document) error {
	if err := errors.Join(checkID(document.ID), checkSize(len(document.Data))); err != nil {
		return fmt.Errorf("storing in collection %q: %w", document.Collection, err)
	}
	if !json.Valid(document.Data) {
		return fmt.Errorf("storing document %s/%s: its data is not JSON", document.Collection, document.ID)
	}
	err := r.use(document.Collection, r.folder.CreateCollection, func(opened *shelf.Shelf) error {
		return opened.Store(shelf.Document{ID: document.ID, Time: document.UpdatedAt, Data: document.Data})
	})
	return explain(document.Collection, err)
}

// removeCopy is called while a call of the lifetime is running.
func (r *repository) removeCopy(collection, id string) error {
	if err := checkID(id); err != nil {
		return fmt.Errorf("removing from collection %q: %w", collection, err)
	}
	_, err := r.remove(collection, id)
	return err
}

// settle ends the damage of a part of a collection. It tells the listeners, because a query that failed has a result now although no document
// changed. It is called while a call of the lifetime is running.
func (r *repository) settle(damage *DamageError) error {
	err := r.use(damage.Collection, r.folder.Collection, func(opened *shelf.Shelf) error { return opened.Settle(damage.stored()) })
	if err != nil {
		return explain(damage.Collection, err)
	}
	r.changes.announce(DocumentName{Collection: damage.Collection})
	return nil
}

// list returns all documents of a collection in the order of their IDs. It asks ended before each document, and returns its error if there
// is one.
func (r *repository) list(collection string, ended func() error) ([]Document, error) {
	end, err := r.lifetime.begin()
	if err != nil {
		return nil, err
	}
	defer end()
	var documents []Document
	var stopReason error
	err = r.use(collection, r.folder.Collection, func(opened *shelf.Shelf) error {
		documents = []Document{} // The collection can have been deleted and restored in the middle.
		return opened.Scan(func() error {
			// Whoever closes the database does not have to wait for a large collection.
			if stopReason = r.lifetime.check(); stopReason == nil {
				stopReason = ended()
			}
			return stopReason
		}, func(stored shelf.Document) error {
			documents = append(documents, documentFrom(collection, stored))
			return nil
		})
	})
	if stopReason != nil {
		return nil, stopReason
	}
	if errors.Is(err, ErrNotFound) {
		return []Document{}, nil
	}
	if err != nil {
		return nil, explain(collection, err)
	}
	slices.SortFunc(documents, func(one, other Document) int { return strings.Compare(one.ID, other.ID) })
	return documents, nil
}

// listen returns ErrInvalidName if no collection can have this name. See changeNotices for the results.
func (r *repository) listen(collection string) (changed chan struct{}, stop func(), err error) {
	end, err := r.lifetime.begin()
	if err != nil {
		return nil, nil, err
	}
	defer end()
	if err := folder.CheckCollection(collection); err != nil {
		return nil, nil, err
	}
	changed, stop = r.changes.listen(collection)
	return changed, stop, nil
}
