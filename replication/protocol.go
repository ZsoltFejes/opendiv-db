package replication

import (
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// Each request is a POST to pathPrefix and the name of the request. The number is the version of the protocol. The body is one
// message, and so is the body of the answer.
const pathPrefix = "/opendivdb/2/"

const (
	connectPath     = pathPrefix + "connect"
	marksPath       = pathPrefix + "marks"
	changesPath     = pathPrefix + "changes"
	collectionsPath = pathPrefix + "collections"
	listPath        = pathPrefix + "list"
	fetchPath       = pathPrefix + "fetch"
)

// connectRequest has the last position that the backup heard of.
type connectRequest struct {
	Position opendivdb.Position
}

// connectAnswer starts a session. Source is the ID of the main copy, and Reached says whether it was at the position before. The
// numbers of changes belong to the session, and Last is the number of the latest one.
type connectAnswer struct {
	Source  string
	Reached bool
	Session string
	Last    uint64
}

// marksRequest asks for the marks of the collections, which say which ones were deleted, restored and removed for ever. IsNew says that the
// backup will do something because of them, so the counter of the main copy must rise, as it does for documents.
//
// All requests below have in Marks the revision of the marks that the backup has stored in this session, or 0 if it needs all of them.
// NeedsMarks in an answer says that the backup must ask for newer ones. The main copy says nothing about a collection whose mark is newer,
// before or after it has read what belongs into the answer. So no document of a collection can get into an earlier one with the same name,
// and nothing that was deleted together with its collection looks like a loss.
type marksRequest struct {
	Session string
	IsNew   bool
}

// marksAnswer has the marks of all collections that the main copy knows, also of those in use. Position belongs to a request with IsNew.
type marksAnswer struct {
	Revision uint64
	Marks    []opendivdb.CollectionMark
	Position opendivdb.Position
}

// changesRequest asks for the changes after the last one that the backup has stored. If there are none and Wait is set, the
// answer comes when there is one, when there are new marks, or after a while. A backup sets Wait only while it does not compare,
// from which the server concludes that it has every document, see arrivals.
type changesRequest struct {
	Session string
	Marks   uint64
	After   uint64
	Wait    bool
}

// changesAnswer has the current version of each document that changed after a number, and Last is the number of the last one in
// it. If the names after the number are not known any more, Known is false, there are no items, and Last is the latest number. The answer
// ends before the first document of a collection with a newer mark, so all others arrive, however many marks are new.
type changesAnswer struct {
	NeedsMarks bool

	Known    bool
	Items    []item
	Last     uint64
	More     bool
	Position opendivdb.Position
}

type collectionsRequest struct {
	Session string
	Marks   uint64
}

// collectionsAnswer has the names of all collections in use, also of those that cannot be read or are missing. If NeedsMarks is true, it
// has none, because they are about all collections.
type collectionsAnswer struct {
	NeedsMarks bool
	Names      []string
}

type listRequest struct {
	Session, Collection string
	Marks               uint64
	After               opendivdb.Place
}

// listAnswer has the documents of a collection behind After, up to and including Through. End says that there are none after
// that. Damage says which documents and ranges cannot be read. A range is in each answer that has a part of it. Count is the
// number of entries and damages, so that a missing one is noticed.
//
// Problem says why the collection cannot be read, or is empty. IsMissing says that this is because its files are not there although nobody
// deleted it, and IsGone that the main copy knows no such collection. With each of them, the answer has nothing else, so nobody can take it
// for the end of a list. The same is true if NeedsMarks says that the collection has a newer mark.
type listAnswer struct {
	NeedsMarks bool

	After, Through opendivdb.Place
	End            bool
	Count          int
	Entries        []listEntry
	Damage         []problem
	Problem        string
	IsMissing      bool
	IsGone         bool
}

type listEntry struct {
	ID          string
	Fingerprint [sha256.Size]byte
}

// fetchRequest asks for at most mostWanted documents.
type fetchRequest struct {
	Session string
	Marks   uint64
	Wanted  []wantedDocument
}

type wantedDocument struct {
	Collection, ID string
}

// fetchAnswer has items for the first documents of the request, as many as fit into one answer. It has none if NeedsMarks says that a
// collection of the request has a newer mark.
type fetchAnswer struct {
	NeedsMarks bool

	Answered int
	Items    []item
	Position opendivdb.Position
}

// item says what the main copy has under a name at the moment.
type item struct {
	Collection, ID string
	State          itemState
	// Seconds, Nanoseconds and Data belong to a document that exists.
	Seconds     int64
	Nanoseconds int
	Data        []byte
	// Problem says why a document cannot be read.
	Problem problem
}

type itemState int

const (
	exists itemState = iota + 1
	deleted
	unreadable
	// withoutCollection is a document whose collection is not there. It can have been deleted with it, or its volume is not mounted.
	withoutCollection
	// inDeletedCollection is a document whose collection was deleted, so nobody can say anything about it. The marks say everything.
	inDeletedCollection
)

// problem is an error of the main copy. If IsDamage is set, it was an opendivdb.DamageError about the document ID, or about
// everything with a hash from First to Last if ID is empty. If IsMissing is set, it is about the whole collection, whose files are not there.
type problem struct {
	Text        string
	IsMissing   bool
	IsDamage    bool
	ID          string
	First, Last uint64
}

func problemOf(err error) problem {
	if damage, found := errors.AsType[*opendivdb.DamageError](err); found {
		return problem{Text: err.Error(), IsDamage: true, ID: damage.ID, First: damage.First, Last: damage.Last}
	}
	return problem{Text: err.Error(), IsMissing: errors.Is(err, opendivdb.ErrCollectionMissing)}
}

// inCollection returns the error with the text from the main copy. It is a DamageError if it was one there.
func (p problem) inCollection(collection string) error {
	if !p.IsDamage {
		return errors.New(p.Text)
	}
	damage := &opendivdb.DamageError{Collection: collection, ID: p.ID, First: p.First, Last: p.Last}
	// The text begins with that of the DamageError, which must not be there twice.
	if details, found := strings.CutPrefix(p.Text, damage.Error()); found {
		return fmt.Errorf("%w%s", damage, details)
	}
	return fmt.Errorf("%w: %s", damage, p.Text)
}

func documentItem(document opendivdb.Document) item {
	return item{
		Collection:  document.Collection,
		ID:          document.ID,
		State:       exists,
		Seconds:     document.UpdatedAt.Unix(),
		Nanoseconds: document.UpdatedAt.Nanosecond(),
		Data:        document.Data,
	}
}

func deletedItem(collection, id string) item {
	return item{Collection: collection, ID: id, State: deleted}
}

func itemWithoutCollection(collection, id string) item {
	return item{Collection: collection, ID: id, State: withoutCollection}
}

func itemInDeletedCollection(collection, id string) item {
	return item{Collection: collection, ID: id, State: inDeletedCollection}
}

func unreadableItem(collection, id string, reason error) item {
	return item{Collection: collection, ID: id, State: unreadable, Problem: problemOf(reason)}
}

func (i item) document() opendivdb.Document {
	return opendivdb.Document{
		ID:         i.ID,
		Collection: i.Collection,
		UpdatedAt:  time.Unix(i.Seconds, int64(i.Nanoseconds)).UTC(),
		Data:       json.RawMessage(i.Data),
	}
}

// Messages are encoded with gob, because JSON cannot hold names that are not valid UTF-8 and would change the data.
func writeMessage(writer io.Writer, message any) error {
	if err := gob.NewEncoder(writer).Encode(message); err != nil {
		return fmt.Errorf("sending message: %w", err)
	}
	return nil
}

func readMessage(reader io.Reader, message any) error {
	if err := gob.NewDecoder(reader).Decode(message); err != nil {
		return fmt.Errorf("receiving message: %w", err)
	}
	return nil
}
