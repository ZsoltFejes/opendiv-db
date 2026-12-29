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

// changesRequest asks for the changes after the last one that the backup has stored. If there are none and Wait is set, the
// answer comes when there is one or after a while. A backup sets Wait only while it does not compare, from which the server
// concludes that it has every document, see arrivals.
type changesRequest struct {
	Session string
	After   uint64
	Wait    bool
}

// changesAnswer has the current version of each document that changed after a number, and Last is the number of the last one in
// it. If the names after the number are not known any more, Known is false, there are no items, and Last is the latest number.
type changesAnswer struct {
	Known    bool
	Items    []item
	Last     uint64
	More     bool
	Position opendivdb.Position
}

type collectionsRequest struct {
	Session string
}

// collectionsAnswer has the names of all collections, also of those that cannot be read.
type collectionsAnswer struct {
	Names []string
}

type listRequest struct {
	Session, Collection string
	After               opendivdb.Place
}

// listAnswer has the documents of a collection behind After, up to and including Through. End says that there are none after
// that. Damage says which documents and ranges cannot be read. A range is in each answer that has a part of it. Count is the
// number of entries and damages, so that a missing one is noticed.
//
// Problem says why the collection cannot be read, or is empty. IsGone says that there is no such collection. With either, the answer has
// nothing else, so nobody can take it for the end of a list.
type listAnswer struct {
	After, Through opendivdb.Place
	End            bool
	Count          int
	Entries        []listEntry
	Damage         []problem
	Problem        string
	IsGone         bool
}

type listEntry struct {
	ID          string
	Fingerprint [sha256.Size]byte
}

// fetchRequest asks for at most mostWanted documents.
type fetchRequest struct {
	Session string
	Wanted  []wantedDocument
}

type wantedDocument struct {
	Collection, ID string
}

// fetchAnswer has items for the first documents of the request, as many as fit into one answer.
type fetchAnswer struct {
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
)

// problem is an error of the main copy. If IsDamage is set, it was an opendivdb.DamageError about the document ID, or about
// everything with a hash from First to Last if ID is empty.
type problem struct {
	Text        string
	IsDamage    bool
	ID          string
	First, Last uint64
}

func problemOf(err error) problem {
	if damage, found := errors.AsType[*opendivdb.DamageError](err); found {
		return problem{Text: err.Error(), IsDamage: true, ID: damage.ID, First: damage.First, Last: damage.Last}
	}
	return problem{Text: err.Error()}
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
