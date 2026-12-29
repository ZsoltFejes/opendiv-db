package replication

import (
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// Each request is a POST to pathPrefix and the name of the request. The number is the version of the protocol. The body is one
// message, and so is the body of the answer.
const pathPrefix = "/opendivdb/1/"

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
	Session, Collection, After string
}

// listAnswer has all files of a collection whose names come after After, up to and including Through. End says that there are
// none after that. Count is the number of entries, so that a missing one is noticed. Problem says why the collection cannot be
// read, or is empty.
type listAnswer struct {
	After, Through string
	End            bool
	Count          int
	Entries        []listEntry
	Problem        string
}

// listEntry is a file with a document. If the document cannot be read, Problem says why, and there is no ID and fingerprint.
type listEntry struct {
	FileName, ID string
	Fingerprint  [sha256.Size]byte
	Problem      string
}

type fetchRequest struct {
	Session string
	Wanted  []wantedDocument
}

type wantedDocument struct {
	Collection, FileName, ID string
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
	Problem string
}

type itemState int

const (
	exists itemState = iota + 1
	deleted
	unreadable
)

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

func unreadableItem(collection, id, problem string) item {
	return item{Collection: collection, ID: id, State: unreadable, Problem: problem}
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
