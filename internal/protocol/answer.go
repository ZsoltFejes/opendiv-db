package protocol

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// CollectionsAnswer is the answer to a request for CollectionsPath.
type CollectionsAnswer struct {
	Collections []Collection `json:"collections"`
}

// Collection is an opendivdb.CollectionState on its way to the client.
type Collection struct {
	Name string `json:"name"`
	// Problem says why the collection cannot be used, or is nil.
	Problem *Problem `json:"error,omitempty"`
}

// CollectionOf returns what the client gets for state. No client can ask for a collection whose name is not valid UTF-8. Its
// problem is ErrInvalidName, and the bytes of the name that JSON cannot hold are replaced, so that the others can be listed.
func CollectionOf(state opendivdb.CollectionState) Collection {
	collection, err := Collection{Name: state.Name}, state.Err
	if !utf8.ValidString(state.Name) {
		collection.Name = strings.ToValidUTF8(state.Name, "\ufffd")
		err = fmt.Errorf("%w: collection %q is not valid UTF-8", opendivdb.ErrInvalidName, state.Name)
	}
	if err != nil {
		_, problem := ProblemOf(err)
		collection.Problem = &problem
	}
	return collection
}

// DeletedCollectionsAnswer is the answer to a request for DeletedCollectionsPath.
type DeletedCollectionsAnswer struct {
	Collections []DeletedCollection `json:"deleted_collections"`
}

// DeletedCollection is an opendivdb.DeletedCollection on its way to the client. Go converts one into the other.
type DeletedCollection struct {
	Name      string        `json:"name"`
	DeletedAt time.Time     `json:"deleted_at"`
	TimeLeft  time.Duration `json:"time_left"` // In nanoseconds.
	Documents int           `json:"documents"`
	IsMissing bool          `json:"is_missing"`
}

// DocumentsAnswer is the answer to a request for QueryPath.
type DocumentsAnswer struct {
	Documents []Document `json:"documents"`
}

// DocumentsAnswerOf returns the answer with documents. The two share their data.
func DocumentsAnswerOf(documents []opendivdb.Document) DocumentsAnswer {
	answer := DocumentsAnswer{Documents: make([]Document, 0, len(documents))}
	for _, document := range documents {
		answer.Documents = append(answer.Documents, DocumentOf(document))
	}
	return answer
}

// Restore returns the documents that were given to DocumentsAnswerOf. The result is never nil.
func (a DocumentsAnswer) Restore() []opendivdb.Document {
	documents := make([]opendivdb.Document, 0, len(a.Documents))
	for _, document := range a.Documents {
		documents = append(documents, document.Restore())
	}
	return documents
}
