package protocol

import (
	"fmt"
	"strings"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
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

// DocumentsAnswer is the answer to a request for QueryPath.
type DocumentsAnswer struct {
	Documents []opendivdb.Document `json:"documents"`
}
