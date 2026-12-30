// Package protocol has the messages that the server and its clients exchange. They are sent as JSON over HTTPS.
package protocol

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// The paths of the requests. They start with the version of the protocol.
//
// These changes keep the version: another request, another field in an answer that a client can do without, because clients
// ignore fields that they do not know, and another field in a request, because older servers refuse it instead of answering
// something else. Everything else needs a new version, for example another meaning of a field, a field in an answer that a
// client must understand, or another way to calculate VersionOf.
const (
	PingPath               = "/v1/ping"
	CollectionsPath        = "/v1/collections"
	DeletedCollectionsPath = "/v1/deleted-collections"
	CollectionPath         = "/v1/collection"
	RestorePath            = "/v1/restore"
	DocumentPath           = "/v1/document"
	QueryPath              = "/v1/query"
	SubscribePath          = "/v1/subscribe"
)

// SubscriptionType is the Content-Type of the answer to SubscribePath, which has one Message on each line and no end. Clients
// know by it that the answer comes from a server of this project.
const SubscriptionType = "application/x-ndjson"

// The parameters in the URL of a request, which say what it is about. PingPath, CollectionsPath and
// DeletedCollectionsPath have none, DocumentPath has both, and the others only the collection.
const (
	CollectionParameter = "collection"
	IDParameter         = "id"
)

// Query says which documents of a collection are wanted. The zero value means all of them.
type Query struct {
	Where   *Filter `json:"where,omitempty"`
	OrderBy *Order  `json:"order_by,omitempty"`
	After   *Start  `json:"after,omitempty"`
	// Limit is a pointer, because a limit of 0 is an error and not the same as none.
	Limit *int `json:"limit,omitempty"`
}

// check finds broken data in After, which the package also refuses as a start of a query.
func (q Query) check() error {
	if q.After != nil && len(q.After.Data) > 0 && !json.Valid(q.After.Data) {
		return fmt.Errorf("%w: the data of document %q to start after is not valid JSON", opendivdb.ErrInvalidFilter, q.After.ID)
	}
	return nil
}

// Filter has the arguments of Collection.Where. Whether they are valid is decided by the server.
type Filter struct {
	Field    string             `json:"field"`
	Operator opendivdb.Operator `json:"operator"`
	Value    Value              `json:"value"`
}

func (f Filter) check() error {
	return checkFilterTexts(f.Field, string(f.Operator), f.Value.Type, f.Value.Text)
}

// Order has the arguments of Collection.OrderBy. Whether they are valid is decided by the server.
type Order struct {
	Field     string              `json:"field"`
	Direction opendivdb.Direction `json:"direction"`
}

func (o Order) check() error {
	return checkFilterTexts(o.Field, string(o.Direction))
}

func checkFilterTexts(texts ...string) error {
	for _, text := range texts {
		if !utf8.ValidString(text) {
			return fmt.Errorf("%w: a text in it is not valid UTF-8", opendivdb.ErrInvalidFilter)
		}
	}
	return nil
}

// VersionOf returns a text that is the same for two documents only if their names, times and data are the same. The time zone
// does not matter. The text is a SHA-256 in hexadecimal digits.
func VersionOf(document opendivdb.Document) string {
	content := make([]byte, 0, 32+len(document.Collection)+len(document.ID)+len(document.Data))
	// The lengths keep a letter at the end of one name apart from the same letter at the start of the next one.
	for _, name := range []string{document.Collection, document.ID} {
		content = binary.BigEndian.AppendUint64(content, uint64(len(name)))
		content = append(content, name...)
	}
	content = binary.BigEndian.AppendUint64(content, uint64(document.UpdatedAt.Unix()))
	content = binary.BigEndian.AppendUint64(content, uint64(document.UpdatedAt.Nanosecond()))
	content = append(content, document.Data...)
	hash := sha256.Sum256(content)
	return hex.EncodeToString(hash[:])
}

// TagOf returns the version of a document in the form that the HTTP headers ETag and If-Match need.
func TagOf(document opendivdb.Document) string {
	return `"` + VersionOf(document) + `"`
}
