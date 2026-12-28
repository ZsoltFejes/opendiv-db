// Package protocol has the messages that the server and its clients exchange. They are sent as JSON over HTTPS.
package protocol

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"unicode/utf8"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

// The paths of the requests. They start with the version of the protocol.
const (
	PingPath        = "/v1/ping"
	CollectionsPath = "/v1/collections"
	DocumentPath    = "/v1/document"
	QueryPath       = "/v1/query"
	SubscribePath   = "/v1/subscribe"
)

// Query says which documents of a collection are wanted. The zero value means all of them.
type Query struct {
	Where   *Filter             `json:"where,omitempty"`
	OrderBy *Order              `json:"order_by,omitempty"`
	After   *opendivdb.Document `json:"after,omitempty"`
	// Limit is a pointer, because a limit of 0 is an error and not the same as none.
	Limit *int `json:"limit,omitempty"`
}

// Filter has the arguments of Collection.Where. Whether they are valid is decided by the server.
type Filter struct {
	Field    string             `json:"field"`
	Operator opendivdb.Operator `json:"operator"`
	Value    Value              `json:"value"`
}

func (f Filter) checkTexts() error {
	return checkFilterTexts(f.Field, string(f.Operator), f.Value.Type, f.Value.Text)
}

// Order has the arguments of Collection.OrderBy. Whether they are valid is decided by the server.
type Order struct {
	Field     string              `json:"field"`
	Direction opendivdb.Direction `json:"direction"`
}

func (o Order) checkTexts() error {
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

// VersionOf returns a text that changes whenever the document is written. It is the SHA-256 of its time and data in
// hexadecimal digits. The time zone does not matter.
func VersionOf(document opendivdb.Document) string {
	content := make([]byte, 0, 16+len(document.Data))
	content = binary.BigEndian.AppendUint64(content, uint64(document.UpdatedAt.Unix()))
	content = binary.BigEndian.AppendUint64(content, uint64(document.UpdatedAt.Nanosecond()))
	content = append(content, document.Data...)
	hash := sha256.Sum256(content)
	return hex.EncodeToString(hash[:])
}
