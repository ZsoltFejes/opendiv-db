package opendivdb

import (
	"errors"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

var (
	// ErrNotFound reports that a document does not exist.
	ErrNotFound = storage.ErrNotFound
	// ErrInvalidName reports a collection name or document ID that is empty, "." or "..", contains a slash, backslash or
	// zero byte, is too long for the disk, or is reserved.
	ErrInvalidName = storage.ErrInvalidName
	// ErrUnreadable reports a file that is damaged, not a document, encrypted with another key, or holds a document with
	// another ID.
	ErrUnreadable = storage.ErrUnreadable
	// ErrWrongKey reports that a database has documents and none of them can be read with the given key.
	ErrWrongKey = errors.New("documents cannot be read with this key")
	// ErrInvalidFilter reports a filter that cannot be applied to a document or at all.
	ErrInvalidFilter = errors.New("invalid filter")
	// ErrSubscriptionClosed reports that Unsubscribe was called.
	ErrSubscriptionClosed = errors.New("subscription is closed")
)
