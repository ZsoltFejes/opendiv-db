package opendivdb

import (
	"errors"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/storage"
)

var (
	// ErrNotFound reports that a document does not exist.
	ErrNotFound = storage.ErrNotFound
	// ErrChanged reports that a document is not the version any more that WriteIfUnchanged was given.
	ErrChanged = errors.New("document was changed in the meantime")
	// ErrInvalidName reports a collection name or document ID that is empty, "." or "..", contains a slash, backslash or
	// zero byte, is too long for the disk, or is reserved.
	ErrInvalidName = storage.ErrInvalidName
	// ErrUnreadable reports a file that is damaged, not a document, encrypted with another key, or holds a document with
	// another ID.
	ErrUnreadable = storage.ErrUnreadable
	// ErrWrongKey reports that a database has documents and none of them can be read with the given key.
	ErrWrongKey = errors.New("documents cannot be read with this key")
	// ErrInvalidFilter reports a filter, order, limit or start of a query that cannot be applied to a document or at all.
	ErrInvalidFilter = errors.New("invalid filter")
	// ErrReplica reports that a folder belongs to a replica. Only OpenReplica opens it, until Promote is called.
	ErrReplica = errors.New("folder belongs to a replica")
	// ErrNotReplica reports that a folder has something in it that is not a replica.
	ErrNotReplica = errors.New("folder does not belong to a replica")
	// ErrReadOnly reports an attempt to change a document of a replica.
	ErrReadOnly = errors.New("database is read-only")
	// ErrUnavailable reports a collection whose folder cannot be read, or is a link that leads nowhere.
	ErrUnavailable = errors.New("collection is not available")
	// ErrIdentity reports that the identity file of a folder is missing, damaged or from another database. It says which
	// database the folder belongs to, for example after a volume was disconnected.
	ErrIdentity = errors.New("folder cannot be identified")
	// ErrSubscriptionClosed reports that Subscription.Unsubscribe or Changes.Stop was called. In the package client, it
	// reports every end of a subscription, together with the reason.
	ErrSubscriptionClosed = errors.New("subscription is closed")
)
