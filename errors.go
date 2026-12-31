package opendivdb

import (
	"errors"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/folder"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/record"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
)

var (
	// ErrNotFound reports that a document or a collection does not exist. A document that was damaged is never reported as this.
	ErrNotFound = shelf.ErrNotFound
	// ErrChanged reports that a document is not the version any more that WriteIfUnchanged was given.
	ErrChanged = errors.New("document was changed in the meantime")
	// ErrInvalidName reports a document ID that is empty, longer than 1,024 bytes or not valid UTF-8, or the name of a collection that is
	// empty, "." or "..", contains a slash, backslash or zero byte, is not valid UTF-8, is too long for the disk, or is reserved. It also
	// reports an OccupiedError.
	ErrInvalidName = folder.ErrInvalidName
	// ErrUnreadable reports documents whose content is damaged. The error is a DamageError, which says which ones.
	ErrUnreadable = shelf.ErrUnreadable
	// ErrWrongKey reports that a database has documents and none of its collections can be opened with the given key.
	// Together with ErrUnavailable, it is only about one collection.
	ErrWrongKey = record.ErrWrongKey
	// ErrInvalidFilter reports a filter, order, limit or start of a query that cannot be applied to a document or at all.
	ErrInvalidFilter = errors.New("invalid filter")
	// ErrCollectionDeleted reports that somebody deleted the collection. It can be used again after Database.RestoreCollection. When the time
	// for that is over and its files were removed, it is like one that never existed.
	ErrCollectionDeleted = folder.ErrDeleted
	// ErrCollectionMissing reports that a collection was there earlier, that nobody deleted it, and that it is not there now, for example
	// because its volume is not mounted. The error is also ErrUnavailable.
	ErrCollectionMissing = folder.ErrMissing
	// ErrListReadable reports that RebuildList changed nothing, because the list of the collections can be read.
	ErrListReadable = register.ErrReadable
	// ErrUnavailable reports a collection that cannot be used, for example because its folder is a link that leads nowhere, or that cannot
	// be changed any more, for example because the drive refused to flush a write. If a write returns it, that write can count after the
	// database is opened again. It also reports that something else is in the place of the folder of the database, for example because its
	// volume was disconnected. Open returns it too if the list of the collections is damaged or missing, see RebuildList.
	ErrUnavailable = shelf.ErrUnavailable
	// ErrInUse reports that a folder is used by another program, or by another Database of this one.
	ErrInUse = disk.ErrInUse
	// ErrClosed reports that the database was closed.
	ErrClosed = errors.New("database is closed")
	// ErrSubscriptionClosed reports that Subscription.Unsubscribe was called. In the package client, it reports every end of a
	// subscription, together with the reason.
	ErrSubscriptionClosed = errors.New("subscription is closed")
)
