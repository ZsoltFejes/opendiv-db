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
	// ErrNotFound reports that a document does not exist. A document that was damaged is never reported as this.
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
	ErrWrongKey = record.ErrWrongKey
	// ErrInvalidFilter reports a filter, order, limit or start of a query that cannot be applied to a document or at all.
	ErrInvalidFilter = errors.New("invalid filter")
	// ErrReplica reports that a folder belongs to a replica. Only OpenReplica opens it, until Promote is called.
	ErrReplica = errors.New("folder belongs to a replica")
	// ErrNotReplica reports that a folder has something in it that is not a replica.
	ErrNotReplica = errors.New("folder does not belong to a replica")
	// ErrCollectionDeleted reports that somebody deleted the collection. It can be used again after Database.RestoreCollection. When the time
	// for that is over and its files were removed, it is like one that never existed.
	ErrCollectionDeleted = folder.ErrDeleted
	// ErrCollectionMissing reports that a collection was there earlier, that nobody deleted it, and that it is not there now, for example
	// because its volume is not mounted. The error is also ErrUnavailable.
	ErrCollectionMissing = folder.ErrMissing
	// ErrListReadable reports that RebuildList changed nothing, because the list of the collections can be read.
	ErrListReadable = register.ErrReadable
	// ErrReadOnly reports an attempt to change a document of a replica, or to delete or restore one of its collections.
	ErrReadOnly = errors.New("database is read-only")
	// ErrUnavailable reports a collection that cannot be used, for example because its folder is a link that leads nowhere, or that cannot
	// be changed any more, for example because the drive refused to flush a write. If a write returns it, that write can count after the
	// database is opened again. Open, OpenReplica and Promote also return it if the list of the collections is damaged or missing, see
	// RebuildList.
	ErrUnavailable = shelf.ErrUnavailable
	// ErrInUse reports that a folder is used by another program, or by another Database or Replica of this one.
	ErrInUse = disk.ErrInUse
	// ErrClosed reports that the database was closed.
	ErrClosed = errors.New("database is closed")
	// ErrIdentity reports that the identity file of a folder is missing, damaged, from another database or from a newer version of this
	// library. It says which database the folder belongs to, for example after a volume was disconnected.
	ErrIdentity = errors.New("folder cannot be identified")
	// ErrOutdated reports that a replica had no contact with its main copy for more than 30 days, so that it cannot follow it any more. Promote
	// turns it into an ordinary database nevertheless.
	ErrOutdated = errors.New("the backup is outdated and cannot follow the main copy any more")
	// ErrSubscriptionClosed reports that Subscription.Unsubscribe or Changes.Stop was called. In the package client, it
	// reports every end of a subscription, together with the reason.
	ErrSubscriptionClosed = errors.New("subscription is closed")
)
