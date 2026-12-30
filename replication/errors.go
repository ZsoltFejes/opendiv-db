// Package replication keeps a live backup of an opendiv-db database: a second program, best on another machine, holds a copy
// that has each change usually within a fraction of a second. The program with the main copy uses Server, the other one uses
// Backup.
package replication

import "errors"

var (
	// ErrWrongKey reports that the program at the other end does not have the same key, or is something else.
	ErrWrongKey = errors.New("the other side does not have the same key")
	// ErrIncompatible reports that both sides use versions of the library that cannot talk to each other.
	ErrIncompatible = errors.New("the main copy uses an incompatible version of the library")
	// ErrSafetyStop reports that the backup stopped, because following the main copy would destroy good documents.
	ErrSafetyStop = errors.New("the backup stopped to protect its documents")
	// ErrCollectionMissing reports that the main copy misses a collection. The backup keeps its copy as it is until the owner of the main copy
	// decides.
	ErrCollectionMissing = errors.New("the collection is missing on the main copy, although nobody deleted it there, so the backup keeps " +
		"its copy. Bring the folder of the collection back on the main copy, for example by mounting its volume. If the folder is lost for good, " +
		"stop both programs and put a copy of the folder from the backup in its place. Both need the same encryption key for that. If the " +
		"collection is not needed any more, delete it on the main copy, which also ends the copy in the backup when the time for restoring is over")
)
