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
)
