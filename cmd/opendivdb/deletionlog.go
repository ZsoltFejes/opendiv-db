package main

import (
	"errors"
	"log/slog"
	"sync"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

var deletionMessages = map[opendivdb.MarkState]string{
	opendivdb.MarkDeleted: "a collection was deleted",
	opendivdb.MarkLive:    "a deleted collection was restored",
	opendivdb.MarkGone:    "a deleted collection was removed for ever",
}

// logDeletions returns the function for Config.CollectionChanged of the database in the folder path. The database tries again and again to remove
// files, so only another reason gets a line.
func logDeletions(log *slog.Logger, path string) func(collection string, state opendivdb.MarkState, reason error) {
	var mutex sync.Mutex
	logged := make(map[string]string) // The latest reason of each collection.
	return func(collection string, state opendivdb.MarkState, reason error) {
		mutex.Lock()
		defer mutex.Unlock()
		if state != opendivdb.MarkRemoving {
			delete(logged, collection)
			log.Info(deletionMessages[state], "collection", collection)
			return
		}
		text := databaseFolder{path: path}.withoutPath(errors.New(textWithoutPaths(reason))).Error()
		if logged[collection] != text {
			logged[collection] = text
			log.Warn("the files of a deleted collection could not be removed. The database goes on trying", "collection", collection, "reason", text)
		}
	}
}
