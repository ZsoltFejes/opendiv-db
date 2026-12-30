package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

const aboutLeftOut = `
What to do about these folders before you start the database:
- Another name: if the folder was renamed, give it its old name back. If there is a folder with that name already, this one can be an old copy,
  so do not put it in the place of the other one. Move it away.
- Another encryption key: if the folder is from another database, move it away. If it is your own collection, the key or the salt is the wrong
  one. Correct that.
- A folder that cannot be read usually belongs to the operating system or to another program, and can stay as it is. If it is your own
  collection, make it readable.
`

const beforeStarting = `
What to check before you start the database:
- Compare the names with what you expect. A collection whose folder is missing or empty is not named here, and nothing reports it any more.
  If you have the folder, put it back.
- Collections that were deleted are in use again if their files are still there.
- If you put a folder back, gave one its old name, made one readable, or corrected the key or the salt, move .opendivdb-collections-1 and
  .opendivdb-collections-2 away, and run "opendivdb rebuild-list" again.
- On the main copy, start the live backup again only when no collection is missing. In the folder of a backup, a collection can be missing:
  "opendivdb backup" copies it again.
`

// rebuildListCommand works for the folder of a main copy and for that of a backup.
func rebuildListCommand(file string, output io.Writer) error {
	loaded, err := loadSettings(file)
	if err != nil {
		return err
	}
	database, err := loaded.forRebuildList(os.LookupEnv)
	if err != nil {
		return err
	}
	folder := databaseFolder{path: filepath.Clean(database().Path)}
	rebuilt, err := opendivdb.RebuildList(database())
	if err != nil {
		return rebuildProblem(err, folder)
	}
	if err := printTo(output, "The list of the collections was written again.\n"+rebuiltNotes(rebuilt, folder)+beforeStarting); err != nil {
		return fmt.Errorf("the list of the collections was written, but the result cannot be shown. To see it, move .opendivdb-collections-1 and "+
			".opendivdb-collections-2 away and try again: %w", err)
	}
	return nil
}

// rebuiltNotes returns what is in the new list of the database in folder, and what is not.
func rebuiltNotes(rebuilt opendivdb.RebuiltList, folder databaseFolder) string {
	var leftOut []string
	for _, state := range rebuilt.LeftOut {
		leftOut = append(leftOut, folder.reasonText(state.Err)) // It begins with the name.
	}
	notes := listing("These collections are in it:", quoted(rebuilt.Collections))
	switch {
	case notes == "" && len(leftOut) == 0:
		return "\nNO collection was found. If database.path is wrong, correct it, and run the command again. Maybe a volume is away.\n"
	case notes == "":
		notes = "\nNO collection is in it.\n"
	case len(leftOut) == 0:
		return notes
	}
	return notes + listing("These folders are NOT in it:", leftOut) + aboutLeftOut
}

// rebuildProblem explains why the list of the database in folder was not rebuilt. Unlike folderProblem, it keeps what the error says around the
// reason, because only that names the collection that is in the way, or says that somebody replaced the folder.
func rebuildProblem(err error, folder databaseFolder) error {
	reason := errors.New(folder.reasonText(err))
	switch {
	case errors.Is(err, opendivdb.ErrListReadable):
		return fmt.Errorf("the folder in database.path was not changed. Only if \"opendivdb rebuild-list\" wrote this list, and you have to run it again, "+
			"for example after a wrong key, move .opendivdb-collections-1 and .opendivdb-collections-2 away first: %w", opendivdb.ErrListReadable)
	case errors.Is(err, opendivdb.ErrInUse):
		return folderProblem(err)
	case errors.Is(err, opendivdb.ErrWrongKey):
		return wrongKeyProblem(reason)
	}
	return unusableFolder(reason)
}
