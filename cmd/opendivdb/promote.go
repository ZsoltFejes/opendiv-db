package main

import (
	"errors"
	"fmt"
	"io"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// afterPromoting needs the path of the settings file.
const afterPromoting = `The backup is an ordinary database now.

Documents that the log of "opendivdb backup" names as "not copied" at the end are missing, or older than on the main copy.

What to do next:
1. Make sure that the old main copy does not start again. Otherwise there are two databases that differ.
2. Start the database: opendivdb serve --config %q
3. Let the applications connect to this system. They must trust its certificate, which can be another one than before.
4. For a backup, start "opendivdb backup" on another system. If there is a folder of the database already, move it away first,
   and keep it until you have checked the documents here.
`

// promoteCommand returns an error while a backup still runs in the folder.
func promoteCommand(file string, output io.Writer) error {
	loaded, err := loadSettings(file)
	if err != nil {
		return err
	}
	folder, err := loaded.forPromote()
	if err != nil {
		return err
	}
	_, err = opendivdb.Promote(folder)
	if errors.Is(err, opendivdb.ErrNotReplica) {
		return fmt.Errorf("the folder in database.path is not the folder of a backup. If it was one, it is an ordinary database already: %w", opendivdb.ErrNotReplica)
	}
	if err != nil {
		return folderProblem(err)
	}
	return printTo(output, fmt.Sprintf(afterPromoting, loaded.file))
}
