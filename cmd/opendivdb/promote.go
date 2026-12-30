package main

import (
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

// afterPromoting needs the notes about collections, which must be read before the database is started, and the path of the settings file.
const afterPromoting = `The backup is an ordinary database now.

Documents that the log of "opendivdb backup" names as "not copied" at the end are missing, or older than on the main copy.
%s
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
	promotion, err := opendivdb.Promote(folder)
	return reportPromotion(output, loaded.file, promotion, err)
}

// reportPromotion prints what Promote returned for the settings in file, and returns the error that the user gets. A promotion that comes with
// an error is printed too, because nobody can ask for it again.
func reportPromotion(output io.Writer, file string, promotion opendivdb.Promotion, err error) error {
	notes := promotionNotes(promotion)
	if errors.Is(err, opendivdb.ErrNotReplica) {
		return fmt.Errorf("the folder in database.path is not the folder of a backup. If it was one, it is an ordinary database already: %w", opendivdb.ErrNotReplica)
	}
	if err != nil && notes != "" {
		return errors.Join(fmt.Errorf("the folder is an ordinary database already, but something went wrong: %w", withoutPath(err)), printTo(output, notes))
	}
	if err != nil {
		return folderProblem(err)
	}
	return printTo(output, fmt.Sprintf(afterPromoting, notes, file))
}

// promotionNotes returns what the user has to know about collections, or nothing.
func promotionNotes(promotion opendivdb.Promotion) string {
	var restorable, empty []string
	for _, deleted := range promotion.Deleted {
		line := fmt.Sprintf("%q, deleted on %s", deleted.Name, shownTime(deleted.DeletedAt))
		if deleted.IsMissing || deleted.Documents == 0 {
			empty = append(empty, line)
		} else {
			restorable = append(restorable, fmt.Sprintf("%s, %s, time passed: %s", line, shownCount(deleted.Documents), shownDuration(deleted.Passed)))
		}
	}
	return listing(`These collections were deleted. While "opendivdb serve" runs, "opendivdb restore-collection" can bring them back, but not for ever:
the time that has passed counts against database.keep_deleted in the settings file of THIS system. If it is over, "opendivdb serve" removes
the files at once. CHECK THAT SETTING BEFORE YOU START "opendivdb serve". What was written just before the deletion can be missing here.`, restorable) +
		listing("These collections were deleted too, but there are NO documents of them here. Restoring them here brings nothing back:", empty) +
		listing("These collections were missing on the main copy although nobody had deleted them. This database has what is here of them,\n"+
			"which can be nothing:",
			quoted(promotion.Missing)) +
		listing("These collections have documents here that the main copy did not have any more, although the backup never heard that they were deleted.\n"+
			"Only if their folders were lost here and the list of the collections was rebuilt after that, there can be nothing of them:",
			quoted(promotion.Kept)) +
		listing("These collections were deleted for ever, but their files could not be removed. Nobody can use the names until that is done.\n"+
			`"opendivdb serve" goes on trying, and its log says what is in the way:`, quoted(promotion.Blocked)) +
		listing(`There is NOTHING of these collections here. Their folder was moved away or lost, or its volume is away, or they were restored on the main copy
and the backup never had their files. They stay missing, so reading and writing are refused. If you have such a folder, put it back before you
start the database. If it is lost, delete the collection with "opendivdb delete-collection" while "opendivdb serve" runs. Its name can be used
again when the time in database.keep_deleted is over and nothing is left in the place of the folder:`, quoted(promotion.NotHere))
}

// listing returns a paragraph with a line for each entry, or nothing if there are none.
func listing(heading string, entries []string) string {
	if len(entries) == 0 {
		return ""
	}
	return "\n" + heading + "\n- " + strings.Join(entries, "\n- ") + "\n"
}

func quoted(names []string) []string {
	texts := make([]string, 0, len(names))
	for _, name := range names {
		texts = append(texts, strconv.Quote(name))
	}
	return texts
}

func shownTime(moment time.Time) string { return moment.UTC().Format("2006-01-02 15:04 UTC") }

// shownCount is for the number of documents of a deleted collection, which is negative if nobody knows it.
func shownCount(documents int) string {
	if documents < 0 {
		return "documents: unknown"
	}
	return fmt.Sprintf("documents: %d", documents)
}
