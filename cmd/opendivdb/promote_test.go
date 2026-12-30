package main

import (
	"errors"
	"io/fs"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
)

func TestPromotion(t *testing.T) {
	t.Parallel()
	other := newSystem(t, mainSettings)
	replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: other.data(), EncryptionKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	deletedAt := time.Date(2026, 12, 1, 10, 20, 0, 0, time.UTC)
	var marks []opendivdb.CollectionMark
	for collection, documents := range map[string]int{"Fruits": 2, "Herbs": 0, "Hanging": 1, "Lost": 1, "Kept": 1} {
		for _, id := range []string{"a", "b"}[:documents] {
			if err := replica.Store(opendivdb.Document{Collection: collection, ID: id, UpdatedAt: deletedAt, Data: []byte(`"` + testContent + `"`)}); err != nil {
				t.Fatal(err)
			}
		}
		if collection == "Lost" || collection == "Kept" {
			continue
		}
		marks = append(marks, opendivdb.CollectionMark{Collection: collection, State: opendivdb.MarkDeleted, DeletedAt: deletedAt, Passed: 50 * time.Hour})
	}
	_, err = replica.TakeOver(marks)
	if err != nil {
		t.Fatal(err)
	}
	neverCopied := opendivdb.CollectionMark{Collection: "Nuts", DeletedAt: deletedAt}
	for _, state := range []opendivdb.MarkState{opendivdb.MarkDeleted, opendivdb.MarkLive} {
		neverCopied.State = state
		if _, err := replica.TakeOver([]opendivdb.CollectionMark{neverCopied}); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(err, replica.NoteMissing("Lost", true), replica.Keep("Kept"), replica.Close()); err != nil {
		t.Fatal(err)
	}
	other.changeDeleted(func(name string, entry *register.Entry) {
		if name == "Hanging" {
			entry.State = register.Removing
		}
	})
	promoting := other.start("promote")
	promoting.expectEnd(0)
	_, notes, _ := strings.Cut(promoting.String(), "older than on the main copy.\n")
	notes, _, _ = strings.Cut(notes, "\nWhat to do next:\n") // The notes must be read before the database is started.
	want := `
These collections were deleted. While "opendivdb serve" runs, "opendivdb restore-collection" can bring them back, but not for ever:
the time that has passed counts against database.keep_deleted in the settings file of THIS system. If it is over, "opendivdb serve" removes
the files at once. CHECK THAT SETTING BEFORE YOU START "opendivdb serve". What was written just before the deletion can be missing here.
- "Fruits", deleted on 2026-12-01 10:20 UTC, documents: 2, time passed: 2 days and 2 hours

These collections were deleted too, but there are NO documents of them here. Restoring them here brings nothing back:
- "Herbs", deleted on 2026-12-01 10:20 UTC

These collections were missing on the main copy although nobody had deleted them. This database has what was copied before:
- "Lost"

These collections have documents here that the main copy did not have any more, although the backup never heard that they were deleted:
- "Kept"

These collections were deleted for ever, but their files could not be removed. Nobody can use the names until that is done.
"opendivdb serve" goes on trying, and its log says what is in the way:
- "Hanging"

There is NOTHING of these collections here, because they had no documents, were not copied, or their folder was moved away.
If you have such a folder, put it back before you start the database:
- "Nuts"
`
	if notes != want {
		t.Errorf("the notes are\n%s\nwant\n%s", notes, want)
	}
}

func TestPromotionWithNothingToSay(t *testing.T) {
	var printed strings.Builder
	if err := reportPromotion(&printed, "a.yml", opendivdb.Promotion{}, nil); err != nil || !strings.Contains(printed.String(), "main copy.\n\nWhat to do next:\n1. ") {
		t.Errorf("the command printed %q, %v", printed.String(), err)
	}
}

// The folder can be an ordinary database although something went wrong, and nobody can ask for the promotion again.
func TestPromotionWithError(t *testing.T) {
	var printed strings.Builder
	promotion := opendivdb.Promotion{Deleted: []opendivdb.PromotedDeletion{{Name: "Fruits", Documents: -1}, {Name: "Empty"}}}
	err := reportPromotion(&printed, "a.yml", promotion, &fs.PathError{Op: "open", Path: "/secret", Err: errors.New("drive is full")})
	if err == nil || err.Error() != "the folder is an ordinary database already, but something went wrong: drive is full" {
		t.Errorf("the error is %v", err)
	}
	restorable, empty, _ := strings.Cut(printed.String(), "NO documents")
	if !strings.Contains(restorable, `"Fruits"`) || !strings.Contains(restorable, "documents: unknown") || !strings.Contains(empty, `"Empty"`) {
		t.Errorf("the command printed %q", printed.String())
	}
}
