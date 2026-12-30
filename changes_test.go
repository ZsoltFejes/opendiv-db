package opendivdb

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

func TestStoppedListenerGetsNoNotice(t *testing.T) {
	changes := newChangeNotices()
	changed, stop := changes.listen("Fruits")
	stop()
	changes.announce(DocumentName{Collection: "Fruits", ID: "apple"})
	if len(changed) != 0 {
		t.Error("a stopped listener got a notice")
	}
}

func TestUnsubscribeForgetsListener(t *testing.T) {
	database := openInside(t, disk.System{}, Config{Path: t.TempDir()})
	first, firstErr := database.Collection("Fruits").Subscribe()
	second, secondErr := database.Collection("Fruits").Subscribe()
	if err := errors.Join(firstErr, secondErr); err != nil {
		t.Fatal(err)
	}
	first.Unsubscribe()
	second.Unsubscribe()
	if count := len(database.repository.changes.listeners); count != 0 {
		t.Errorf("%d collections still have listeners", count)
	}
}

func TestNextWithoutNamesWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openInside(t, disk.System{}, Config{Path: t.TempDir()})
		changes := database.WatchChanges()
		// This happens if a document changes between the moment Next sees the flag and the moment it takes the names.
		setFlag(changes.changed)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if names, err := changes.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Next returned %v, %v, want DeadlineExceeded", names, err)
		}
		changes.Stop()
		if count := len(database.repository.changes.watchers); count != 0 {
			t.Errorf("%d stopped watchers still get names", count)
		}
	})
}
