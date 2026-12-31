package opendivdb

import (
	"errors"
	"testing"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
)

func TestStoppedListenerGetsNoNotice(t *testing.T) {
	changes := newChangeNotices()
	changed, stop := changes.listen("Fruits")
	stop()
	changes.announce("Fruits")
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

// Another call can be deleting the document at this moment, and whoever gets no error from Delete can rely on the notice.
func TestDeletingNothingIsAnnounced(t *testing.T) {
	database := openInside(t, disk.System{}, Config{Path: t.TempDir()})
	changed, stop := database.repository.changes.listen("Fruits")
	defer stop()
	expectNotice := func(when string) {
		t.Helper()
		if err := database.Collection("Fruits").Delete("pear"); err != nil {
			t.Fatal(err)
		}
		select {
		case <-changed:
		default:
			t.Errorf("Delete announced nothing %s", when)
		}
	}
	expectNotice("without the collection")
	writeInside(t, database, "Fruits", "apple", 1)
	<-changed
	expectNotice("without the document")
}
