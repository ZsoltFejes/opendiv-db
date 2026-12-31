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
