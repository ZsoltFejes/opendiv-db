package opendivdb_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func expectNames(t testing.TB, changes *opendivdb.Changes, want ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	changed, err := changes.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	slices.SortFunc(changed, func(first, second opendivdb.Change) int {
		return cmp.Or(cmp.Compare(first.Collection, second.Collection), cmp.Compare(first.ID, second.ID))
	})
	got := []string{}
	for _, change := range changed {
		text := change.Collection + "/" + change.ID
		if change.Deleted {
			text += " deleted"
		}
		got = append(got, text)
	}
	if !slices.Equal(got, want) {
		t.Errorf("Next returned %v, want %v", got, want)
	}
}

func TestNextReturnsEachNameOnce(t *testing.T) {
	database := open(t, opendivdb.Config{})
	fruits := database.Collection("Fruits")
	write(t, fruits, "before", 1)
	changes := database.WatchChanges()
	defer changes.Stop()
	for count := range 1000 {
		write(t, fruits, "apple", count)
	}
	if err := fruits.Delete("pear"); err != nil {
		t.Fatal(err)
	}
	write(t, database.Collection("Vegetables"), "leek", 1)
	expectNames(t, changes, "Fruits/apple", "Fruits/pear deleted", "Vegetables/leek")
	write(t, fruits, "apple", 1)
	expectNames(t, changes, "Fruits/apple")
	if _, err := fruits.Write("..", 1); err == nil {
		t.Fatal("Write accepted an invalid name")
	}
	write(t, fruits, "cherry", 1)
	expectNames(t, changes, "Fruits/cherry")
}

func TestWatchersAreIndependent(t *testing.T) {
	database := open(t, opendivdb.Config{})
	first, second := database.WatchChanges(), database.WatchChanges()
	defer second.Stop()
	write(t, database.Collection("Fruits"), "apple", 1)
	expectNames(t, first, "Fruits/apple")
	first.Stop()
	first.Stop()
	write(t, database.Collection("Fruits"), "pear", 1)
	expectNames(t, second, "Fruits/apple", "Fruits/pear")
	if names, err := first.Next(t.Context()); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
		t.Errorf("Next after Stop returned %v, %v, want ErrSubscriptionClosed", names, err)
	}
}

func TestNextWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		changes := database.WatchChanges()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if names, err := changes.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Next returned %v, %v, want DeadlineExceeded", names, err)
		}
		time.AfterFunc(time.Second, func() { write(t, database.Collection("Fruits"), "apple", 1) })
		expectNames(t, changes, "Fruits/apple")
		time.AfterFunc(time.Second, changes.Stop)
		if names, err := changes.Next(t.Context()); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
			t.Errorf("Next returned %v, %v, want ErrSubscriptionClosed", names, err)
		}
	})
}

// A cancelled call must not swallow changes.
func TestCancelledNextKeepsNames(t *testing.T) {
	database := open(t, opendivdb.Config{})
	changes := database.WatchChanges()
	defer changes.Stop()
	write(t, database.Collection("Fruits"), "apple", 1)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if names, err := changes.Next(cancelled); !errors.Is(err, context.Canceled) {
		t.Errorf("Next returned %v, %v, want Canceled", names, err)
	}
	expectNames(t, changes, "Fruits/apple")
}

func TestNextSpellsCollectionAsFolder(t *testing.T) {
	folder := t.TempDir()
	database := open(t, opendivdb.Config{Path: folder})
	changes := database.WatchChanges()
	defer changes.Stop()
	write(t, database.Collection("Fruits"), "apple", 1)
	write(t, database.Collection("fruits"), "apple", 1)
	write(t, database.Collection("fruits"), "Pear", 1)
	if ignoresCase(t, folder) {
		expectNames(t, changes, "Fruits/Pear", "Fruits/apple")
	} else {
		expectNames(t, changes, "Fruits/apple", "fruits/Pear", "fruits/apple")
	}
}

func TestSlowWatcherDoesNotDelayWrites(t *testing.T) {
	database := open(t, opendivdb.Config{})
	changes := database.WatchChanges()
	defer changes.Stop()
	const documents = 1000
	for number := range documents {
		write(t, database.Collection("Fruits"), strconv.Itoa(number), 1)
	}
	names, err := changes.Next(t.Context())
	if err != nil || len(names) != documents {
		t.Errorf("Next returned %d names, %v, want %d", len(names), err, documents)
	}
}

func TestReplicaReportsChanges(t *testing.T) {
	replica := openReplica(t, opendivdb.Config{})
	changes := replica.Database().WatchChanges()
	defer changes.Stop()
	store(t, replica, newDocument("Fruits", "apple", `1`))
	expectNames(t, changes, "Fruits/apple")
	remove(t, replica, "Fruits", "apple")
	expectNames(t, changes, "Fruits/apple deleted")
}

// Only what was deleted through the library counts as deleted. Everything else that is missing was lost.
func TestNextTellsWhatHappenedLast(t *testing.T) {
	database := open(t, opendivdb.Config{})
	fruits := database.Collection("Fruits")
	changes := database.WatchChanges()
	defer changes.Stop()
	deleteFruit := func(id string) {
		if err := fruits.Delete(id); err != nil {
			t.Fatal(err)
		}
	}
	write(t, fruits, "apple", 1)
	deleteFruit("apple")
	deleteFruit("pear")
	write(t, fruits, "pear", 1)
	expectNames(t, changes, "Fruits/apple deleted", "Fruits/pear")
	deleteFruit("pear")
	write(t, fruits, "apple", 1)
	expectNames(t, changes, "Fruits/apple", "Fruits/pear deleted")
}

// Nobody knows which of the two happened last, so the document may have been lost.
func TestDeletedUnderOneOfTwoSpellings(t *testing.T) {
	folder := t.TempDir()
	if !ignoresCase(t, folder) {
		t.Skip("this disk tells letter case apart")
	}
	database := open(t, opendivdb.Config{Path: folder})
	for range 20 { // The order in which the names are looked at is random.
		changes := database.WatchChanges()
		write(t, database.Collection("Fruits"), "apple", 1)
		if err := database.Collection("fruits").Delete("apple"); err != nil {
			t.Fatal(err)
		}
		expectNames(t, changes, "Fruits/apple")
		changes.Stop()
	}
}
