package opendivdb_test

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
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

// expectWaiting fails the test if a call that sends its error to ended has returned.
func expectWaiting(t testing.TB, ended <-chan error, when string) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-ended:
		t.Fatalf("Drained returned %v %s", err, when)
	default:
	}
}

func expectReturned(t testing.TB, ended <-chan error, want error, when string) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-ended:
		if !errors.Is(err, want) {
			t.Errorf("Drained returned %v %s, want %v", err, when, want)
		}
	default:
		t.Errorf("Drained still waits %s", when)
	}
}

func drain(ctx context.Context, changes *opendivdb.Changes) <-chan error {
	ended := make(chan error, 1)
	go func() { ended <- changes.Drained(ctx) }()
	return ended
}

func TestDrained(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		fruits := database.Collection("Fruits")
		write(t, fruits, "before", 1)
		changes := database.WatchChanges()
		defer changes.Stop()
		expectReturned(t, drain(t.Context(), changes), nil, "without a change")

		write(t, fruits, "apple", 1)
		first, second := drain(t.Context(), changes), drain(t.Context(), changes)
		expectWaiting(t, first, "before Next was called")
		expectNames(t, changes, "Fruits/apple")
		expectWaiting(t, first, "before Next was called again")
		late := drain(t.Context(), changes)
		expectWaiting(t, late, "before Next was called again")

		// Changes made after the calls do not matter to them, although Next now returns at once.
		write(t, fruits, "pear", 1)
		expectNames(t, changes, "Fruits/pear")
		for _, ended := range []<-chan error{first, second, late} {
			expectReturned(t, ended, nil, "after Next was called again")
		}
		ended := drain(t.Context(), changes)
		expectWaiting(t, ended, "before Next was called after the second change")
		waiting, cancel := context.WithCancel(t.Context())
		defer cancel()
		go changes.Next(waiting)
		expectReturned(t, ended, nil, "while Next waits for more")
		expectReturned(t, drain(t.Context(), changes), nil, "although nothing changed since")
	})
}

// Whoever calls Next again has dealt with the changes before, even if there is no time left for more.
func TestDrainedByNextThatEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		changes := database.WatchChanges()
		defer changes.Stop()
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		write(t, database.Collection("Fruits"), "apple", 1)
		ended := drain(t.Context(), changes)
		if _, err := changes.Next(cancelled); !errors.Is(err, context.Canceled) {
			t.Errorf("Next returned %v, want Canceled", err)
		}
		expectWaiting(t, ended, "although Next returned no changes")
		expectNames(t, changes, "Fruits/apple")
		if _, err := changes.Next(cancelled); !errors.Is(err, context.Canceled) {
			t.Errorf("Next returned %v, want Canceled", err)
		}
		expectReturned(t, ended, nil, "after Next was called again")
	})
}

func TestDrainedEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		changes := database.WatchChanges()
		write(t, database.Collection("Fruits"), "apple", 1)
		limited, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		started := time.Now()
		if err := changes.Drained(limited); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != time.Minute {
			t.Errorf("Drained returned %v after %v, want DeadlineExceeded after a minute", err, time.Since(started))
		}
		ended := drain(t.Context(), changes)
		expectWaiting(t, ended, "before Next was called")
		changes.Stop()
		expectReturned(t, ended, opendivdb.ErrSubscriptionClosed, "after Stop")
	})
}

// After Stop, nobody knows what else changed.
func TestDrainedAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		changes := open(t, opendivdb.Config{}).WatchChanges()
		changes.Stop()
		expectReturned(t, drain(t.Context(), changes), opendivdb.ErrSubscriptionClosed, "after Stop")
	})
}

// A change that Stop left out must not look like one that Next has returned.
func TestDrainedWhileStopping(t *testing.T) {
	database := open(t, opendivdb.Config{})
	fruits := database.Collection("Fruits")
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for range 5000 {
		// With many at once, a change more often comes in the middle of Stop.
		var watchers [20]*opendivdb.Changes
		var stopping sync.WaitGroup
		for index := range watchers {
			watchers[index] = database.WatchChanges()
		}
		for _, changes := range watchers {
			stopping.Go(changes.Stop)
		}
		if err := fruits.Delete("apple"); err != nil {
			t.Fatal(err)
		}
		for _, changes := range watchers {
			if err := changes.Drained(ended); err == nil {
				t.Fatal("Drained returned nil although Next has not returned the change")
			}
		}
		stopping.Wait()
	}
}
