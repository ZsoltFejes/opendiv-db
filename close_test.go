package opendivdb_test

import (
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func TestCloseEndsEverything(t *testing.T) {
	// The bubble fails the test if a goroutine is left.
	synctest.Test(t, func(t *testing.T) {
		database := open(t, opendivdb.Config{})
		fruits := database.Collection("Fruits")
		write(t, fruits, "apple", 1)
		subscription := subscribe(t, fruits)
		expectResult(t, subscription, "apple")

		var waiting sync.WaitGroup
		for name, wait := range map[string]func() error{
			"Subscription.Next":   func() error { _, err := subscription.Next(t.Context()); return err },
			"a second call of it": func() error { _, err := subscription.Next(t.Context()); return err },
		} {
			waiting.Go(func() {
				if err := wait(); !errors.Is(err, opendivdb.ErrClosed) || errors.Is(err, opendivdb.ErrSubscriptionClosed) {
					t.Errorf("%s returned %v, want ErrClosed", name, err)
				}
			})
		}
		synctest.Wait()
		closeNow(t, database)
		waiting.Wait()
	})
}

func TestNothingWorksAfterClose(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	database := open(t, config)
	fruits := database.Collection("Fruits")
	apple := write(t, fruits, "apple", 1)
	subscription := subscribe(t, fruits)
	write(t, fruits, "pear", 1)
	closeNow(t, database)
	closeNow(t, database) // The second call does nothing.
	before := contents(t, config.Path)

	for name, use := range map[string]func() error{
		"Document":           func() error { _, err := fruits.Document("apple"); return err },
		"a missing one":      func() error { _, err := fruits.Document("cherry"); return err },
		"Documents":          func() error { _, err := fruits.Documents(); return err },
		"Where":              func() error { _, err := fruits.Where("Count", "==", 1).Documents(); return err },
		"All":                func() error { return firstError(fruits) },
		"Write":              func() error { _, err := fruits.Write("apple", 2); return err },
		"WriteIfUnchanged":   func() error { _, err := fruits.WriteIfUnchanged("apple", apple, 2); return err },
		"Delete":             func() error { return fruits.Delete("apple") },
		"a new collection":   func() error { _, err := database.Collection("Herbs").Write("dill", 1); return err },
		"one that is not":    func() error { _, err := database.Collection("Herbs").Documents(); return err },
		"Check":              fruits.Check,
		"Collections":        func() error { _, err := database.Collections(); return err },
		"UnlistedFolders":    func() error { _, err := database.UnlistedFolders(); return err },
		"DeleteCollection":   func() error { return database.DeleteCollection("Fruits") },
		"RestoreCollection":  func() error { return database.RestoreCollection("Fruits") },
		"DeletedCollections": func() error { _, err := database.DeletedCollections(); return err },
		"Subscribe":          func() error { _, err := fruits.Subscribe(); return err },
		"Subscription.Next":  func() error { _, err := subscription.Next(t.Context()); return err },
	} {
		if err := use(); !errors.Is(err, opendivdb.ErrClosed) || errors.Is(err, opendivdb.ErrNotFound) {
			t.Errorf("%s returned %v, want ErrClosed", name, err)
		}
	}
	subscription.Unsubscribe()
	if _, err := subscription.Next(t.Context()); !errors.Is(err, opendivdb.ErrSubscriptionClosed) {
		t.Errorf("after Unsubscribe, Next returned %v, want ErrSubscriptionClosed", err)
	}
	expectUnchanged(t, config.Path, before)
	expectDocument(t, open(t, config), apple)
}

func firstError(collection *opendivdb.Collection) error {
	for _, err := range collection.All() {
		return err
	}
	return nil
}

// All can be going on for long, for example while a server sends the documents, so Close does not wait for it. It must not look as if there
// were no more documents.
func TestCloseDuringAll(t *testing.T) {
	database := open(t, opendivdb.Config{})
	fruits := database.Collection("Fruits")
	for _, id := range []string{"apple", "cherry", "pear"} {
		write(t, fruits, id, 1)
	}
	count, last := 0, error(nil)
	for _, err := range fruits.All() {
		last = err
		if count++; count == 1 {
			closeNow(t, database)
		}
	}
	if count != 2 || !errors.Is(last, opendivdb.ErrClosed) {
		t.Errorf("All ended with %v after %d results, want ErrClosed as the second", last, count)
	}
}

func TestCloseWhileInUse(t *testing.T) {
	config := opendivdb.Config{Path: t.TempDir()}
	for range 20 {
		database := open(t, config)
		fruits := database.Collection("Fruits")
		var users sync.WaitGroup
		last := make([]opendivdb.Document, 8)
		for user := range last {
			users.Go(func() {
				id := string(rune('a' + user))
				for number := 0; ; number++ {
					document, err := fruits.Write(id, number)
					if err == nil {
						last[user] = document
						_, err = fruits.Documents()
					}
					if err != nil {
						if !errors.Is(err, opendivdb.ErrClosed) {
							t.Errorf("user %d got %v, want ErrClosed", user, err)
						}
						return
					}
				}
			})
		}
		write(t, fruits, "z", 1)
		closeNow(t, database)
		users.Wait()
		database = open(t, config)
		for _, document := range last {
			if document.ID != "" {
				expectDocument(t, database, document)
			}
		}
		closeNow(t, database)
	}
}
