package replication

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// The backup deletes a document only if the main copy says that it was deleted. The tests in this file are about everything else that keeps
// the main copy from finding a document.

func newSession(t testing.TB, config opendivdb.Config) (*session, *opendivdb.Database) {
	t.Helper()
	database := openDatabase(t, config)
	return &session{Server: newServer(t, database)}, database
}

func TestDamageIsNoDeletion(t *testing.T) {
	folder := t.TempDir()
	session, database := newSession(t, opendivdb.Config{Path: folder})
	for _, id := range []string{"apple", "pear", "plum"} {
		write(t, database, "Fruits", id, 1)
	}
	remove(t, database, "Fruits", "plum")
	damage(t, folder, "Fruits", "apple")
	expectCurrent(t, session, "apple", "Fruits/apple unreadable")
	expectCurrent(t, session, "plum", "Fruits/plum deleted")
	answer, err := session.listAfter(t.Context(), "Fruits", opendivdb.Place{})
	if err != nil || !answer.End || len(answer.Entries) != 1 || len(answer.Damage) != 1 || answer.Damage[0].ID != "apple" {
		t.Errorf("the list is %+v, %v, want the pear and the damaged apple", answer, err)
	}

	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	testdamage.Collection{Folder: filepath.Join(folder, "Fruits")}.DataFiles(t)
	session, database = newSession(t, opendivdb.Config{Path: folder})
	// Nobody knows whether the last one was ever there.
	for _, id := range []string{"apple", "pear", "cherry"} {
		expectCurrent(t, session, id, "Fruits/"+id+" unreadable")
	}
	remove(t, database, "Fruits", "pear")
	expectCurrent(t, session, "pear", "Fruits/pear deleted")
	answer, err = session.listAfter(t.Context(), "Fruits", opendivdb.Place{})
	if err != nil || !answer.End || len(answer.Entries) != 0 || len(answer.Damage) != 1 || answer.Damage[0].ID != "" || answer.Damage[0].Last == 0 {
		t.Errorf("the list is %+v, %v, want only a damaged range", answer, err)
	}
}

func TestUnavailableCollectionIsNoDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		config := opendivdb.Config{Path: folder}
		database := openDatabase(t, config)
		write(t, database, "Fruits", "apple", 1)
		if err := database.Close(); err != nil {
			t.Fatal(err)
		}
		makeUnavailable(t, folder, "Fruits")
		session, _ := newSession(t, config)
		for _, id := range []string{"apple", "never written"} {
			expectCurrent(t, session, id, "Fruits/"+id+" unreadable")
		}
		if answer, err := session.listAfter(t.Context(), "Fruits", opendivdb.Place{}); err != nil || answer.End || answer.Problem == "" {
			t.Errorf("the list is %+v, %v, want a problem", answer, err)
		}
	})
}

func TestClosedDatabaseIsNoDeletion(t *testing.T) {
	session, database := newSession(t, opendivdb.Config{})
	write(t, database, "Fruits", "apple", 1)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if current, _, err := session.currentItem(opendivdb.DocumentName{Collection: "Fruits", ID: "apple"}, everyMark); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("the document is %+v, %v, want ErrClosed", current, err)
	}
	if answer, err := session.listAfter(t.Context(), "Fruits", opendivdb.Place{}); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("the list is %+v, %v, want ErrClosed", answer, err)
	}
	if _, err := session.finish(false); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("an answer without documents ends with %v, want ErrClosed", err)
	}
	if _, err := session.finish(true); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("an answer with documents ends with %v, want ErrClosed", err)
	}
}

// Whatever is behind the end must not look as if it was not there.
func TestEndedListIsNotComplete(t *testing.T) {
	session, database := newSession(t, opendivdb.Config{})
	for _, id := range []string{"apple", "cherry", "pear"} {
		write(t, database, "Fruits", id, 1)
	}
	documents := database.Collection("Fruits").All()
	// endingWith returns the first documents and then an error.
	endingWith := func(reason error) iter.Seq2[opendivdb.Document, error] {
		return func(yield func(opendivdb.Document, error) bool) {
			count := 0
			for document, err := range documents {
				if count++; count == 3 {
					yield(opendivdb.Document{}, reason)
					return
				}
				if !yield(document, err) {
					return
				}
			}
		}
	}
	for _, reason := range []error{opendivdb.ErrUnavailable, syscall.EIO} {
		answer, err := session.listDocuments(t.Context(), opendivdb.Place{}, endingWith(reason))
		if err != nil || answer.End || answer.Problem != reason.Error() || len(answer.Entries) != 0 {
			t.Errorf("a list that ended with %v is %+v, %v", reason, answer, err)
		}
	}
	if answer, err := session.listDocuments(t.Context(), opendivdb.Place{}, endingWith(opendivdb.ErrClosed)); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("a list that ended with ErrClosed is %+v, %v", answer, err)
	}
	// The same with a database that is really closed after the first document.
	closing := func(yield func(opendivdb.Document, error) bool) {
		for document, err := range documents {
			if !yield(document, err) {
				return
			}
			if err := database.Close(); err != nil {
				t.Error(err)
			}
		}
	}
	if answer, err := session.listDocuments(t.Context(), opendivdb.Place{}, closing); !errors.Is(err, opendivdb.ErrClosed) {
		t.Errorf("the list of a database that was closed meanwhile is %+v, %v", answer, err)
	}
}

// takeVolumeAway puts an empty folder in the place of a collection, as if it was a mount point, while the main copy is closed. arrive brings
// the volume back. If isKnown is false, the collection seems not to exist until then.
func (p *pair) takeVolumeAway(t testing.TB, collection string, isKnown bool) (arrive func()) {
	t.Helper()
	place, away := p.moveVolume(t, collection, isKnown)
	return func() {
		t.Helper()
		p.bringVolumeBack(t, place, away)
		time.Sleep(2 * time.Second) // The main copy looks for it once a second.
	}
}

func (p *pair) bringVolumeBack(t testing.TB, place, away string) {
	t.Helper()
	if err := errors.Join(os.Remove(place), os.Rename(away, place)); err != nil {
		t.Fatal(err)
	}
}

// moveVolume leaves an empty folder in the place of a collection, and returns where the collection is. If isKnown is false, the main copy also
// forgets that there was a collection, and only knows that somebody began to create one.
func (p *pair) moveVolume(t testing.TB, collection string, isKnown bool) (place, away string) {
	t.Helper()
	place, away = filepath.Join(p.mainFolder, collection), filepath.Join(t.TempDir(), "volume")
	p.whileClosed(t, func() {
		if err := errors.Join(os.Rename(place, away), os.Mkdir(place, 0o755)); err != nil {
			t.Fatal(err)
		}
		if !isKnown {
			forgetCollections(t, p.mainFolder)
			testdamage.List(t, disk.System{}, p.mainFolder, collection, testdamage.Begun)
		}
	})
	return place, away
}

func TestMissingCollectionIsNoDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 1)
		arrive := both.takeVolumeAway(t, "Fruits", false)
		session := &session{Server: both.server}
		expectCurrent(t, session, "000", "Fruits/000 without collection")
		arrive()
		if current, _, err := session.currentItem(opendivdb.DocumentName{Collection: "Fruits", ID: "000"}, everyMark); err != nil || current.State != exists {
			t.Errorf("with the volume, the document is %+v, %v", current, err)
		}
	})
}

// A main copy that knows its collections says that one is missing. So the backup neither removes nor keeps anything because of it, tells the
// owner, and goes on as soon as the folder is back.
func TestCollectionIsMissingOnMain(t *testing.T) {
	for _, hasFolder := range []bool{true, false} {
		t.Run(fmt.Sprintf("empty folder %t", hasFolder), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 5) // So few that the backup would believe that they were deleted.
				place, away := both.moveVolume(t, "Fruits", true)
				if !hasFolder {
					both.whileClosed(t, func() { removeFolder(t, both.mainFolder, "Fruits") })
				}
				before := contentsOf(t, both.backup.Database())
				both.start(t)
				write(t, both.database, "Herbs", "basil", 1)
				both.nextComparison()
				if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != 5 {
					t.Errorf("the backup has %d documents, %v, want 5", len(documents), err)
				}
				if after := contentsOf(t, both.backup.Database()); len(after) != len(before)+1 {
					t.Errorf("the backup has %v, and had %v", after, before)
				}
				status := both.backup.Status()
				if status.NotCopiedCount != 1 || !strings.Contains(status.NotCopied[0].Reason.Error(), "missing") || len(both.backup.replica.Kept()) != 0 {
					t.Errorf("the status is %+v, want one collection that is missing on the main copy", status)
				}
				if err := os.RemoveAll(place); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(away, place); err != nil {
					t.Fatal(err)
				}
				both.nextComparison()
				both.expectEqual(t)
			})
		})
	}
}

// The volume of a collection can arrive at any moment of a comparison, and then the main copy has the documents that it did not have before.
func TestVolumeArrivesDuringComparison(t *testing.T) {
	for name, reached := range map[string]func(c *comparison) bool{
		"before listing":  func(c *comparison) bool { return len(c.own["Fruits"]) > 0 },
		"before settling": func(c *comparison) bool { return len(c.unsettled) > 0 },
		"before removing": func(c *comparison) bool { return len(c.missing) > 0 },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 5) // So few that the backup would believe that they were deleted.
				arrive := both.takeVolumeAway(t, "Fruits", false)
				steps := both.steps(t)
				steps.until(t, func() bool { return reached(steps.comparison) })
				if steps.comparison.next == nil {
					t.Fatal("the comparison ended too early")
				}
				arrive()
				steps.until(t, never)
				expectEqualCopies(t, both.database, both.backup)
				if name == "before removing" {
					expectOneReport(t, both.backup, "Fruits", "gone on the main copy, with 5 of 5")
				}
				run(t, both.backup)
				synctest.Wait()
				both.expectEqual(t)
				if kept := both.backup.replica.Kept(); len(kept) != 0 {
					t.Errorf("%q are still kept", kept)
				}
			})
		})
	}
}

// The main copy answers the question for many documents in parts.
func TestVolumeArrivesBetweenAnswers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 30)
		write(t, both.database, "Herbs", "basil", 1)
		arrive := both.takeVolumeAway(t, "Fruits", false)
		both.server.limits.answerDocuments = 5
		advance, answers := both.server.advance, 0
		both.server.advance = func() (opendivdb.Position, error) {
			if answers++; answers == 2 {
				arrive()
			}
			return advance()
		}
		both.start(t)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		expectEqualCopies(t, both.database, both.backup)
		time.Sleep(2 * time.Minute) // Since the volume arrived, the backup compares again without waiting for the next regular time.
		synctest.Wait()
		both.expectEqual(t)
	})
}

// A collection that arrives can have documents that nobody ever announced, so the backup must not say that it is up to date before it has
// compared again. Nobody uses the main copy meanwhile, so it must notice the collection itself.
func TestArrivedCollectionIsCompared(t *testing.T) {
	const news = "Fruits/news"
	check := func(t *testing.T, change func(t *testing.T, both *pair) (arrive func()), isComparing bool) {
		synctest.Test(t, func(t *testing.T) {
			both := newCopiedPair(t, 5)
			write(t, both.database, "Fruits", "news", 1)
			arrive := change(t, both)
			rounds := func() int {
				both.backup.board.mutex.Lock()
				defer both.backup.board.mutex.Unlock()
				return both.backup.board.round
			}
			if isComparing {
				steps := both.steps(t)
				steps.until(t, func() bool { return len(steps.comparison.unsettled) > 0 })
				arrive()
				steps.until(t, never)
				steps.compared = true
				time.Sleep(lookInterval) // Usually, a backup asks for changes sooner than the main copy notices the volume.
				noticed := time.Now()
				steps.followChangesNow(t)
				if status := both.backup.Status(); !status.UpToDate.Before(noticed) {
					t.Errorf("the backup says that it is up to date without the documents that arrived: %+v", status)
				}
				both.connection.Interrupt()
				run(t, both.backup)
				synctest.Wait()
			} else {
				both.start(t)
				arrive()
			}
			before := rounds()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			defer cancel()
			if err := both.server.WaitForBackup(ctx); err != nil {
				t.Errorf("WaitForBackup returned %v", err)
			}
			if _, isThere := contentsOf(t, both.backup.Database())[news]; !isThere {
				t.Error("WaitForBackup returned nil before the backup had the documents that arrived")
			}
			time.Sleep(9 * time.Minute) // Comparisons without a reason start after 10 minutes.
			synctest.Wait()
			both.expectEqual(t)
			if count := rounds() - before; count > 1 {
				t.Errorf("the backup compared %d times after the arrival, want once", count)
			}
		})
	}
	for _, isComparing := range []bool{true, false} {
		for _, isKnown := range []bool{true, false} {
			t.Run(fmt.Sprintf("empty folder, known %t, comparing %t", isKnown, isComparing), func(t *testing.T) {
				check(t, func(t *testing.T, both *pair) func() { return both.takeVolumeAway(t, "Fruits", isKnown) }, isComparing)
			})
		}
		t.Run(fmt.Sprintf("link that leads nowhere, comparing %t", isComparing), func(t *testing.T) {
			check(t, func(t *testing.T, both *pair) func() {
				place, target := filepath.Join(both.mainFolder, "Fruits"), filepath.Join(t.TempDir(), "volume")
				both.whileClosed(t, func() {
					if err := errors.Join(os.Rename(place, target+" away"), os.Symlink(target, place)); err != nil {
						t.Fatal(err)
					}
				})
				return func() {
					if err := os.Rename(target+" away", target); err != nil {
						t.Fatal(err)
					}
					time.Sleep(2 * time.Second) // The main copy looks for it once a second.
				}
			}, isComparing)
		})
	}
}

// The main copy looks for the collection before and after it reads. If the volume arrives between the first look and the reading, the
// document can be one that somebody deleted there long ago, or that nobody has read yet.
func TestVolumeArrivesBeforeReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 1)
		arrive := both.takeVolumeAway(t, "Fruits", false)
		fruits := both.database.Collection("Fruits")
		read := func(id string) (opendivdb.Document, error) {
			arrive()
			return fruits.Document(id)
		}
		current, err := itemFrom(opendivdb.DocumentName{Collection: "Fruits", ID: "unknown there"}, fruits.Check, read)
		if err != nil || current.State != withoutCollection {
			t.Errorf("the document is %+v, %v, want one whose collection was missing", current, err)
		}
		if err := fruits.Check(); err != nil {
			t.Fatalf("the volume did not arrive: %v", err)
		}
	})
}

func TestClosedMainCopyDeletesNothing(t *testing.T) {
	for _, isComparing := range []bool{false, true} {
		t.Run(fmt.Sprintf("comparing %t", isComparing), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 5) // So few that the backup would believe that they were deleted.
				both.server.limits.listNames = 1
				both.backup.readTime = -1
				if isComparing {
					both.connection.ChangeConnections(slowly(2000))
				}
				time.Sleep(time.Minute)
				started := time.Now()
				stopServer, _ := both.start(t)
				if status := both.backup.Status(); status.UpToDate.Before(started) != isComparing {
					t.Fatalf("the status is %+v", status)
				}
				if err := both.database.Close(); err != nil {
					t.Fatal(err)
				}
				for range 3 {
					time.Sleep(11 * time.Minute)
					synctest.Wait()
					if contents := contentsOf(t, both.backup.Database()); len(contents) != 6 {
						t.Errorf("the backup has %d documents, want all 6", len(contents))
					}
					if status := both.backup.Status(); status.Problem == nil || !strings.Contains(status.Problem.Error(), opendivdb.ErrClosed.Error()) {
						t.Errorf("the problem is %v, want ErrClosed", status.Problem)
					}
				}
				if err := both.server.WaitForBackup(t.Context()); !errors.Is(err, opendivdb.ErrClosed) || strings.Contains(err.Error(), "yet") {
					t.Errorf("WaitForBackup returned %v, want only ErrClosed", err)
				}
				if err := stopServer(); err != nil {
					t.Fatal(err)
				}
				both.whileClosed(t, func() {})
				both.connection.start(t, both.server)
				time.Sleep(2 * time.Minute)
				synctest.Wait()
				both.expectEqual(t)
			})
		})
	}
}

// The backup reads its documents in parts, and each part must get behind the damaged ones.
func TestDamagedDocumentsInBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 6)
		for _, id := range []string{"000", "002", "003", "005"} {
			damage(t, both.backupFolder, "Fruits", id)
		}
		both.backup.readTime = -1
		both.start(t)
		both.expectEqual(t)
	})
}

// Both sides can have a damage in the same place.
func TestDamageOnBothSides(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 10)
		both.whileClosed(t, func() { testdamage.Collection{Folder: filepath.Join(both.mainFolder, "Fruits")}.DataFiles(t) })
		both.whileBackupIsClosed(t, func() { testdamage.Collection{Folder: filepath.Join(both.backupFolder, "Fruits")}.DataFiles(t) })
		write(t, both.database, "Fruits", "new", 1)
		both.start(t)
		if document, err := both.backup.Database().Collection("Fruits").Document("new"); err != nil {
			t.Errorf("the new document is %+v, %v", document, err)
		}
		status := both.backup.Status()
		if status.NotCopiedCount != 2 || status.Problem != nil {
			t.Fatalf("the status is %+v, want an entry for each side", status)
		}
		main, backup := status.NotCopied[0].Reason.Error(), status.NotCopied[1].Reason.Error()
		if strings.Contains(main, "in the backup") || !strings.Contains(backup, "in the backup") {
			t.Errorf("the reasons are %q and %q", main, backup)
		}
	})
}

// A drive that is full now is a problem of everything, and goes away without a new start of the backup.
func TestReasonsThatStopEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 1) // The backup has used the files already.
		follower := &follower{Backup: both.backup}
		name := opendivdb.DocumentName{Collection: "Fruits", ID: "apple"}
		for number, test := range []struct {
			err   error
			stops bool
		}{
			{syscall.ENOSPC, true},
			{fmt.Errorf("%w: flushing: %w", opendivdb.ErrUnavailable, syscall.ENOSPC), true},
			{opendivdb.ErrClosed, true},
			{fmt.Errorf("%w: %w", opendivdb.ErrIdentity, opendivdb.ErrUnavailable), true},
			{errors.New("unknown"), true},
			{opendivdb.ErrUnavailable, false},
			{&opendivdb.DamageError{Collection: "Fruits", Last: 5}, false},
			{&opendivdb.OccupiedError{Collection: "fruits"}, false},
		} {
			if err := follower.reportUnchanged(name, test.err); (err != nil) != test.stops {
				t.Errorf("%d: %v stopped everything: %t, want %t", number, test.err, err != nil, test.stops)
			}
		}
		if status := both.backup.Status(); status.NotCopiedCount != 3 {
			t.Errorf("the status is %+v, want the document, the collection and a part of it", status)
		}
		// After a failed flush, only a new start helps, so waiting would keep all the other collections from being copied.
		available := makeUnavailable(t, both.backupFolder, "Fruits")
		store(t, both.backup, opendivdb.Document{Collection: "Fruits", ID: "last", Data: []byte("1")})
		time.Sleep(3 * time.Second)
		available()
		if err := follower.reportUnchanged(name, fmt.Errorf("%w: flushing: %w", opendivdb.ErrUnavailable, syscall.ENOSPC)); err != nil {
			t.Errorf("a collection that refuses all changes stopped everything: %v", err)
		}
	})
}
