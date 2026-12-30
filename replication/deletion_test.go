package replication

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

func deleteCollection(t testing.TB, database *opendivdb.Database, name string) {
	t.Helper()
	if err := database.DeleteCollection(name); err != nil {
		t.Fatal(err)
	}
}

func restoreCollection(t testing.TB, database *opendivdb.Database, name string) {
	t.Helper()
	if err := database.RestoreCollection(name); err != nil {
		t.Fatal(err)
	}
}

func deletedIn(t testing.TB, database *opendivdb.Database) map[string]opendivdb.DeletedCollection {
	t.Helper()
	collections, err := database.DeletedCollections()
	if err != nil {
		t.Fatal(err)
	}
	deleted := make(map[string]opendivdb.DeletedCollection)
	for _, collection := range collections {
		deleted[collection.Name] = collection
	}
	return deleted
}

// expectSameMarks expects that the backup knows what happened to each collection of the main copy.
func (p *pair) expectSameMarks(t testing.TB) {
	t.Helper()
	p.expectMarks(t, func([]opendivdb.CollectionMark, string) bool { return false })
}

// expectMarks does the same, but accepts a collection that is only deleted in the backup if mayBeKept says so for the marks of the main copy.
func (p *pair) expectMarks(t testing.TB, mayBeKept func(marks []opendivdb.CollectionMark, collection string) bool) {
	t.Helper()
	source, err := p.database.Source()
	if err != nil {
		t.Fatal(err)
	}
	marks, _, err := source.Marks()
	if err != nil {
		t.Fatal(err)
	}
	if p.backup.replica.HasNewMarks(marks) {
		t.Errorf("the backup does not have all of the marks %+v", marks)
	}
	main, backup := deletedIn(t, p.database), deletedIn(t, p.backup.Database())
	for name, deleted := range main {
		if !backup[name].DeletedAt.Equal(deleted.DeletedAt) {
			t.Errorf("%s was deleted at %v, and in the backup at %v", name, deleted.DeletedAt, backup[name].DeletedAt)
		}
	}
	for name := range backup {
		if _, isDeleted := main[name]; !isDeleted && !mayBeKept(marks, name) {
			t.Errorf("%s is deleted in the backup, but the deleted collections of the main copy are %v", name, main)
		}
	}
}

// expectSame expects equal documents and marks, and that nothing is reported or kept.
func (p *pair) expectSame(t testing.TB) {
	t.Helper()
	p.expectEqual(t)
	p.expectSameMarks(t)
	if kept, missing := p.backup.replica.Kept(), p.backup.replica.MissingOnMain(); len(kept)+len(missing) != 0 {
		t.Errorf("%q are kept, and %q missing on the main copy", kept, missing)
	}
}

func (p *pair) expectNoFiles(t testing.TB, collection string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(p.backupFolder, collection)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the backup still has files of %s: %v", collection, err)
	}
}

// letTimePass waits until the main copy has removed what was deleted. It counts the time only while it is open.
func letTimePass() {
	time.Sleep(gracePeriod + time.Hour)
	synctest.Wait()
}

func TestDeletionArrivesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		both.start(t)
		for round := range 3 {
			before := time.Now()
			write(t, both.database, "Fruits", "last", round)
			synctest.Wait()
			deleteCollection(t, both.database, "Fruits")
			write(t, both.database, "Herbs", "basil", round)
			synctest.Wait()
			both.expectSame(t)
			if deleted := deletedIn(t, both.backup.Database())["Fruits"]; deleted.Documents != 6 || deleted.IsMissing {
				t.Errorf("the deletion is %+v", deleted)
			}
			restoreCollection(t, both.database, "Fruits")
			write(t, both.database, "Fruits", "new", round)
			synctest.Wait()
			both.expectSame(t)
			if contents := contentsOf(t, both.backup.Database()); !strings.HasSuffix(contents["Fruits/new"], fmt.Sprint(" ", round)) {
				t.Errorf("the backup has %v", contents)
			}
			remove(t, both.database, "Fruits", "new")
			synctest.Wait()
			both.expectSame(t)
			if time.Since(before) != 0 {
				t.Errorf("it took %v", time.Since(before))
			}
		}
	})
}

func TestEndOfGracePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, stopBackup := both.start(t)
		for round := range 2 {
			deleteCollection(t, both.database, "Fruits")
			synctest.Wait()
			stopBoth(t, stopServer, stopBackup)
			time.Sleep(gracePeriod - time.Hour)
			stopServer, stopBackup = both.start(t)
			if files, err := filepath.Glob(filepath.Join(both.backupFolder, "Fruits", "*.data")); err != nil || len(files) == 0 {
				t.Fatalf("the files were removed too early: %v", err)
			}
			time.Sleep(time.Hour + time.Minute)
			synctest.Wait()
			both.expectNoFiles(t, "Fruits")
			both.expectSame(t)
			write(t, both.database, "Fruits", "new", round)
			synctest.Wait()
			both.expectSame(t)
		}
	})
}

// The clock of the backup decides nothing, however long the main copy is away.
func TestBackupRemovesNothingAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, _ := both.start(t)
		deleteCollection(t, both.database, "Fruits")
		synctest.Wait()
		if err := errors.Join(stopServer(), both.database.Close()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * gracePeriod)
		both.database = openDatabase(t, both.mainConfig())
		both.server = newServer(t, both.database)
		both.connection.start(t, both.server)
		restoreCollection(t, both.database, "Fruits")
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		both.expectSame(t)
	})
}

// expectMissed expects that the backup kept a collection that the main copy removed without the backup having heard of the deletion.
func (p *pair) expectMissed(t testing.TB, documents int) {
	t.Helper()
	expectOneReport(t, p.backup, "Fruits", "did not hear of the deletion")
	if files, err := filepath.Glob(filepath.Join(p.backupFolder, "Fruits", "*.data")); err != nil || len(files) == 0 {
		t.Errorf("the backup has no files any more: %v", err)
	}
	if found, err := p.backup.Database().Collection("Fruits").Documents(); documents != len(found) {
		t.Errorf("the backup has %d documents, %v", len(found), err)
	}
	if kept := p.backup.replica.Kept(); !slices.Equal(kept, []string{"Fruits"}) {
		t.Errorf("%q are kept, want Fruits", kept)
	}
}

// While the backup is away, anything can happen to a name. It removes files only if it heard of exactly the deletion that ended meanwhile.
func TestBackupIsAway(t *testing.T) {
	remove := func(t *testing.T, both *pair) {
		deleteCollection(t, both.database, "Fruits")
		letTimePass()
	}
	expectSame := func(t *testing.T, both *pair) { both.expectSame(t) }
	expectGone := func(t *testing.T, both *pair) {
		both.expectSame(t)
		both.expectNoFiles(t, "Fruits")
	}
	expectMissed := func(documents int) func(t *testing.T, both *pair) {
		return func(t *testing.T, both *pair) { both.expectMissed(t, documents) }
	}
	for name, change := range map[string]struct {
		isDeletedBefore bool
		while           func(t *testing.T, both *pair)
		expect          func(t *testing.T, both *pair)
	}{
		"deletion ended": {isDeletedBefore: true, while: func(*testing.T, *pair) { letTimePass() }, expect: expectGone},
		"deletion ended, and there is a new collection": {isDeletedBefore: true, while: func(t *testing.T, both *pair) {
			letTimePass()
			write(t, both.database, "Fruits", "000", "new")
		}, expect: expectSame},
		"deletion ended, and the new collection is deleted": {isDeletedBefore: true, while: func(t *testing.T, both *pair) {
			letTimePass()
			write(t, both.database, "Fruits", "000", "new")
			deleteCollection(t, both.database, "Fruits")
		}, expect: expectGone},
		"restored": {isDeletedBefore: true, while: func(t *testing.T, both *pair) {
			restoreCollection(t, both.database, "Fruits")
		}, expect: expectSame},
		"restored, and another deletion ended": {isDeletedBefore: true, while: func(t *testing.T, both *pair) {
			restoreCollection(t, both.database, "Fruits")
			time.Sleep(time.Second)
			remove(t, both)
		}, expect: expectMissed(0)},
		"deleted": {while: func(t *testing.T, both *pair) {
			deleteCollection(t, both.database, "Fruits")
		}, expect: expectSame},
		"restored, and deleted again": {isDeletedBefore: true, while: func(t *testing.T, both *pair) {
			restoreCollection(t, both.database, "Fruits")
			time.Sleep(time.Second)
			deleteCollection(t, both.database, "Fruits")
		}, expect: expectSame},
		"deleted and restored": {while: func(t *testing.T, both *pair) {
			deleteCollection(t, both.database, "Fruits")
			restoreCollection(t, both.database, "Fruits")
			write(t, both.database, "Fruits", "000", "changed")
		}, expect: expectSame},
		"deletion missed": {while: remove, expect: expectMissed(20)},
		"deletion missed, and there is a new collection": {while: func(t *testing.T, both *pair) {
			remove(t, both)
			write(t, both.database, "Fruits", "000", "new")
		}, expect: func(t *testing.T, both *pair) {
			both.expectKept(t, 20, "19 of 20 documents are missing on the main copy")
		}},
		"deletion missed, and the new collection is deleted": {while: func(t *testing.T, both *pair) {
			remove(t, both)
			write(t, both.database, "Fruits", "000", "new")
			deleteCollection(t, both.database, "Fruits")
		}, expect: expectSame},
	} {
		for _, isOpenedAgain := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, main copy opened again %t", name, isOpenedAgain), func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					both := newCopiedPair(t, 20)
					stopServer, stopBackup := both.start(t)
					if change.isDeletedBefore {
						deleteCollection(t, both.database, "Fruits")
						synctest.Wait()
					}
					stopBoth(t, stopServer, stopBackup)
					both.whileBackupIsClosed(t, func() { change.while(t, both) })
					if isOpenedAgain {
						both.whileClosed(t, func() {})
					}
					write(t, both.database, "Herbs", "basil", 1)
					both.start(t)
					change.expect(t, both)
					both.nextComparison()
					change.expect(t, both)
				})
			})
		}
	}
}

// A restored collection of which the backup never had anything is missing there, until the backup is rebuilt.
func TestBackupNeverHadTheDocuments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		deleteCollection(t, both.database, "Fruits")
		_, stop := both.start(t)
		both.expectSame(t)
		if deleted := deletedIn(t, both.backup.Database())["Fruits"]; deleted.Documents != -1 || !deleted.IsMissing {
			t.Errorf("the deletion is %+v", deleted)
		}
		restoreCollection(t, both.database, "Fruits")
		synctest.Wait()
		expectOneReport(t, both.backup, "Fruits", "in the backup: ")
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		both.rebuildBackup(t)
		run(t, both.backup)
		synctest.Wait()
		both.expectSame(t)
		if _, err := both.backup.Database().Collection("Fruits").Document("apple"); err != nil {
			t.Error(err)
		}
	})
}

// A deletion ends every report about the collection, and what the backup kept can be restored. When the collection is gone, that ends too.
func TestDeletionOfKeptAndDamagedCollections(t *testing.T) {
	for name, spoil := range map[string]func(t *testing.T, both *pair){
		"kept": func(t *testing.T, both *pair) { both.lose(t, 15, false) },
		"kept with damage": func(t *testing.T, both *pair) {
			if err := both.backup.replica.Keep("Fruits"); err != nil {
				t.Fatal(err)
			}
			both.damageBackup(t)
		},
		"damage on the main copy": func(t *testing.T, both *pair) {
			both.whileClosed(t, func() { damage(t, both.mainFolder, "Fruits", "003") })
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 20)
				spoil(t, both)
				stopServer, stopBackup := both.start(t)
				both.nextComparison()
				status, kept := both.backup.Status(), both.backup.replica.Kept()
				if status.NotCopiedCount == 0 {
					t.Fatalf("the status is %+v, want a problem", status)
				}
				deleteCollection(t, both.database, "Fruits")
				synctest.Wait()
				both.expectEqual(t)
				both.expectSameMarks(t)
				both.nextComparison()
				both.expectEqual(t)
				if after := both.backup.replica.Kept(); !slices.Equal(kept, after) {
					t.Errorf("%q were kept, and now %q", kept, after)
				}
				restoreCollection(t, both.database, "Fruits")
				both.nextComparison()
				if status := both.backup.Status(); status.NotCopiedCount == 0 {
					t.Error("the problem is not reported any more")
				}
				deleteCollection(t, both.database, "Fruits")
				synctest.Wait()
				stopBoth(t, stopServer, stopBackup)
				letTimePass()
				both.start(t)
				both.expectNoFiles(t, "Fruits")
				both.expectSame(t)
			})
		})
	}
}

// The main copy misses a collection: its folder is away, but it is in the list. Only its owner can say what is right.
func TestMissingCollection(t *testing.T) {
	expectMissing := func(t *testing.T, both *pair) {
		t.Helper()
		status := both.backup.Status()
		if status.NotCopiedCount != 1 || !errors.Is(status.NotCopied[0].Reason, ErrCollectionMissing) || status.NotCopied[0].Collection != "Fruits" {
			t.Errorf("the status is %+v, want ErrCollectionMissing for Fruits", status)
		}
		if missing := both.backup.replica.MissingOnMain(); !slices.Equal(missing, []string{"Fruits"}) || len(both.backup.replica.Kept()) != 0 {
			t.Errorf("%q are missing, and %q kept", missing, both.backup.replica.Kept())
		}
		if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != 20 {
			t.Errorf("the backup has %d documents, %v", len(documents), err)
		}
	}
	for name, end := range map[string]func(t *testing.T, both *pair, bringBack func()){
		"comes back": func(t *testing.T, both *pair, bringBack func()) {
			bringBack()
			both.nextComparison()
			both.expectSame(t)
			remove(t, both.database, "Fruits", "003") // One deleted document is no loss.
			both.nextComparison()
			both.expectSame(t)
		},
		"is deleted": func(t *testing.T, both *pair, _ func()) {
			deleteCollection(t, both.database, "Fruits")
			synctest.Wait()
			both.expectSame(t)
			if deleted := deletedIn(t, both.backup.Database())["Fruits"]; deleted.Documents != 20 {
				t.Errorf("the backup has %+v", deleted)
			}
			letTimePass()
			if files, _ := filepath.Glob(filepath.Join(both.backupFolder, "Fruits", "*.data")); len(files) != 0 {
				t.Errorf("the backup still has %q", files)
			}
		},
		"is deleted and restored": func(t *testing.T, both *pair, _ func()) {
			deleteCollection(t, both.database, "Fruits")
			synctest.Wait()
			restoreCollection(t, both.database, "Fruits")
			both.nextComparison()
			expectMissing(t, both)
		},
	} {
		for _, hasFolder := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, empty folder %t", name, hasFolder), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					both := newCopiedPair(t, 20)
					place, away := both.moveVolume(t, "Fruits", true)
					if !hasFolder {
						both.whileClosed(t, func() { removeFolder(t, both.mainFolder, "Fruits") })
					}
					_, stopBackup := both.start(t)
					expectMissing(t, both)
					if err := stopBackup(); err != nil {
						t.Fatal(err)
					}
					both.whileBackupIsClosed(t, func() {})
					if missing := both.backup.replica.MissingOnMain(); !slices.Equal(missing, []string{"Fruits"}) {
						t.Errorf("after a new start, %q are missing", missing)
					}
					run(t, both.backup)
					both.nextComparison()
					expectMissing(t, both)
					end(t, both, func() {
						if !hasFolder {
							if err := os.Mkdir(place, 0o755); err != nil {
								t.Fatal(err)
							}
						}
						both.bringVolumeBack(t, place, away)
					})
				})
			})
		}
	}
}

// The folder of a collection can disappear while the main copy uses it. Its documents are not single problems then.
func TestCollectionGoesMissingWhileItIsUsed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, _ := both.start(t)
		if err := stopServer(); err != nil {
			t.Fatal(err)
		}
		for number := range 5 {
			write(t, both.database, "Fruits", fmt.Sprint("new ", number), 1)
		}
		time.Sleep(time.Minute) // Everything is flushed.
		if err := os.Rename(filepath.Join(both.mainFolder, "Fruits"), filepath.Join(t.TempDir(), "away")); err != nil {
			t.Fatal(err)
		}
		both.connection.start(t, both.server)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		status := both.backup.Status()
		if status.NotCopiedCount != 1 || !errors.Is(status.NotCopied[0].Reason, ErrCollectionMissing) || status.NotCopied[0].ID != "" {
			t.Errorf("the status is %+v, want only that the collection is missing", status)
		}
	})
}

// moveFromBackup leaves an empty folder in the place of Fruits in the backup, and returns where the collection is.
func (p *pair) moveFromBackup(t testing.TB) (place, away string) {
	t.Helper()
	place, away = filepath.Join(p.backupFolder, "Fruits"), filepath.Join(t.TempDir(), "volume")
	if err := errors.Join(os.Rename(place, away), os.Mkdir(place, 0o755)); err != nil {
		t.Fatal(err)
	}
	return place, away
}

// The backup misses a collection. It follows the others, and copies nothing into the place in which the volume can be again.
func TestBackupReportsItsMissingCollection(t *testing.T) {
	for name, isRunning := range map[string]bool{"at the start": false, "while it runs": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 20)
				var place string
				if isRunning {
					both.start(t)
					place, _ = both.moveFromBackup(t)
				} else {
					both.whileBackupIsClosed(t, func() { place, _ = both.moveFromBackup(t) })
					both.start(t)
				}
				write(t, both.database, "Fruits", "new", 1)
				write(t, both.database, "Orders", "first", 1)
				for range 2 {
					both.nextComparison() // It also notices that the folder of an open collection is gone.
					expectOneReport(t, both.backup, "Fruits", "in the backup: ")
					expectOneReport(t, both.backup, "Fruits", "Collections can only be deleted on the main copy. If there is no folder to bring back, "+howToRebuild)
					if status := both.backup.Status(); status.NotCopiedCount == 1 && !errors.Is(status.NotCopied[0].Reason, opendivdb.ErrCollectionMissing) {
						t.Errorf("the reason is %v, want ErrCollectionMissing", status.NotCopied[0].Reason)
					}
				}
				if _, err := both.backup.Database().Collection("Orders").Document("first"); err != nil {
					t.Errorf("the other collection was not followed: %v", err)
				}
				if entries, err := os.ReadDir(place); err != nil || len(entries) != 0 {
					t.Errorf("the folder of the missing collection has %v, %v", entries, err)
				}
			})
		})
	}
}

// A volume can arrive in the backup at any time, and what changed meanwhile is copied.
func TestVolumeOfBackupComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		var place, away string
		both.whileBackupIsClosed(t, func() { place, away = both.moveFromBackup(t) })
		both.start(t)
		write(t, both.database, "Fruits", "new", 1)
		remove(t, both.database, "Fruits", "000")
		synctest.Wait()
		expectOneReport(t, both.backup, "Fruits", "in the backup: ")
		both.bringVolumeBack(t, place, away)
		both.nextComparison()
		both.nextComparison()
		both.expectEqual(t)
	})
}

// deleteWithVolumeAway deletes Fruits, which the backup takes over. Before the time for restoring is over, the backup stops, and an empty
// folder takes the place of the files.
func (p *pair) deleteWithVolumeAway(t testing.TB, place, away string) {
	t.Helper()
	stopServer, stopBackup := p.start(t)
	deleteCollection(t, p.database, "Fruits")
	synctest.Wait()
	stopBoth(t, stopServer, stopBackup)
	p.whileBackupIsClosed(t, func() {
		if err := errors.Join(os.Rename(place, away), os.Mkdir(place, 0o755)); err != nil {
			t.Fatal(err)
		}
	})
	letTimePass()
}

// If the backup cannot remove the files of an earlier collection, nothing may get between them. The owner learns why, and it goes on alone.
func TestRemovalInBackupIsBlocked(t *testing.T) {
	for _, isMadeAgain := range []bool{true, false} {
		t.Run(fmt.Sprintf("made again %t", isMadeAgain), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 20)
				place, away := filepath.Join(both.backupFolder, "Fruits"), filepath.Join(t.TempDir(), "away")
				both.deleteWithVolumeAway(t, place, away)
				if isMadeAgain {
					write(t, both.database, "Fruits", "new", 1)
				}
				both.start(t)
				write(t, both.database, "Herbs", "basil", 1)
				for range 2 {
					both.nextComparison()
					expectOneReport(t, both.backup, "Fruits", "in the backup: ")
					if kept := both.backup.replica.Kept(); len(kept) != 0 {
						t.Errorf("%q are kept", kept)
					}
				}
				both.bringVolumeBack(t, place, away)
				if isMadeAgain {
					write(t, both.database, "Fruits", "newer", 1)
				}
				both.nextComparison()
				both.expectSame(t)
				if !isMadeAgain {
					both.expectNoFiles(t, "Fruits")
				}
			})
		})
	}
}

// Nothing may be missing if the backup promotes after a deletion, and the time goes on where it was.
func TestPromoteAfterDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, stopBackup := both.start(t)
		deleteCollection(t, both.database, "Fruits")
		time.Sleep(10 * time.Hour)
		stopBoth(t, stopServer, stopBackup)
		if err := both.backup.Close(); err != nil {
			t.Fatal(err)
		}
		promotion, err := opendivdb.Promote(both.backupFolder)
		if err != nil || len(promotion.Deleted) != 1 || promotion.Deleted[0].Documents != 20 {
			t.Fatalf("Promote returned %+v, %v", promotion, err)
		}
		promoted := openDatabase(t, opendivdb.Config{Path: both.backupFolder, KeepDeleted: gracePeriod})
		left := deletedIn(t, promoted)["Fruits"].TimeLeft
		if wanted := gracePeriod - 10*time.Hour; left < wanted || left > wanted+15*time.Minute {
			t.Errorf("the collection can be restored for %v, want about %v", left, wanted)
		}
		restoreCollection(t, promoted, "Fruits")
		if documents, err := promoted.Collection("Fruits").Documents(); err != nil || len(documents) != 20 {
			t.Errorf("the restored collection has %d documents, %v", len(documents), err)
		}
	})
}

// A main copy from before a deletion must not take back what the backup has heard since.
func TestMainCopyFromBeforeDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		if err := both.database.Close(); err != nil {
			t.Fatal(err)
		}
		earlier := copyFolder(t, both.mainFolder)
		both.openAgain(t)
		stopServer, stopBackup := both.start(t)
		deleteCollection(t, both.database, "Fruits") // There is no other change.
		synctest.Wait()
		both.expectSame(t)
		stopBoth(t, stopServer, stopBackup)
		both.serveInstead(t, earlier)
		both.expectSafetyStop(t, "restored to an earlier state")
	})
}

// openAgain opens the main copy after a test has closed it.
func (p *pair) openAgain(t testing.TB) {
	t.Helper()
	p.database = openDatabase(t, p.mainConfig())
	p.server = newServer(t, p.database)
}

// An answer about a collection needs its latest mark, and nothing else.
func TestAnswersNeedTheMarks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		write(t, database, "Fruits", "apple", 1)
		write(t, database, "Herbs", "basil", 1)
		_, client := connected(t, newServer(t, database))
		requests := map[string]func(collection, id string) error{
			"list": func(collection, _ string) error {
				_, err := client.list(t.Context(), collection, opendivdb.Place{})
				return err
			},
			"fetch": func(collection, id string) error {
				_, err := client.fetch(t.Context(), []wantedDocument{{Collection: collection, ID: id}})
				return err
			},
			"names": func(collection, _ string) error {
				if _, err := client.collections(t.Context()); collection == "Fruits" { // The names are about all collections.
					return err
				}
				return nil
			},
		}
		for _, change := range []func(){
			func() { deleteCollection(t, database, "Fruits") }, func() { restoreCollection(t, database, "Fruits") },
		} {
			change()
			for name, request := range requests {
				if err := request("Fruits", "apple"); !errors.Is(err, errNewMarks) {
					t.Errorf("%s returned %v, want errNewMarks", name, err)
				}
				if err := request("Herbs", "basil"); err != nil {
					t.Errorf("%s about another collection returned %v", name, err)
				}
			}
			if answer, err := client.changes(t.Context(), 0, true); err != nil || !answer.NeedsMarks {
				t.Errorf("changes returned %+v, %v", answer, err)
			}
			learnMarks(t, client)
			for name, request := range requests {
				if err := request("Fruits", "apple"); err != nil {
					t.Errorf("with the marks, %s returned %v", name, err)
				}
			}
			if answer, err := client.changes(t.Context(), 0, false); err != nil || answer.NeedsMarks {
				t.Errorf("with the marks, changes returned %+v, %v", answer, err)
			}
		}
	})
}

// However many collections are deleted, the documents of the others arrive, and none is left out.
func TestChangesOfOtherCollections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		names := []string{"Fruits", "Herbs", "Nuts", "Zoo"}
		for _, name := range names {
			write(t, database, name, "first", 1)
		}
		_, client := connected(t, newServer(t, database))
		for _, name := range names {
			write(t, database, name, "last", 1)
			synctest.Wait() // The changes come in this order.
		}
		expect := func(after uint64, needsMarks, more bool, want ...string) uint64 {
			t.Helper()
			answer, err := client.changes(t.Context(), after, false)
			if err != nil || answer.NeedsMarks != needsMarks || answer.More != more || !answer.Known {
				t.Errorf("changes returned %+v, %v, want new marks %t and more %t", answer, err, needsMarks, more)
			}
			expectItems(t, answer.Items, want...)
			return answer.Last
		}
		deleteCollection(t, database, "Herbs")
		last := expect(0, true, true, "Fruits/last=1")
		learnMarks(t, client)
		deleteCollection(t, database, "Nuts")
		last = expect(last, true, true, "Herbs/last in deleted collection")
		last = expect(last, true, true)
		learnMarks(t, client)
		expect(last, false, false, "Nuts/last in deleted collection", "Zoo/last=1")
	})
}

// A collection can be deleted, and another one be created, while an answer is read.
func TestAnswerWithChangeInTheMiddle(t *testing.T) {
	database := openDatabase(t, opendivdb.Config{})
	write(t, database, "Fruits", "apple", 1)
	session := &session{Server: newServer(t, database)}
	revision, _, err := session.source.MarksRevision()
	if err != nil {
		t.Fatal(err)
	}
	isNewer, err := session.whileMarkIsKnown("Fruits", revision, func(opendivdb.CollectionMark) error {
		deleteCollection(t, database, "Fruits")
		return errors.New("reading failed because of that")
	})
	if !isNewer || err != nil {
		t.Errorf("after a deletion in the middle, the mark is newer: %t, %v", isNewer, err)
	}
	isNewer, err = session.whileMarkIsKnown("Fruits", revision, func(opendivdb.CollectionMark) error {
		t.Error("the answer was read")
		return nil
	})
	if !isNewer || err != nil {
		t.Errorf("after a deletion before, the mark is newer: %t, %v", isNewer, err)
	}
	isNewer, err = session.whileMarkIsKnown("Fruits", revision+1, func(mark opendivdb.CollectionMark) error {
		if mark.State != opendivdb.MarkDeleted {
			t.Errorf("the mark is %+v", mark)
		}
		return nil
	})
	if isNewer || err != nil {
		t.Errorf("with the mark, it is newer: %t, %v", isNewer, err)
	}
}

// Whoever waits for the backup before a switch-over must not learn of a deleted collection that is there again.
func TestWaitForBackupIncludesMarks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		_, client := connected(t, server)
		write(t, database, "Fruits", "apple", 1)
		synctest.Wait()
		askAfter(t, client, 0, true, true) // It returns at once, because there is a change.
		askAfter(t, client, 1, true, true)
		expectWaited(t, waitForBackup(t.Context(), server), "for a backup that has everything")
		deleteCollection(t, database, "Fruits")
		waiting := waitForBackup(t.Context(), server)
		expectStillWaiting(t, waiting, "before the backup has heard of the deletion")
		if answer, err := client.changes(t.Context(), 1, true); err != nil || !answer.NeedsMarks {
			t.Errorf("changes returned %+v, %v", answer, err)
		}
		expectStillWaiting(t, waiting, "before the backup has asked for the marks")
		learnMarks(t, client)
		expectStillWaiting(t, waiting, "before the backup has stored the marks")
		if answer, err := client.changes(t.Context(), 1, false); err != nil || !answer.Known {
			t.Errorf("changes returned %+v, %v", answer, err)
		}
		expectWaited(t, waiting, "after the backup has stored the marks")
	})
}

func TestWaitForBackupDuringDeletion(t *testing.T) {
	for _, bytesPerSecond := range []int{100, 1000} {
		synctest.Test(t, func(t *testing.T) {
			both := newCopiedPair(t, 20)
			both.connection.ChangeConnections(slowly(bytesPerSecond))
			both.connection.start(t, both.server)
			run(t, both.backup)
			time.Sleep(20 * time.Minute)
			for range 3 {
				write(t, both.database, "Fruits", "last", 1)
				ended := waitForBackup(t.Context(), both.server)
				time.Sleep(100 * time.Millisecond)
				deleteCollection(t, both.database, "Fruits")
				if err := errors.Join(both.server.WaitForBackup(t.Context()), <-ended); err != nil {
					t.Fatal(err)
				}
				both.expectSameMarks(t)
				restoreCollection(t, both.database, "Fruits")
				write(t, both.database, "Fruits", "after", 1)
				if err := both.server.WaitForBackup(t.Context()); err != nil {
					t.Fatal(err)
				}
				expectEqualCopies(t, both.database, both.backup)
				both.expectSameMarks(t)
			}
		})
	}
}

// The main copy must not raise its counter for marks that are not new for the backup, or a copy of it in the same state could not be used.
func TestKnownMarksRaiseNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.start(t)
		deleteCollection(t, both.database, "Fruits")
		synctest.Wait()
		_, before := both.backup.replica.Position()
		for range 3 {
			both.nextComparison()
		}
		if _, after := both.backup.replica.Position(); after != before {
			t.Errorf("the position was %+v and is %+v", before, after)
		}
		deleteCollection(t, both.database, "Herbs")
		synctest.Wait()
		if _, after := both.backup.replica.Position(); after == before {
			t.Error("a new mark did not raise the position")
		}
	})
}

func (s steps) takeTurn(t testing.TB) {
	t.Helper()
	synctest.Wait()
	if _, err := s.turn(t.Context(), false); err != nil {
		t.Fatal(err)
	}
}

// drive goes on like Run until the comparison is complete and all changes were copied.
func (s steps) drive(t testing.TB) {
	t.Helper()
	synctest.Wait()
	for turns, failures := 0, 0; ; turns++ {
		if s.comparison == nil && s.compared && !s.behind && turns > 0 {
			return
		}
		if s.comparison == nil && !s.compared && time.Now().Before(s.nextComparison) {
			time.Sleep(time.Until(s.nextComparison))
		}
		if _, err := s.turn(t.Context(), false); err != nil {
			if failures++; failures > 3 {
				t.Fatal(err)
			}
			s.behind = true
		}
		if turns > 10_000 {
			t.Fatal("it does not end")
		}
	}
}

// Whatever a comparison is doing, a deletion, a restoration or another collection with the same name can come. The comparison has a damaged
// part to repair, documents that are missing on the main copy, others to fetch, and lists of several parts.
func TestMarksDuringEveryStep(t *testing.T) {
	for name, change := range map[string]struct {
		do func(t *testing.T, both *pair, steps steps)
		// every is more than 1 where only some of the steps are tried, because a day has many writes.
		every int
		// isMissed says that the backup does not hear of a deletion before it is final.
		isMissed bool
	}{
		"deleted": {every: 1, do: func(t *testing.T, both *pair, _ steps) { deleteCollection(t, both.database, "Fruits") }},
		"deleted and restored": {every: 1, do: func(t *testing.T, both *pair, _ steps) {
			deleteCollection(t, both.database, "Fruits")
			restoreCollection(t, both.database, "Fruits")
		}},
		"deleted, and later restored": {every: 1, do: func(t *testing.T, both *pair, _ steps) {
			deleteCollection(t, both.database, "Fruits")
			go func() {
				time.Sleep(time.Second)
				_ = both.database.RestoreCollection("Fruits")
			}()
		}},
		"another one": {every: 5, do: func(t *testing.T, both *pair, steps steps) {
			deleteCollection(t, both.database, "Fruits")
			steps.takeTurn(t)
			letTimePass()
			write(t, both.database, "Fruits", "000", "new")
		}},
		"gone": {every: 5, do: func(t *testing.T, both *pair, steps steps) {
			deleteCollection(t, both.database, "Fruits")
			steps.takeTurn(t)
			letTimePass()
		}},
		"gone, and missed": {every: 5, isMissed: true, do: func(t *testing.T, both *pair, _ steps) {
			deleteCollection(t, both.database, "Fruits")
			letTimePass()
		}},
	} {
		for _, missing := range []int{3, 15} {
			t.Run(fmt.Sprintf("%s, %d missing", name, missing), func(t *testing.T) {
				t.Parallel()
				start := &preparedPair{prepare: func(t testing.TB, both *pair) {
					both.copied(t, 20)
					both.damageBackup(t)
					both.lose(t, missing, false)
					for number := range 5 {
						write(t, both.database, "Fruits", fmt.Sprint("new ", number), 1)
					}
				}}
				every := change.every
				if missing == 15 { // Most steps are the same.
					every *= 3
				}
				for step, isDone := 0, false; !isDone; step += every {
					synctest.Test(t, func(t *testing.T) {
						both := start.open(t)
						both.server.limits.listNames, both.server.limits.answerDocuments = 4, 2
						both.backup.readTime = -1
						steps := both.steps(t)
						count := 0
						steps.until(t, func() bool { count++; return count > step })
						if isDone = steps.comparison.next == nil; isDone {
							if step < 10 && every < 10 {
								t.Errorf("the comparison had only %d steps", step)
							}
							return
						}
						before := contentsOf(t, both.backup.Database())
						change.do(t, both, steps)
						steps.drive(t)
						time.Sleep(2 * time.Second)
						steps.drive(t)
						if change.isMissed {
							if after := contentsOf(t, both.backup.Database()); !maps.Equal(after, before) {
								t.Errorf("after step %d, the backup has %v, and before it had %v", step, after, before)
							}
							if kept := both.backup.replica.Kept(); !slices.Equal(kept, []string{"Fruits"}) {
								t.Errorf("after step %d, %q are kept", step, kept)
							}
							return
						}
						both.expectSameMarks(t)
						if kept := both.backup.replica.Kept(); len(kept) == 0 {
							expectEqualCopies(t, both.database, both.backup)
							if status := both.backup.Status(); status.NotCopiedCount != 0 {
								t.Errorf("after step %d, the status is %+v", step, status)
							}
						} else if name == "another one" || name == "gone" || missing == 3 {
							t.Errorf("after step %d, %q are kept", step, kept)
						}
						if t.Failed() {
							t.Fatalf("it failed after step %d", step)
						}
					})
				}
			})
		}
	}
}

// breakingConnection breaks when it has been used a number of times.
type breakingConnection struct {
	net.Conn
	// left is how often it can still be used.
	left *atomic.Int64
}

func (c breakingConnection) use() error {
	if c.left.Add(-1) >= 0 {
		return nil
	}
	return errors.Join(net.ErrClosed, c.Close())
}

func (c breakingConnection) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	return count, errors.Join(err, c.use())
}

func (c breakingConnection) Write(content []byte) (int, error) {
	if err := c.use(); err != nil {
		return 0, err
	}
	return c.Conn.Write(content)
}

// The connection breaks at each message, and one of the programs can start again then. Later, everything is as if nothing happened.
func TestInterruptedMarks(t *testing.T) {
	for name, change := range map[string]func(t testing.TB, both *pair){
		"deleted": func(t testing.TB, both *pair) { deleteCollection(t, both.database, "Fruits") },
		"another one, and one restored": func(t testing.TB, both *pair) {
			deleteCollection(t, both.database, "Fruits")
			restoreCollection(t, both.database, "Herbs")
			letTimePass()
			write(t, both.database, "Fruits", "000", "new")
		},
	} {
		start := &preparedPair{prepare: func(t testing.TB, both *pair) {
			both.copied(t, 5)
			deleteCollection(t, both.database, "Herbs")
			stopServer, stopBackup := both.start(t)
			stopBoth(t, stopServer, stopBackup)
			change(t, both)
		}}
		kinds := []string{"nothing", "server", "main copy", "backup"}
		for first, again := range kinds {
			t.Run(name+", new start of "+again, func(t *testing.T) {
				t.Parallel()
				// All kinds together break it at each place.
				for uses, isDone := first, false; !isDone; uses += len(kinds) {
					synctest.Test(t, func(t *testing.T) {
						both := start.open(t)
						// The first connection breaks, and there is no other one until somebody has started again.
						var left atomic.Int64
						left.Store(int64(uses))
						both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn {
							return breakingConnection{Conn: ordinary, left: &left}
						})
						stopServer, stopBackup := both.connection.start(t, both.server), run(t, both.backup)
						synctest.Wait()
						isDone = left.Load() >= 0
						if isDone && uses < 20 {
							t.Errorf("the connection was used only %d times", uses)
						}
						switch again {
						case "server":
							if err := stopServer(); err != nil {
								t.Fatal(err)
							}
							both.connection.start(t, both.server)
						case "main copy":
							if err := stopServer(); err != nil {
								t.Fatal(err)
							}
							both.whileClosed(t, func() {})
							both.connection.start(t, both.server)
						case "backup":
							if err := stopBackup(); err != nil {
								t.Fatal(err)
							}
							both.whileBackupIsClosed(t, func() {})
							run(t, both.backup)
						}
						both.connection.ChangeConnections(nil)
						both.connection.Interrupt()
						time.Sleep(3 * time.Minute)
						synctest.Wait()
						both.expectSame(t)
						if t.Failed() {
							t.Fatalf("it failed after %d uses", uses)
						}
					})
				}
			})
		}
	}
}

// Requests that are not from a comparison must not make the server believe that the backup compares.
func TestMarksAreNoComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		server.limits.rememberedChanges = 1
		_, client := connected(t, server)
		write(t, database, "Fruits", "apple", 1)
		write(t, database, "Fruits", "pear", 1)
		synctest.Wait()
		askAfter(t, client, 0, false, false)
		learnMarks(t, client)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		waiting := waitForBackup(ctx, server)
		askAfter(t, client, 2, true, true)
		expectStillWaiting(t, waiting, "although the backup has not compared")
	})
}

// The marks can be taken over in part before the first step fails, and the main copy can restore a collection before the next attempt.
func TestFirstStepFailsAfterPartOfTheMarks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		steps := both.steps(t)
		steps.comparison = newComparison(steps.follower)
		steps.leave("Fruits")
		interrupted, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := steps.turn(interrupted, false); !errors.Is(err, context.Canceled) {
			t.Fatalf("the interrupted step returned %v", err)
		}
		for !steps.compared {
			if _, err := steps.turn(t.Context(), false); err != nil {
				t.Fatal(err)
			}
		}
		expectEqualCopies(t, both.database, both.backup)
	})
}

// The backup can have a collection that is newer than what the main copy deleted, if the list of the main copy was lost.
func TestDocumentsOfDeletedCollectionStay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		store(t, both.backup, write(t, both.database, "Fruits", "apple", 1))
		steps := both.steps(t)
		deleteCollection(t, both.database, "Fruits")
		learnMarks(t, steps.client)
		answer, err := steps.client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", ID: "apple"}})
		if err != nil || len(answer.Items) != 1 || answer.Items[0].State != inDeletedCollection {
			t.Fatalf("fetching returned %+v, %v", answer, err)
		}
		if err := steps.applyItem(answer.Items[0]); err != nil {
			t.Fatal(err)
		}
		if _, found := contentsOf(t, both.backup.Database())["Fruits/apple"]; !found {
			t.Error("the backup removed the document")
		}
	})
}

// The revisions begin again in each session, so the same number can stand for other marks.
func TestMarksBelongToSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		stop := both.connection.start(t, both.server)
		client := both.connection.client(t, testKey)
		connectClient(t, client)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		both.connection.start(t, both.server)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		if _, err := client.collections(t.Context()); !errors.Is(err, errNewMarks) {
			t.Errorf("asking with the marks of an earlier session returned %v, want errNewMarks", err)
		}
	})
}

// What was written while the files of the earlier collection could not be removed is copied as soon as they are.
func TestSameNameAfterBlockedRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		place, away := filepath.Join(both.backupFolder, "Fruits"), filepath.Join(t.TempDir(), "away")
		both.deleteWithVolumeAway(t, place, away)
		write(t, both.database, "Fruits", "new", 1)
		write(t, both.database, "Herbs", "basil", 1)
		both.start(t)
		synctest.Wait()
		expectOneReport(t, both.backup, "Fruits", "in the backup: ")
		both.bringVolumeBack(t, place, away)
		deleteCollection(t, both.database, "Herbs")
		time.Sleep(time.Minute)
		synctest.Wait()
		both.expectSame(t)
	})
}

// collectionLists returns the files with the list of the main copy, by their paths. putBack writes them again.
func (p *pair) collectionLists(t testing.TB) map[string][]byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(p.mainFolder, ".opendivdb-collections-*"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("there is no list: %v", err)
	}
	lists := make(map[string][]byte)
	for _, path := range paths {
		if lists[path], err = os.ReadFile(path); err != nil {
			t.Fatal(err)
		}
	}
	return lists
}

func putBack(t testing.TB, lists map[string][]byte) {
	t.Helper()
	for path, content := range lists {
		if err := os.WriteFile(path, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// The list of the main copy can be lost, and somebody can put an earlier one back, which still knows the end of another deletion with the name.
// Meanwhile, the main copy can lose documents. Nothing of that is a deletion.
func TestEarlierListIsPutBack(t *testing.T) {
	for name, lose := range map[string]func(t *testing.T, both *pair){
		"documents lost": func(t *testing.T, both *pair) { both.lose(t, 15, false) },
		"collection damaged": func(t *testing.T, both *pair) {
			both.whileClosed(t, func() { testdamage.Collection{Folder: filepath.Join(both.mainFolder, "Fruits")}.DataFiles(t) })
		},
		"folder missing": func(t *testing.T, both *pair) {
			both.whileClosed(t, func() { removeFolder(t, both.mainFolder, "Fruits") })
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				write(t, both.database, "Fruits", "old", 1)
				deleteCollection(t, both.database, "Fruits")
				letTimePass()
				both.copied(t, 20)
				var lists map[string][]byte
				both.whileClosed(t, func() {
					lists = both.collectionLists(t)
					forgetCollections(t, both.mainFolder)
				})
				expectAll := func() {
					t.Helper()
					both.nextComparison()
					if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != 20 {
						t.Errorf("the backup has %d documents, %v", len(documents), err)
					}
					if status := both.backup.Status(); status.NotCopiedCount == 0 {
						t.Errorf("the status is %+v, want a problem", status)
					}
				}
				lose(t, both)
				stopServer, stopBackup := both.start(t)
				expectAll()
				stopBoth(t, stopServer, stopBackup)
				both.whileClosed(t, func() { putBack(t, lists) })
				both.start(t)
				expectAll()
			})
		})
	}
}

// A blocked removal is tried again with each comparison, and that is nothing new which an earlier state of the main copy does not have.
func TestBlockedRemovalRaisesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.deleteWithVolumeAway(t, filepath.Join(both.backupFolder, "Fruits"), filepath.Join(t.TempDir(), "away"))
		stopServer, stopBackup := both.start(t)
		_, before := both.backup.replica.Position()
		both.nextComparison()
		both.nextComparison()
		if _, after := both.backup.replica.Position(); after != before {
			t.Errorf("the position was %+v and is %+v", before, after)
		}
		stopBoth(t, stopServer, stopBackup)
		if err := both.backup.Close(); err != nil {
			t.Fatal(err)
		}
		promotion, err := opendivdb.Promote(both.backupFolder)
		if err != nil || !slices.Equal(promotion.Blocked, []string{"Fruits"}) || len(promotion.Deleted) != 0 {
			t.Errorf("Promote returned %+v, %v, want Fruits as blocked", promotion, err)
		}
	})
}

// This is what ErrCollectionMissing advises if the folder is lost for good.
func TestFolderIsCopiedFromBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.whileClosed(t, func() { removeFolder(t, both.mainFolder, "Fruits") })
		stopServer, stopBackup := both.start(t)
		expectOneReport(t, both.backup, "Fruits", "put a copy of the folder from the backup in its place")
		stopBoth(t, stopServer, stopBackup)
		both.whileBackupIsClosed(t, func() {
			both.whileClosed(t, func() {
				err := os.CopyFS(filepath.Join(both.mainFolder, "Fruits"), os.DirFS(filepath.Join(both.backupFolder, "Fruits")))
				if err != nil {
					t.Fatal(err)
				}
			})
		})
		both.start(t)
		both.nextComparison()
		both.expectSame(t)
		if documents, err := both.database.Collection("Fruits").Documents(); err != nil || len(documents) != 20 {
			t.Errorf("the main copy has %d documents, %v", len(documents), err)
		}
	})
}

// A document can still be in the list of changes when its collection is gone for ever. That deletes nothing in a backup which has the
// collection.
func TestChangeInCollectionThatIsGone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{KeepDeleted: gracePeriod})
		session := &session{Server: newServer(t, database)}
		write(t, database, "Fruits", "apple", 1)
		remove(t, database, "Fruits", "apple")
		deleteCollection(t, database, "Fruits")
		expectCurrent(t, session, "apple", "Fruits/apple in deleted collection")
		letTimePass()
		expectCurrent(t, session, "apple", "Fruits/apple in deleted collection")
	})
}

// If the files can be removed after all, the backup has the latest deletion before it asks for more changes. Otherwise, WaitForBackup would say
// too early that it has everything.
func TestDeletionAfterBlockedRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		place, away := filepath.Join(both.backupFolder, "Fruits"), filepath.Join(t.TempDir(), "away")
		both.deleteWithVolumeAway(t, place, away)
		write(t, both.database, "Fruits", "new", 1)
		deleteCollection(t, both.database, "Fruits")
		steps := both.steps(t)
		both.bringVolumeBack(t, place, away)
		if err := steps.takeMarks(t.Context()); err != nil {
			t.Fatal(err)
		}
		steps.followChangesNow(t)
		both.expectSameMarks(t)
	})
}

// If the main copy lost its list after a removal, it knows nothing of the deletion that the backup took over. When another collection gets the
// name, its documents must not be missing in a backup that says that it has everything.
func TestNewCollectionAfterLostList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, stopBackup := both.start(t)
		deleteCollection(t, both.database, "Fruits")
		synctest.Wait()
		stopBoth(t, stopServer, stopBackup)
		letTimePass()
		both.whileClosed(t, func() { forgetCollections(t, both.mainFolder) })
		both.connection.ChangeConnections(slowly(1000)) // Each step takes some time.
		both.start(t)
		if err := both.server.WaitForBackup(t.Context()); err != nil {
			t.Fatal(err)
		}
		written := time.Now()
		write(t, both.database, "Fruits", "new", 1)
		expectNew := func(when string) {
			t.Helper()
			if _, err := both.backup.Database().Collection("Fruits").Document("new"); err != nil {
				t.Errorf("%s, the backup does not have the document: %v", when, err)
			}
		}
		waiting := waitForBackup(t.Context(), both.server)
		for !both.backup.Status().UpToDate.After(written) {
			time.Sleep(10 * time.Millisecond)
		}
		expectNew("when it is up to date")
		if err := <-waiting; err != nil {
			t.Error(err)
		}
		expectNew("after WaitForBackup")
	})
}

// WaitForBackup can return before the backup is up to date again, and must have the same meaning then.
func TestWaitForBackupAfterLostList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, stopBackup := both.start(t)
		deleteCollection(t, both.database, "Fruits")
		synctest.Wait()
		stopBoth(t, stopServer, stopBackup)
		letTimePass()
		both.whileClosed(t, func() { forgetCollections(t, both.mainFolder) })
		both.connection.ChangeConnections(slowly(1000))
		both.start(t)
		if err := both.server.WaitForBackup(t.Context()); err != nil {
			t.Fatal(err)
		}
		write(t, both.database, "Fruits", "new", 1)
		if err := both.server.WaitForBackup(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := both.backup.Database().Collection("Fruits").Document("new"); err != nil {
			t.Errorf("the backup does not have the document: %v", err)
		}
	})
}

// While a removal is blocked, no document of the new collection can be stored. The backup must not ask for that all the time.
func TestBlockedRemovalMakesFewRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.deleteWithVolumeAway(t, filepath.Join(both.backupFolder, "Fruits"), filepath.Join(t.TempDir(), "away"))
		write(t, both.database, "Fruits", "new", 1)
		const enough = 1 << 40
		var left atomic.Int64
		left.Store(enough)
		both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return breakingConnection{Conn: ordinary, left: &left} })
		both.start(t)
		time.Sleep(time.Minute)
		synctest.Wait()
		left.Store(enough)
		write(t, both.database, "Fruits", "newer", 1)
		time.Sleep(time.Minute)
		synctest.Wait()
		if uses := enough - left.Load(); uses > 50 {
			t.Errorf("the connection was used %d times", uses)
		}
		expectOneReport(t, both.backup, "Fruits", "in the backup: ")
	})
}

// A list from the time of a deletion is put back when another collection has the name already, which the backup has too.
func TestListWithEarlierDeletionIsPutBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		stopServer, stopBackup := both.start(t)
		deleteCollection(t, both.database, "Fruits")
		synctest.Wait()
		stopBoth(t, stopServer, stopBackup)
		var lists map[string][]byte
		both.whileClosed(t, func() { lists = both.collectionLists(t) })
		letTimePass()
		for number := range 4 {
			write(t, both.database, "Fruits", fmt.Sprint("newer ", number), 1)
		}
		stopServer, stopBackup = both.start(t)
		both.expectSame(t)
		stopBoth(t, stopServer, stopBackup)
		both.whileClosed(t, func() { putBack(t, lists) })
		stopServer, stopBackup = both.start(t)
		both.expectSameMarks(t) // It is deleted again, and nobody can tell yet which collection that means.
		stopBoth(t, stopServer, stopBackup)
		letTimePass()
		both.start(t)
		both.nextComparison()
		both.expectMissed(t, 0)
	})
}

// The new collection can also have a similar name. On some drives, it can only be stored when the files of the earlier one are gone.
func TestSimilarNameAfterRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		steps := both.steps(t)
		steps.until(t, never)
		steps.comparison, steps.compared, steps.nextComparison = nil, true, time.Now().Add(1000*time.Hour)
		deleteCollection(t, both.database, "Fruits")
		steps.takeTurn(t)
		steps.takeTurn(t)
		letTimePass()
		write(t, both.database, "fruits", "new", 1)
		started := time.Now()
		steps.takeTurn(t)
		steps.drive(t)
		if time.Since(started) != 0 {
			t.Errorf("the document was copied after %v", time.Since(started))
		}
		expectEqualCopies(t, both.database, both.backup)
		if status := both.backup.Status(); status.NotCopiedCount != 0 {
			t.Errorf("the status is %+v", status)
		}
	})
}
