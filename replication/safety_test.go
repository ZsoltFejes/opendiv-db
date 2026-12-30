package replication

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

// copyFolder makes a copy of a folder, as somebody would do to keep an earlier state.
func copyFolder(t testing.TB, folder string) string {
	t.Helper()
	copied := filepath.Join(t.TempDir(), "copy")
	if err := os.CopyFS(copied, os.DirFS(folder)); err != nil {
		t.Fatal(err)
	}
	return copied
}

// serveInstead lets another folder take the place of the main copy.
func (p *pair) serveInstead(t testing.TB, folder string) {
	t.Helper()
	if err := p.database.Close(); err != nil {
		t.Fatal(err)
	}
	p.mainFolder = folder
	p.database = openDatabase(t, opendivdb.Config{Path: folder})
	p.server = newServer(t, p.database)
	p.connection.start(t, p.server)
}

// expectSafetyStop checks that Run ends and nothing in the folder of the backup was changed.
func (p *pair) expectSafetyStop(t testing.TB, reason string) {
	t.Helper()
	before := filesIn(t, p.backupFolder)
	for attempt := range 2 { // A new start does not help.
		started := time.Now()
		if err := p.backup.Run(t.Context()); !errors.Is(err, ErrSafetyStop) || !strings.Contains(err.Error(), reason) || time.Since(started) != 0 {
			t.Errorf("attempt %d: Run returned %v after %v, want ErrSafetyStop because %s", attempt, err, time.Since(started), reason)
		}
		if status := p.backup.Status(); !errors.Is(status.Problem, ErrSafetyStop) || status.Connected {
			t.Errorf("attempt %d: the status is %+v", attempt, status)
		}
	}
	expectSameFiles(t, before, filesIn(t, p.backupFolder))
}

func stopBoth(t testing.TB, stopServer, stopBackup func() error) {
	t.Helper()
	if err := errors.Join(stopBackup(), stopServer()); err != nil {
		t.Fatal(err)
	}
}

func TestOtherMainCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		stopServer, stopBackup := both.start(t)
		stopBoth(t, stopServer, stopBackup)
		both.serveInstead(t, t.TempDir())
		write(t, both.database, "Fruits", "pear", 1)
		both.expectSafetyStop(t, "not the database")
	})
}

// The program with the main copy starts, but its volume is not there, so it creates a new database.
func TestMainCopyWithoutItsVolume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		stopServer, stopBackup := both.start(t)
		stopBoth(t, stopServer, stopBackup)
		both.serveInstead(t, t.TempDir())
		both.expectSafetyStop(t, "not the database")
	})
}

func TestRestoredMainCopy(t *testing.T) {
	for _, usedAgain := range []bool{false, true} {
		t.Run(fmt.Sprintf("used again %t", usedAgain), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				write(t, both.database, "Fruits", "apple", 1)
				stopServer, stopBackup := both.start(t)
				earlier := copyFolder(t, both.mainFolder)
				write(t, both.database, "Fruits", "pear", 1)
				synctest.Wait()
				both.expectEqual(t)
				stopBoth(t, stopServer, stopBackup)

				both.serveInstead(t, earlier)
				if usedAgain {
					// The counter of the main copy goes on and passes that of the backup.
					another := both.connection.backup(t, opendivdb.Config{}, testKey)
					stop := run(t, another)
					for number := range 5 {
						write(t, both.database, "Fruits", fmt.Sprint("after ", number), 1)
						synctest.Wait()
					}
					if err := stop(); err != nil {
						t.Fatal(err)
					}
				}
				both.expectSafetyStop(t, "earlier state")
			})
		})
	}
}

// While a program is replaced by a new one, both can run for a moment. Only one of them has the database then.
func TestOldProgramStillRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		stopServer, _ := both.start(t)
		both.expectEqual(t)
		if _, err := opendivdb.Open(opendivdb.Config{Path: both.mainFolder}); !errors.Is(err, opendivdb.ErrInUse) {
			t.Errorf("opening the main copy again returned %v, want ErrInUse", err)
		}
		if _, err := OpenBackup(opendivdb.Config{Path: both.backupFolder}, "main.example:7400", testKey); !errors.Is(err, opendivdb.ErrInUse) {
			t.Errorf("opening the backup again returned %v, want ErrInUse", err)
		}
		write(t, both.database, "Fruits", "pear", 1)
		synctest.Wait()
		both.expectEqual(t)
		if err := stopServer(); err != nil {
			t.Fatal(err)
		}
		both.whileClosed(t, func() {})
		write(t, both.database, "Fruits", "plum", 1)
		both.connection.start(t, both.server)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// A main copy that is restored to a state that the backup never went beyond has nothing to lose.
func TestRestoredToTheSameState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		stopServer, stopBackup := both.start(t)
		stopBoth(t, stopServer, stopBackup)
		same := copyFolder(t, both.mainFolder)
		both.serveInstead(t, same)
		write(t, both.database, "Fruits", "pear", 1)
		run(t, both.backup)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// If the backup had documents from a later position than it recorded, a restored main copy would not be recognised.
func TestPositionIsRecordedBeforeStoring(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		steps := both.steps(t)
		steps.until(t, never)
		write(t, both.database, "Fruits", "apple", 1)
		steps.followChangesNow(t)
		write(t, both.database, "Fruits", "pear", 1)
		synctest.Wait()
		// The file can still be read, but not changed.
		file := filepath.Join(both.backupFolder, ".opendivdb-identity")
		if err := os.Chmod(file, 0o444); err != nil {
			t.Fatal(err)
		}
		if opened, err := os.OpenFile(file, os.O_RDWR, 0); err == nil {
			opened.Close()
			t.Skip("this user can write everywhere")
		}
		if _, err := steps.followChanges(t.Context(), false); err == nil {
			t.Error("the position was not recorded, but there was no error")
		}
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 1 {
			t.Errorf("without recording the position, the backup stored something: %v", contents)
		}
	})
}

// copied lets the backup copy a number of documents of Fruits and one of Herbs, and ends both sides.
func (p *pair) copied(t testing.TB, count int) {
	t.Helper()
	for number := range count {
		write(t, p.database, "Fruits", fmt.Sprintf("%03d", number), number)
	}
	write(t, p.database, "Herbs", "mint", 1)
	stopServer, stopBackup := p.start(t)
	p.expectEqual(t)
	stopBoth(t, stopServer, stopBackup)
}

// lose lets the main copy lose the first documents without a notice, or everything that it knows about the collection. The server must not run.
func (p *pair) lose(t testing.TB, count int, folderToo bool) {
	t.Helper()
	if folderToo {
		p.whileClosed(t, func() { loseCollection(t, p.mainFolder, "Fruits") })
		return
	}
	for number := range count {
		remove(t, p.database, "Fruits", fmt.Sprintf("%03d", number))
	}
}

// expectKept checks that the backup still has count documents of Fruits, says why, and follows Herbs.
func (p *pair) expectKept(t testing.TB, count int, numbers ...string) {
	t.Helper()
	documents, err := p.backup.Database().Collection("Fruits").Documents()
	if err != nil || len(documents) != count {
		t.Errorf("the backup has %d documents, %v, want %d", len(documents), err, count)
	}
	if _, err := p.backup.Database().Collection("Herbs").Document("basil"); err != nil {
		t.Errorf("the other collection was not followed: %v", err)
	}
	status := p.backup.Status()
	if status.NotCopiedCount != 1 || status.NotCopied[0].Collection != "Fruits" || status.NotCopied[0].ID != "" ||
		status.Problem != nil || !status.Connected || status.UpToDate.IsZero() {
		t.Errorf("the status is %+v", status)
		return
	}
	for _, number := range numbers {
		if reason := status.NotCopied[0].Reason.Error(); !strings.Contains(reason, number) {
			t.Errorf("the reason %q does not say %q", reason, number)
		}
	}
}

func TestMoreThanHalfMissing(t *testing.T) {
	for _, test := range []struct {
		count, missing int
		folderToo      bool
		kept           bool
	}{
		{20, 11, false, true},
		{20, 10, false, false},
		{18, 9, false, false},
		{10, 10, false, true},
		{9, 9, false, false},
		{9, 9, true, true},
		{1, 1, true, true},
	} {
		t.Run(fmt.Sprintf("%d of %d, folder %t", test.missing, test.count, test.folderToo), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, test.count)
				both.lose(t, test.missing, test.folderToo)
				write(t, both.database, "Herbs", "basil", 1)
				both.connection.start(t, both.server)
				for range 2 { // The second one finds the same again.
					stop := run(t, both.backup)
					synctest.Wait()
					if test.kept {
						both.expectKept(t, test.count, fmt.Sprint(test.missing), fmt.Sprint(test.count),
							// Whoever does what the text says must not lose anything, whichever side is right.
							"stop both programs", "put a copy of the folder from the backup in its place", "same encryption key", howToRebuild)
					} else {
						both.expectEqual(t)
					}
					time.Sleep(11 * time.Minute)
					synctest.Wait()
					if err := stop(); err != nil {
						t.Fatal(err)
					}
				}
			})
		})
	}
}

func TestNewDocumentsDoNotHideTheLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.lose(t, 20, false)
		for number := range 100 {
			write(t, both.database, "Fruits", fmt.Sprint("new ", number), number)
		}
		write(t, both.database, "Herbs", "basil", 1)
		both.start(t)
		both.expectKept(t, 120, "20 of 20")
		write(t, both.database, "Fruits", "later", 1)
		remove(t, both.database, "Fruits", "new 0")
		synctest.Wait()
		both.expectKept(t, 120, "20 of 20")
	})
}

// The same, but the new documents arrive as changes while the backup still reads its own.
func TestChangesDoNotHideTheLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.lose(t, 20, false)
		both.backup.readTime = -1
		steps := both.steps(t)
		for number := range 100 {
			write(t, both.database, "Fruits", fmt.Sprintf("zz %03d", number), number)
		}
		read := func() bool { return len(steps.comparison.own["Fruits"]) > 0 }
		steps.until(t, read)
		if len(steps.comparison.own["Fruits"]) != 1 {
			t.Fatalf("the first step read %d documents", len(steps.comparison.own["Fruits"]))
		}
		steps.followChangesNow(t)
		write(t, both.database, "Herbs", "basil", 1)
		steps.followChangesNow(t)
		steps.until(t, never)
		if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != 120 {
			t.Errorf("the backup has %d documents, %v", len(documents), err)
		}
	})
}

// The numbers of missing documents look harmless again after a while, but the owner has not decided anything.
func TestKeptUntilTheOwnerDecides(t *testing.T) {
	for _, test := range []struct {
		count     int
		folderToo bool
		added     int
	}{{20, false, 21}, {20, true, 21}, {1, true, 1}} {
		t.Run(fmt.Sprintf("%d lost, folder %t, %d new", test.count, test.folderToo, test.added), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, test.count)
				both.lose(t, test.count, test.folderToo)
				write(t, both.database, "Herbs", "basil", 1)
				_, stop := both.start(t)
				both.expectKept(t, test.count)
				for number := range test.added {
					write(t, both.database, "Fruits", fmt.Sprint("new ", number), number)
				}
				time.Sleep(11 * time.Minute)
				synctest.Wait()
				both.expectKept(t, test.count+test.added, fmt.Sprintf("%d of %d", test.count, test.count+test.added))

				// Another program continues with the same folder.
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				both.whileBackupIsClosed(t, func() {})
				stop = run(t, both.backup)
				synctest.Wait()
				both.expectKept(t, test.count+test.added)

				if err := stop(); err != nil {
					t.Fatal(err)
				}
				both.rebuildBackup(t)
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

// The numbers look harmless again, and the backup starts once without the volume of the collection. It must not forget meanwhile that it has
// the only copy of some documents.
func TestKeptDocumentsSurviveStartWithoutVolume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.lose(t, 15, false)
		write(t, both.database, "Herbs", "basil", 1)
		_, stop := both.start(t)
		both.expectKept(t, 20, "15 of 20")
		for number := range 12 {
			write(t, both.database, "Fruits", fmt.Sprint("new ", number), number)
		}
		synctest.Wait()
		var place, away string
		for _, change := range []func(){
			func() { place, away = both.moveFromBackup(t) },
			func() { both.bringVolumeBack(t, place, away) },
		} {
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			both.whileBackupIsClosed(t, change)
			stop = run(t, both.backup)
			both.nextComparison()
			if kept := both.backup.replica.Kept(); !slices.Equal(kept, []string{"Fruits"}) {
				t.Errorf("%q are kept, want Fruits", kept)
			}
		}
		both.expectKept(t, 32, "15 of 32")
	})
}

// While a collection cannot be read, nobody knows whether its documents are back.
func TestKeptWhileNotAvailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.lose(t, 20, false)
		write(t, both.database, "Herbs", "basil", 1)
		both.start(t)
		both.expectKept(t, 20)
		available := makeUnavailable(t, both.mainFolder, "Fruits")
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectKept(t, 20, "permission denied")
		available()
		for number := range 21 {
			write(t, both.database, "Fruits", fmt.Sprint("new ", number), number)
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectKept(t, 41, "20 of 41")
	})
}

// The documents came back, but nobody can read them.
func TestKeptWhileDamaged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.lose(t, 20, false)
		write(t, both.database, "Herbs", "basil", 1)
		stop, _ := both.start(t)
		both.expectKept(t, 20)
		both.connection.Interrupt()
		for number := range 20 {
			write(t, both.database, "Fruits", fmt.Sprintf("%03d", number), "damaged before the backup can ask for it")
			damage(t, both.mainFolder, "Fruits", fmt.Sprintf("%03d", number))
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		if status := both.backup.Status(); status.NotCopiedCount != 20 {
			t.Errorf("the status is %+v, want each damaged document in it", status)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		both.lose(t, 20, false)
		for number := range 21 {
			write(t, both.database, "Fruits", fmt.Sprint("new ", number), number)
		}
		both.connection.start(t, both.server)
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectKept(t, 41, "20 of 41")
	})
}

// Nobody knows what was in a damaged part of the backup, so nobody can say that nothing is missing any more.
func TestKeptWithDamageInBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.lose(t, 20, false)
		write(t, both.database, "Herbs", "basil", 1)
		_, stop := both.start(t)
		both.expectKept(t, 20)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		folder, intact := filepath.Join(both.backupFolder, "Fruits"), t.TempDir()
		both.whileBackupIsClosed(t, func() {
			if err := os.CopyFS(intact, os.DirFS(folder)); err != nil {
				t.Fatal(err)
			}
			testdamage.Collection{Folder: folder}.DataFiles(t)
		})
		for number := range 21 {
			write(t, both.database, "Fruits", fmt.Sprint("new ", number), number)
		}
		stop = run(t, both.backup)
		synctest.Wait()
		if kept := both.backup.replica.Kept(); !slices.Equal(kept, []string{"Fruits"}) {
			t.Errorf("with a damaged part, %q are kept, want Fruits", kept)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		// Somebody repaired the drive.
		both.whileBackupIsClosed(t, func() {
			removeFolder(t, both.backupFolder, "Fruits")
			if err := os.CopyFS(folder, os.DirFS(intact)); err != nil {
				t.Fatal(err)
			}
		})
		for number := range 21 { // Now less than half of the documents are missing.
			store(t, both.backup, write(t, both.database, "Fruits", fmt.Sprint("new ", number), number))
		}
		run(t, both.backup)
		synctest.Wait()
		both.expectKept(t, 41, "20 of 41")
	})
}

// The backup can count only what it can read, so a large loss can look like a small one.
func TestLossWithDamageInBackup(t *testing.T) {
	for _, isRange := range []bool{true, false} {
		t.Run(fmt.Sprintf("range %t", isRange), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 20)
				documents, err := both.database.Collection("Fruits").Documents()
				if err != nil {
					t.Fatal(err)
				}
				write(t, both.database, "Herbs", "basil", 1)
				if isRange {
					both.whileBackupIsClosed(t, func() {
						testdamage.Collection{Folder: filepath.Join(both.backupFolder, "Fruits")}.DataFiles(t)
					})
					for _, document := range documents[:5] {
						store(t, both.backup, document)
					}
				} else {
					damage(t, both.backupFolder, "Fruits", "001")
				}
				both.lose(t, 5, false)
				both.start(t)
				if !isRange { // The backup knows the ID of a single document, so it can count it.
					both.expectEqual(t)
					return
				}
				for _, loss := range []string{"5 of the 5 documents", "5 of the 20 documents"} { // Meanwhile, it gets the others back.
					found, err := both.backup.Database().Collection("Fruits").Document("004")
					if err != nil || string(found.Data) != "4" {
						t.Errorf("the backup has %s, %v", found.Data, err)
					}
					status := both.backup.Status()
					if status.NotCopiedCount != 2 || !strings.Contains(fmt.Sprint(status.NotCopied), loss+" that the backup can read") {
						t.Errorf("the status is %+v, want the loss and the damage", status)
					}
					time.Sleep(11 * time.Minute)
					synctest.Wait()
				}
			})
		})
	}
}

// The comparison found that the documents changed, and wants to fetch them when they are gone.
func TestLostBeforeFetching(t *testing.T) {
	for _, folderToo := range []bool{false, true} {
		t.Run(fmt.Sprintf("folder %t", folderToo), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 30)
				for number := range 30 {
					write(t, both.database, "Fruits", fmt.Sprintf("%03d", number), "changed while the backup was away")
				}
				write(t, both.database, "Herbs", "basil", 1)
				steps := both.steps(t)
				steps.until(t, func() bool { return len(steps.comparison.wanted) == 30 })
				reported := 1
				if folderToo {
					// The files stay open, so everything can still be fetched.
					removeFolder(t, both.mainFolder, "Fruits")
					reported = 0
				} else {
					both.lose(t, 30, false)
				}
				steps.until(t, never)
				if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != 30 {
					t.Errorf("the backup has %d documents, %v, want 30", len(documents), err)
				}
				if status := both.backup.Status(); status.NotCopiedCount != reported {
					t.Errorf("the status is %+v, want %d collections in it", status, reported)
				}
			})
		})
	}
}

// Deletions through the library that are still on their way are no loss.
func TestDeletionsOnTheirWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		both.server.limits.answerDocuments = 2
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unlisted) > 0 })
		for number := range 20 {
			remove(t, both.database, "Fruits", fmt.Sprintf("%03d", number))
		}
		for steps.comparison.next != nil { // As in follower.follow.
			if err := steps.comparison.next(t.Context()); err != nil {
				t.Fatal(err)
			}
			steps.followChangesNow(t)
		}
		expectEqualCopies(t, both.database, both.backup)
		if status := both.backup.Status(); status.NotCopiedCount != 0 {
			t.Errorf("reported are %+v", status.NotCopied)
		}
	})
}

// Programs also delete what was never there, for example when they clean up.
func TestDeletedInMissingCollection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		both.start(t)
		remove(t, both.database, "Sessions", "expired")
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The names of the lost documents are still in the list of changes, but nobody deleted them.
func TestFolderLostAfterChanges(t *testing.T) {
	const count = 20
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, count)
		stop, _ := both.start(t)
		both.expectEqual(t)
		both.connection.Interrupt()
		for number := range count {
			write(t, both.database, "Fruits", fmt.Sprintf("%03d", number), "changed")
		}
		removeFolder(t, both.mainFolder, "Fruits")
		write(t, both.database, "Herbs", "basil", 1)
		for range 2 { // At first through the changes, and then through a comparison.
			time.Sleep(11 * time.Minute)
			synctest.Wait()
			both.expectKept(t, count, "missing on the main copy")
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		_ = both.database.Close() // It says that the folder is gone.
		forgetCollections(t, both.mainFolder)
		both.database = openDatabase(t, opendivdb.Config{Path: both.mainFolder})
		both.server = newServer(t, both.database)
		both.connection.start(t, both.server)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		both.expectKept(t, count, "20 of 20")
	})
}

// Without permission to list the folder, its documents can still be read, written and deleted.
func TestChangesInFolderThatCannotBeListed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		write(t, both.database, "Fruits", "pear", 1)
		both.start(t)
		both.expectEqual(t)
		folder := filepath.Join(both.mainFolder, "Fruits")
		if err := os.Chmod(folder, 0o300); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(folder, 0o755)
		if _, err := os.ReadDir(folder); err == nil {
			t.Skip("this user can read everything")
		}
		remove(t, both.database, "Fruits", "pear")
		write(t, both.database, "Fruits", "apple", 2)
		synctest.Wait()
		if err := os.Chmod(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		both.expectEqual(t)
	})
}

// Deletions that arrive as changes are no loss, even if the comparison is still running.
func TestDeletedDuringComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unlisted) > 0 })
		for number := range 20 {
			remove(t, both.database, "Fruits", fmt.Sprintf("%03d", number))
		}
		steps.followChangesNow(t)
		steps.until(t, never)
		expectEqualCopies(t, both.database, both.backup)
		if status := both.backup.Status(); status.NotCopiedCount != 0 {
			t.Errorf("reported are %+v", status.NotCopied)
		}
	})
}

// The folder disappears after the main copy named its collections and before the backup removes something.
func TestFolderVanishesDuringComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		both.lose(t, 1, false)
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unsettled) > 0 })
		removeFolder(t, both.mainFolder, "Fruits")
		steps.until(t, never)
		if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != 5 {
			t.Errorf("the backup has %d documents, %v", len(documents), err)
		}
	})
}

func TestMissingDocumentsComeBack(t *testing.T) {
	for name, repair := range map[string]func(t *testing.T, both *pair){
		"copied back": func(t *testing.T, both *pair) {
			both.whileBackupIsClosed(t, func() {
				both.whileClosed(t, func() {
					removeFolder(t, both.mainFolder, "Fruits")
					copied := os.DirFS(filepath.Join(both.backupFolder, "Fruits"))
					if err := os.CopyFS(filepath.Join(both.mainFolder, "Fruits"), copied); err != nil {
						t.Fatal(err)
					}
				})
			})
		},
		"accepted": func(t *testing.T, both *pair) { both.rebuildBackup(t) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 20)
				both.lose(t, 20, true)
				write(t, both.database, "Fruits", "new", 1)
				write(t, both.database, "Herbs", "basil", 1)
				stopServer, stopBackup := both.start(t)
				both.expectKept(t, 21)
				stopBoth(t, stopServer, stopBackup)
				repair(t, both)
				both.start(t)
				both.expectEqual(t)
				want := map[string]int{"copied back": 21, "accepted": 1}[name]
				if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) != want {
					t.Errorf("the backup has %d documents, %v, want %d", len(documents), err, want)
				}
				if kept := both.backup.replica.Kept(); len(kept) != 0 {
					t.Errorf("%q are still kept", kept)
				}
			})
		})
	}
}

func TestDeletedWhileConnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		for number := range 100 {
			write(t, both.database, "Fruits", fmt.Sprint(number), number)
		}
		both.start(t)
		both.expectEqual(t)
		for number := range 100 {
			remove(t, both.database, "Fruits", fmt.Sprint(number))
		}
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The owner decided for the new main copy, so the backup starts again with an empty folder.
func TestStartAgainWithEmptyFolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		if err := os.Remove(filepath.Join(both.mainFolder, ".opendivdb-identity")); err != nil {
			t.Fatal(err)
		}
		both.serveInstead(t, both.mainFolder)
		both.expectSafetyStop(t, "not the database")
		both.backupFolder = t.TempDir()
		both.backup = both.connection.backup(t, opendivdb.Config{Path: both.backupFolder}, testKey)
		run(t, both.backup)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// After the main copy is lost, the backup takes its place and has a backup itself.
func TestTakeOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		if err := both.backup.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := opendivdb.Promote(both.backupFolder); err != nil {
			t.Fatal(err)
		}
		next := newPairIn(t, both.backupFolder, t.TempDir())
		write(t, next.database, "Fruits", "after the loss", 1)
		next.start(t)
		next.expectEqual(t)
		if contents := contentsOf(t, next.backup.Database()); len(contents) != 7 {
			t.Errorf("the new backup has %d documents, want 7", len(contents))
		}
	})
}

// The times of the documents come from the clock of the main copy, which can be wrong or go back. So they do not say which version counts.
func TestClocksDiffer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		_, stop := both.start(t)
		for _, offset := range []time.Duration{24 * time.Hour, -24 * time.Hour} {
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			document := write(t, both.database, "Fruits", "apple", fmt.Sprint(offset))
			document.UpdatedAt, document.Data = document.UpdatedAt.Add(offset), []byte(`"in the backup"`)
			store(t, both.backup, document)
			stop = run(t, both.backup)
			synctest.Wait()
			both.expectEqual(t)
		}
	})
}
