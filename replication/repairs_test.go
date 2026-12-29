package replication

import (
	"errors"
	"fmt"
	"io/fs"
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

// listedAll reports whether the main copy listed everything of a collection.
func (c *comparison) listedAll(collection string) bool { return c.repairs.listed[collection] }

// damageBackup damages all data files of Fruits in the backup, which must not run.
func (p *pair) damageBackup(t testing.TB) {
	t.Helper()
	p.whileBackupIsClosed(t, func() {
		testdamage.Collection{Folder: filepath.Join(p.backupFolder, "Fruits")}.DataFiles(t)
	})
}

// forgetful opens the backup again with so little memory that it reads its files each time.
func (p *pair) forgetful(t testing.TB) {
	t.Helper()
	if err := p.backup.Close(); err != nil {
		t.Fatal(err)
	}
	p.backup = p.connection.backup(t, opendivdb.Config{Path: p.backupFolder, MemoryLimit: 1}, testKey)
}

// loseFruits takes away everything that the files of Fruits have in a forgetful backup, also what only the journal has. The backup notices it.
func (p *pair) loseFruits(t testing.TB) {
	t.Helper()
	if _, err := p.backup.Database().Collection("Herbs").Document("mint"); err != nil { // It has no memory for both collections.
		t.Fatal(err)
	}
	folder := filepath.Join(p.backupFolder, "Fruits")
	testdamage.Collection{Folder: folder}.DataFiles(t)
	journals, err := filepath.Glob(filepath.Join(folder, "*.journal"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range journals {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(make([]byte, info.Size()), 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := p.backup.Database().Collection("Fruits").Document("nothing"); !errors.Is(err, opendivdb.ErrUnreadable) {
		t.Fatalf("after the damage, Document returned %v, want ErrUnreadable", err)
	}
}

// expectNothingMissing expects that the backup says of each document that it does not have that it cannot read it.
func (p *pair) expectNothingMissing(t testing.TB) {
	t.Helper()
	documents, err := p.database.Collection("Fruits").Documents()
	if err != nil {
		t.Fatal(err)
	}
	for _, document := range documents {
		found, err := p.backup.Database().Collection("Fruits").Document(document.ID)
		if err == nil && string(found.Data) != string(document.Data) || err != nil && !errors.Is(err, opendivdb.ErrUnreadable) {
			t.Errorf("document %s is %s, %v in the backup, want %s", document.ID, found.Data, err, document.Data)
		}
	}
}

// isFruitsDamaged reports whether a part of Fruits is damaged in the backup.
func (p *pair) isFruitsDamaged(t testing.TB) bool {
	t.Helper()
	_, err := p.backup.Database().Collection("Fruits").Document("nobody ever wrote this")
	if err == nil || !errors.Is(err, opendivdb.ErrUnreadable) && !errors.Is(err, opendivdb.ErrNotFound) {
		t.Fatalf("Document returned %v", err)
	}
	return errors.Is(err, opendivdb.ErrUnreadable)
}

func (p *pair) nextComparison() {
	time.Sleep(11 * time.Minute)
	synctest.Wait()
}

// The damage of one collection stops nothing else, and one comparison is enough to repair it.
func TestBackupRepairsItself(t *testing.T) {
	for name, readTime := range map[string]time.Duration{"at once": longestReading, "in many steps": -1} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.backup.readTime = readTime
				both.copied(t, 30)
				both.damageBackup(t)
				write(t, both.database, "Herbs", "basil", 1)
				write(t, both.database, "Fruits", "new", 1)
				_, stop := both.start(t)
				both.expectEqual(t)
				if both.isFruitsDamaged(t) {
					t.Error("the damage is still there")
				}
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				both.whileBackupIsClosed(t, func() {})
				expectEqualCopies(t, both.database, both.backup)
				run(t, both.backup)
				both.nextComparison()
				both.expectEqual(t)
				if aside, err := filepath.Glob(filepath.Join(both.backupFolder, "Fruits", "*.damaged")); err != nil || len(aside) != 1 {
					t.Errorf("the files %v were set aside, %v, want the damaged one", aside, err)
				}
			})
		})
	}
}

// As long as the main copy cannot read the same part or a document in it, the backup may be the only one that had something.
func TestBackupKeepsDamageWhileMainIsDamagedToo(t *testing.T) {
	for name, damageMain := range map[string]func(t *testing.T, both *pair){
		"part": func(t *testing.T, both *pair) {
			both.whileClosed(t, func() { testdamage.Collection{Folder: filepath.Join(both.mainFolder, "Fruits")}.DataFiles(t) })
		},
		"document": func(t *testing.T, both *pair) { damage(t, both.mainFolder, "Fruits", "003") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				damageMain(t, both)
				both.damageBackup(t)
				both.start(t)
				for range 2 {
					if !both.isFruitsDamaged(t) {
						t.Error("the backup takes the damage as repaired")
					}
					if status := both.backup.Status(); status.NotCopiedCount != 2 || status.Problem != nil {
						t.Errorf("the status is %+v, want an entry for each side", status)
					}
					both.nextComparison()
				}
				if name == "part" {
					return // The main copy never gets well again without its owner.
				}
				write(t, both.database, "Fruits", "003", "again")
				both.nextComparison()
				both.expectEqual(t)
				if both.isFruitsDamaged(t) {
					t.Error("the damage is still there although the main copy has everything")
				}
			})
		})
	}
}

// What the comparison read or stored before can be lost by a damage that comes later.
func TestDamageDuringComparisonIsNotSettled(t *testing.T) {
	for name, reached := range map[string]func(c *comparison) bool{
		"while reading": func(c *comparison) bool { return len(c.own["Fruits"]) > 5 },
		"after reading": func(c *comparison) bool { return len(c.own["Fruits"]) > 0 && len(c.unread) == 0 },
		"after fetching": func(c *comparison) bool {
			return len(c.own["Fruits"]) == 0 && c.listedAll("Fruits") && len(c.wanted) == 0
		},
	} {
		for _, isDamagedBefore := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, damaged before %t", name, isDamagedBefore), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					both := newPair(t)
					both.copied(t, 30)
					if isDamagedBefore {
						both.damageBackup(t)
						documents, err := both.database.Collection("Fruits").Documents()
						if err != nil {
							t.Fatal(err)
						}
						for _, document := range documents[:20] {
							store(t, both.backup, document)
						}
					}
					both.forgetful(t)
					both.backup.readTime = -1
					steps := both.steps(t)
					steps.until(t, func() bool { return reached(steps.comparison) })
					if steps.comparison.next == nil {
						t.Fatal("the comparison ended too early")
					}
					both.loseFruits(t)
					steps.until(t, never)
					both.expectNothingMissing(t)
					if !both.isFruitsDamaged(t) {
						t.Error("the backup takes the damage as repaired")
					}
					remove(t, both.database, "Fruits", "000")
					run(t, both.backup)
					synctest.Wait()
					expectNoProblem(t, both.backup)
					both.expectOnly(t, "Fruits")
				})
			})
		}
	}
}

// expectOnly expects that a collection is the same on both sides.
func (p *pair) expectOnly(t testing.TB, collection string) {
	t.Helper()
	main, backup := contentsOf(t, p.database), contentsOf(t, p.backup.Database())
	for name, content := range backup {
		if strings.HasPrefix(name, collection+"/") && main[name] != content {
			t.Errorf("%s is %q in the backup, want %q", name, content, main[name])
		}
	}
	for name, content := range main {
		if strings.HasPrefix(name, collection+"/") && backup[name] != content {
			t.Errorf("%s is %q in the backup, want %q", name, backup[name], content)
		}
	}
}

// A change can arrive before the comparison reads the part in which it is, and be lost before that.
func TestChangeIsLostBeforeReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.forgetful(t)
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unread) > 0 })
		write(t, both.database, "Fruits", "005", "changed")
		steps.followChangesNow(t)
		both.loseFruits(t)
		steps.until(t, never)
		both.expectOnly(t, "Fruits")
		if both.isFruitsDamaged(t) {
			t.Error("the damage is still there")
		}
	})
}

// What the main copy deleted is gone in the backup too, whether it heard of the deletion or not.
func TestDeletedInDamagedPart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		remove(t, both.database, "Fruits", "000") // The backup is not connected.
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unlisted) > 0 })
		remove(t, both.database, "Fruits", "001")
		steps.until(t, func() bool { return len(steps.comparison.unlisted) == 0 })
		remove(t, both.database, "Fruits", "002") // The comparison has fetched it or is about to.
		steps.followChangesNow(t)
		steps.until(t, never)
		both.expectOnly(t, "Fruits")
		for _, id := range []string{"000", "001", "002"} {
			if document, err := both.backup.Database().Collection("Fruits").Document(id); !errors.Is(err, opendivdb.ErrNotFound) {
				t.Errorf("document %s is %s, %v in the backup, want ErrNotFound", id, document.Data, err)
			}
		}
	})
}

// If there is any doubt that the backup has everything, the damage stays until the next comparison.
func TestDoubtsAboutRepair(t *testing.T) {
	missing := opendivdb.DocumentName{Collection: "Fruits", ID: "missing"}
	failed := &opendivdb.DamageError{Collection: "Fruits", Last: 1<<64 - 1}
	for name, test := range map[string]struct {
		doubt     func(steps steps) error
		isRemoved bool
	}{
		"nothing":         {func(steps) error { return nil }, true},
		"not stored":      {func(s steps) error { return s.reportUnchanged(missing, failed) }, false},
		"impossible name": {func(s steps) error { return s.reportUnchanged(missing, opendivdb.ErrInvalidName) }, false},
		"removed later":   {func(s steps) error { return errors.Join(s.reportUnchanged(missing, failed), s.remove(missing)) }, true},
		"stored later": {func(s steps) error {
			later := opendivdb.Document{Collection: missing.Collection, ID: missing.ID, Data: []byte("1")}
			return errors.Join(s.reportUnchanged(missing, failed), s.store(missing, later))
		}, true},
		"other collection": {func(s steps) error {
			return s.reportUnchanged(opendivdb.DocumentName{Collection: "Herbs", ID: "a"}, opendivdb.ErrInvalidName)
		}, true},
		"collection": {func(s steps) error { s.skip("Fruits", errors.New("a reason")); return nil }, false},
		"unreadable on the main copy": {func(s steps) error {
			return s.applyItem(unreadableItem("Fruits", "missing", &opendivdb.DamageError{Collection: "Fruits", ID: "missing"}))
		}, false},
		"part of the main copy": {func(s steps) error {
			return s.applyItem(unreadableItem("Fruits", "missing", &opendivdb.DamageError{Collection: "Fruits", First: 5, Last: 6}))
		}, false},
		"without the collection": {func(s steps) error { s.comparison.isMissing(itemWithoutCollection("Fruits", "missing")); return nil }, false},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				both.damageBackup(t)
				steps := both.steps(t)
				steps.until(t, func() bool { return steps.comparison.listedAll("Fruits") })
				if err := test.doubt(steps); err != nil {
					t.Fatal(err)
				}
				steps.until(t, never)
				if both.isFruitsDamaged(t) == test.isRemoved {
					t.Errorf("the damage was taken as repaired: %t, want %t", !test.isRemoved, test.isRemoved)
				}
			})
		})
	}
}

// A document was in the list of the main copy and is gone when the backup asks for it. Perhaps its deletion is among the next changes.
func TestDocumentDisappearsBeforeFetching(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.wanted) > 0 })
		remove(t, both.database, "Fruits", "003")
		steps.until(t, never)
		if !both.isFruitsDamaged(t) {
			t.Error("the backup takes the damage as repaired, and nobody knows what became of document 003")
		}
	})
}

// A collection that is gone on the main copy can be lost there, or its volume is away. The backup may know no document of it that is missing.
func TestDamageStaysWithoutCollectionOnMain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		arrive := both.takeVolumeAway(t, "Fruits", false)
		stop := run(t, both.backup)
		both.connection.start(t, both.server)
		both.nextComparison()
		if !both.isFruitsDamaged(t) {
			t.Error("the backup takes the damage as repaired")
		}
		both.expectAdvice(t)
		arrive()
		both.nextComparison()
		if !both.isFruitsDamaged(t) {
			t.Error("the backup takes the damage as repaired, although nobody said that the main copy has everything again")
		}
		both.expectAdvice(t)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		both.whileBackupIsClosed(t, func() { removeFolder(t, both.backupFolder, "Fruits") })
		run(t, both.backup)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// expectAdvice expects that the status says what to do about the damage in Fruits, and that the program can log that.
func (p *pair) expectAdvice(t testing.TB) {
	t.Helper()
	status := p.backup.Status()
	if status.Problem != nil || status.NotCopiedCount != 2 {
		t.Errorf("the status is %+v, want the damage and what to do about it", status)
		return
	}
	advice, damage := status.NotCopied[0].Reason, status.NotCopied[1].Reason
	if !strings.Contains(advice.Error(), whatToDoAboutDamage) || strings.Contains(advice.Error(), opendivdb.ErrUnreadable.Error()) {
		t.Errorf("the advice is %q", advice)
	}
	if !errors.Is(damage, opendivdb.ErrUnreadable) {
		t.Errorf("the second entry is %q, want the damage", damage)
	}
}

const whatToDoAboutDamage = "stop the backup, move the folder of the collection out of it, and start it again"

// The backup knows no document of the collection that the main copy lost. When the collection is there again, with only one document, the
// damaged part still has the only copies of the others.
func TestLostCollectionIsNotRepaired(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		both.lose(t, 10, true)
		both.start(t)
		both.expectAdvice(t)
		write(t, both.database, "Fruits", "new", 1)
		for range 2 {
			both.nextComparison()
			if !both.isFruitsDamaged(t) {
				t.Error("the backup takes the damage as repaired")
			}
			both.expectAdvice(t)
		}
	})
}

// The drive of the backup can fail in the round in which the main copy does not have the collection. The backup must remember the loss anyway.
func TestLossOfSkippedCollectionIsRemembered(t *testing.T) {
	for name, isReached := range map[string]func(c *comparison) bool{
		"before reading": func(*comparison) bool { return true },
		"after reading":  func(c *comparison) bool { return c.uncounted["Fruits"] },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				both.damageBackup(t)
				both.lose(t, 0, true)
				steps := both.steps(t)
				steps.until(t, func() bool { return isReached(steps.comparison) })
				steps.skip("Fruits", errors.New("in the backup: nothing can be changed until the backup is started again"))
				steps.until(t, never)
				if kept := both.backup.replica.Kept(); !slices.Equal(kept, []string{"Fruits"}) {
					t.Errorf("the backup keeps %q", kept)
				}
				write(t, both.database, "Fruits", "new", 1)
				steps.followChangesNow(t)
				steps.comparison = newComparison(steps.follower)
				steps.until(t, never)
				if !both.isFruitsDamaged(t) {
					t.Error("the backup takes the damage as repaired")
				}
			})
		})
	}
}

// Whether the main copy lost the collection decides what the backup remembers. One that cannot be read there at the moment is not lost.
func TestWhatIsKeptWithDamage(t *testing.T) {
	for name, test := range map[string]struct {
		happens func(steps steps)
		isKept  bool
	}{
		"nothing": {func(steps) {}, false},
		"not readable": {func(s steps) {
			s.skip("Fruits", errors.New("a problem of the main copy"))
			delete(s.comparison.repairs.listed, "Fruits")
		}, false},
		"disappeared when listed": {func(s steps) { s.comparison.isMissing(itemWithoutCollection("Fruits", "missing")) }, true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				both.damageBackup(t)
				steps := both.steps(t)
				steps.until(t, func() bool { return steps.comparison.listedAll("Fruits") })
				test.happens(steps)
				steps.until(t, never)
				if kept := both.backup.replica.Kept(); slices.Contains(kept, "Fruits") != test.isKept {
					t.Errorf("the backup keeps %q, want Fruits among them: %t", kept, test.isKept)
				}
			})
		})
	}
}

// Every document that is wanted is asked for once, in order, except those that were removed since.
func TestNextWanted(t *testing.T) {
	c := &comparison{removedSince: make(map[opendivdb.DocumentName]bool)}
	var want, got []wantedDocument
	for number := range 2*mostWanted + 500 {
		wanted := wantedDocument{Collection: "Fruits", ID: fmt.Sprint(number)}
		c.wanted = append(c.wanted, wanted)
		if number%3 == 0 || number > 2*mostWanted {
			c.removedSince[opendivdb.DocumentName(wanted)] = true
		} else {
			want = append(want, wanted)
		}
	}
	for len(c.wanted) > 0 {
		next := c.nextWanted()
		if len(next) > mostWanted || !slices.Equal(next, c.wanted[:len(next)]) {
			t.Fatalf("%d documents are next, and they are not the first ones that are wanted", len(next))
		}
		answered := (len(next) + 1) / 2 // The main copy can answer for fewer.
		got, c.wanted = append(got, next[:answered]...), c.wanted[answered:]
	}
	if !slices.Equal(got, want) {
		t.Errorf("%d documents were asked for, want %d", len(got), len(want))
	}
}

// A collection can disappear after the main copy named it.
func TestCollectionDisappearsBeforeListing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		both.lose(t, 10, true)
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unlisted) > 0 })
		steps.comparison.unlisted = append(steps.comparison.unlisted, "Fruits")
		steps.until(t, never)
		if !both.isFruitsDamaged(t) {
			t.Error("the backup takes the damage as repaired")
		}
		both.expectAdvice(t)
	})
}

// The files of the backup can be damaged after the comparison read them. A copy of the folder would bring that to the main copy.
func TestAdviceAfterLaterDamage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 20)
		both.lose(t, 15, false)
		both.forgetful(t)
		both.backup.readTime = -1
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.missing) > 0 })
		both.loseFruits(t)
		steps.until(t, never)
		both.expectAdvice(t)
	})
}

// Short-lived documents would keep the backup from ever repairing itself otherwise.
func TestDeletionsBeforeFetching(t *testing.T) {
	for name, count := range map[string]int{"one": 1, "all": 10} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				both.damageBackup(t)
				steps := both.steps(t)
				steps.until(t, func() bool { return len(steps.comparison.wanted) == 10 })
				for number := range count {
					remove(t, both.database, "Fruits", fmt.Sprintf("%03d", number))
				}
				steps.followChangesNow(t)
				steps.until(t, never)
				both.expectOnly(t, "Fruits")
				if both.isFruitsDamaged(t) {
					t.Error("the damage is still there although nothing is in doubt")
				}
			})
		})
	}
}

// Changes that wait on the main copy can say that something else is wrong.
func TestRepairWaitsForChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		steps := both.steps(t)
		steps.until(t, func() bool { return steps.comparison.listedAll("Fruits") && len(steps.comparison.wanted) == 0 })
		steps.behind = true
		for range 5 {
			if err := steps.comparison.next(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if steps.comparison.next == nil || !both.isFruitsDamaged(t) {
			t.Error("the comparison ended before the changes arrived")
		}
		steps.followChangesNow(t)
		steps.until(t, never)
		both.expectOnly(t, "Fruits")
		if both.isFruitsDamaged(t) {
			t.Error("the damage is still there")
		}
	})
}

// A repair that is not possible stops nothing else, and the next comparison tries it again.
func TestRepairFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write without permission")
	}
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.copied(t, 10)
		both.damageBackup(t)
		steps := both.steps(t)
		steps.until(t, func() bool { return steps.comparison.listedAll("Fruits") && len(steps.comparison.wanted) == 0 })
		folder := filepath.Join(both.backupFolder, "Fruits")
		makeWritable := func() {
			if err := os.Chmod(folder, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		defer makeWritable()
		if err := os.Chmod(folder, 0o555); err != nil {
			t.Fatal(err)
		}
		steps.until(t, never)
		if !both.isFruitsDamaged(t) {
			t.Error("the backup takes the damage as repaired")
		}
		expectFailedRepair(t, both.backup, 0)
		makeWritable()
		run(t, both.backup)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// expectFailedRepair expects why a part of Fruits could not be repaired in an entry of its own, after some others, and then the damage.
func expectFailedRepair(t testing.TB, backup *Backup, others int) {
	t.Helper()
	status := backup.Status()
	if status.NotCopiedCount != others+2 {
		t.Fatalf("the status is %+v, want %d entries", status, others+2)
	}
	failure, damage := status.NotCopied[others], status.NotCopied[others+1]
	const start = "in the backup: a damaged part of the collection could not be repaired: "
	if failure.Collection != "Fruits" || failure.ID != "" || !strings.HasPrefix(failure.Reason.Error(), start) ||
		!errors.Is(failure.Reason, fs.ErrPermission) || errors.Is(failure.Reason, opendivdb.ErrUnreadable) {
		t.Errorf("the failure is %+v", failure)
	}
	if text := damage.Reason.Error(); !errors.Is(damage.Reason, opendivdb.ErrUnreadable) || strings.Contains(text, "repair") {
		t.Errorf("the damage is %q", text)
	}
}

// Another reason about the whole collection says something more important than that a repair failed, whichever comes first.
func TestFailedRepairReplacesNothing(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write without permission")
	}
	for name, isFirst := range map[string]bool{"before the other reason": true, "after it": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				both.damageBackup(t)
				steps := both.steps(t)
				steps.until(t, func() bool { return steps.comparison.listedAll("Fruits") && len(steps.comparison.wanted) == 0 })
				part := steps.comparison.repairs.parts[0]
				folder := filepath.Join(both.backupFolder, "Fruits")
				if err := os.Chmod(folder, 0o555); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := os.Chmod(folder, 0o755); err != nil {
						t.Error(err)
					}
				}()
				if !isFirst {
					steps.skip("Fruits", errors.New("an important reason"))
				}
				if err := steps.settle(part); err != nil {
					t.Fatal(err)
				}
				if isFirst {
					steps.skip("Fruits", errors.New("an important reason"))
				}
				if first := both.backup.Status().NotCopied[0]; first.Reason.Error() != "an important reason" {
					t.Errorf("the first entry is %+v", first)
				}
				expectFailedRepair(t, both.backup, 1)
			})
		})
	}
}

// Nothing can be copied any more after these errors, so they are no matter of one collection.
func TestRepairStopsWithoutBackup(t *testing.T) {
	for wanted, end := range map[error]func(t *testing.T, both *pair){
		opendivdb.ErrClosed: func(t *testing.T, both *pair) {
			if err := both.backup.Close(); err != nil {
				t.Fatal(err)
			}
		},
		opendivdb.ErrIdentity: func(t *testing.T, both *pair) {
			if err := os.Rename(filepath.Join(both.backupFolder, ".opendivdb-identity"), filepath.Join(both.backupFolder, "elsewhere")); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(wanted.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 10)
				both.damageBackup(t)
				steps := both.steps(t)
				steps.until(t, func() bool { return steps.comparison.listedAll("Fruits") && len(steps.comparison.wanted) == 0 })
				end(t, both)
				if err := steps.settle(steps.comparison.repairs.parts[0]); !errors.Is(err, wanted) {
					t.Errorf("settling returned %v, want %v", err, wanted)
				}
			})
		})
	}
}

// A damaged part of a collection with kept documents can have the only copy of something, so only the owner can end that.
func TestKeptCollectionIsNotRepaired(t *testing.T) {
	for name, isMissing := range map[string]bool{"missing again": true, "nothing is known to be missing": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newPair(t)
				both.copied(t, 20)
				write(t, both.database, "Herbs", "basil", 1)
				kept := make([]opendivdb.Document, 0, 20)
				for document, err := range both.database.Collection("Fruits").All() {
					if err != nil {
						t.Fatal(err)
					}
					kept = append(kept, document)
				}
				both.lose(t, 15, false)
				_, stop := both.start(t)
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				both.damageBackup(t)
				if isMissing {
					for _, document := range kept[:10] {
						store(t, both.backup, document)
					}
				}
				stop = run(t, both.backup)
				synctest.Wait()
				for range 2 {
					if !both.isFruitsDamaged(t) {
						t.Error("the backup takes the damage as repaired")
					}
					both.expectAdvice(t)
					both.nextComparison()
				}
				// The owner accepts the loss.
				if err := stop(); err != nil {
					t.Fatal(err)
				}
				both.whileBackupIsClosed(t, func() { removeFolder(t, both.backupFolder, "Fruits") })
				run(t, both.backup)
				synctest.Wait()
				both.expectEqual(t)
				if kept := both.backup.replica.Kept(); len(kept) > 0 {
					t.Errorf("%q are still kept", kept)
				}
			})
		})
	}
}
