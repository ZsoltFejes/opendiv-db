package opendivdb

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/register"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/shelf"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
)

const (
	hour = time.Hour
	day  = 24 * hour
)

func closeInside(t testing.TB, database *Database) {
	t.Helper()
	if err := database.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func deleteInside(t testing.TB, database *Database, name string) {
	t.Helper()
	if err := database.DeleteCollection(name); err != nil {
		t.Fatalf("DeleteCollection: %v", err)
	}
}

// expectLeft expects that a collection is deleted, that this time is left, and that its files are there.
func expectLeft(t testing.TB, d disk.Disk, database *Database, name string, want time.Duration) {
	t.Helper()
	synctest.Wait()
	deleted, err := database.DeletedCollections()
	if err != nil {
		t.Fatalf("DeletedCollections: %v", err)
	}
	for _, one := range deleted {
		if one.Name == name {
			if one.TimeLeft != want {
				t.Errorf("%v are left for %s, want %v", one.TimeLeft, name, want)
			}
			if countDataFiles(t, d, name) == 0 {
				t.Errorf("the files of %s are gone", name)
			}
			return
		}
	}
	t.Errorf("%s is not among the deleted collections %v", name, deleted)
}

// expectRemoved expects that nothing is left of a collection, and that there can be a new one.
func expectRemoved(t testing.TB, d disk.Disk, database *Database, name string) {
	t.Helper()
	synctest.Wait()
	// An empty folder can be left if the program ended just before it was removed. Later, nobody knows whether it is the place for a volume.
	if left, err := d.Entries("/db/" + name); err != nil && !errors.Is(err, fs.ErrNotExist) || len(left) > 0 {
		t.Errorf("the folder of %s has %v, %v", name, left, err)
	}
	if err := database.RestoreCollection(name); !errors.Is(err, ErrNotFound) {
		t.Errorf("RestoreCollection returned %v, want ErrNotFound", err)
	}
	if err := database.DeleteCollection(name); !errors.Is(err, ErrNotFound) {
		t.Errorf("DeleteCollection returned %v, want ErrNotFound", err)
	}
	if documents, err := database.Collection(name).Documents(); err != nil || len(documents) != 0 {
		t.Errorf("Documents returned %v, %v", documents, err)
	}
}

func TestGracePeriodEnds(t *testing.T) {
	for _, keep := range []time.Duration{0, day, 10*day + time.Minute} {
		synctest.Test(t, func(t *testing.T) {
			d := newDisk()
			database := openInside(t, d, Config{KeepDeleted: keep})
			if keep == 0 {
				keep = 90 * day
			}
			for _, name := range []string{"Fruits", "Herbs", "Orders"} {
				writeInside(t, database, name, "apple", 1)
			}
			deleteInside(t, database, "Fruits")
			time.Sleep(5 * time.Hour)
			deleteInside(t, database, "Herbs")
			time.Sleep(keep - 5*hour - 1)
			expectLeft(t, d, database, "Fruits", 1)
			time.Sleep(time.Nanosecond)
			expectRemoved(t, d, database, "Fruits")
			expectLeft(t, d, database, "Herbs", 5*hour)
			writeInside(t, database, "Fruits", "pear", 1)
			time.Sleep(5 * hour)
			expectRemoved(t, d, database, "Herbs")
			if documents, err := database.Collection("Fruits").Documents(); err != nil || len(documents) != 1 {
				t.Errorf("the new collection has %v, %v", documents, err)
			}
			if document, err := database.Collection("Orders").Document("apple"); err != nil {
				t.Errorf("another collection returned %v, %v", document, err)
			}
			closeInside(t, database)
		})
	}
}

// Only the time counts in which the database is open. What the clock of the computer says has no influence.
func TestGracePeriodOverSeveralOpenings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		database := openInside(t, d, Config{KeepDeleted: 2 * day})
		writeInside(t, database, "Fruits", "apple", 1)
		deleteInside(t, database, "Fruits")
		left := 2 * day
		for _, years := range []int{0, 10, -20, 1000} {
			time.Sleep(7*hour + time.Minute)
			left -= 7*hour + time.Minute
			expectLeft(t, d, database, "Fruits", left)
			closeInside(t, database)
			list, err := register.Load(d, "/db")
			if err != nil {
				t.Fatal(err)
			}
			err = list.Change(func(entries map[string]register.Entry) {
				entry := entries["Fruits"]
				entry.DeletedAt = entry.DeletedAt.AddDate(years, 0, 0)
				entries["Fruits"] = entry
			})
			if err := errors.Join(err, list.Close()); err != nil {
				t.Fatal(err)
			}
			time.Sleep(100 * day)
			database = openInside(t, d, Config{KeepDeleted: 2 * day})
			expectLeft(t, d, database, "Fruits", left)
		}
		time.Sleep(left)
		expectRemoved(t, d, database, "Fruits")
		closeInside(t, database)
	})
}

// A crash loses at most the last hour, and files stay longer then and never shorter.
func TestGracePeriodAfterCrashes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		database := openInside(t, d, Config{KeepDeleted: 2 * day})
		writeInside(t, database, "Fruits", "apple", 1)
		deleteInside(t, database, "Fruits")
		time.Sleep(5*hour + 59*time.Minute)
		for round := range 3 {
			synctest.Wait()
			d.StopAfter(0)
			_ = database.Close()
			d.FailPower()
			database = openInside(t, d, Config{KeepDeleted: 2 * day})
			expectLeft(t, d, database, "Fruits", 2*day-time.Duration(5*(round+1))*hour)
			time.Sleep(5*hour + 59*time.Minute)
		}
	})
}

func TestChangedGracePeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		reopen := func(database *Database, keep time.Duration) *Database {
			closeInside(t, database)
			return openInside(t, d, Config{KeepDeleted: keep})
		}
		database := openInside(t, d, Config{KeepDeleted: 2 * day})
		writeInside(t, database, "Fruits", "apple", 1)
		deleteInside(t, database, "Fruits")
		time.Sleep(40 * hour)
		database = reopen(database, KeepForever)
		expectLeft(t, d, database, "Fruits", KeepForever)
		time.Sleep(1000 * day)
		expectLeft(t, d, database, "Fruits", KeepForever)
		database = reopen(database, 1100*day)
		expectLeft(t, d, database, "Fruits", 100*day-40*hour) // The time counts with KeepForever too.
		database = reopen(database, day)
		expectRemoved(t, d, database, "Fruits")
		closeInside(t, database)
	})
}

func TestRestoredCollectionIsNotRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		database := openInside(t, d, Config{KeepDeleted: day})
		writeInside(t, database, "Fruits", "apple", 1)
		deleteInside(t, database, "Fruits")
		time.Sleep(day - time.Minute)
		if err := database.RestoreCollection("Fruits"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * day)
		if _, err := database.Collection("Fruits").Document("apple"); err != nil {
			t.Fatal(err)
		}
		deleteInside(t, database, "Fruits") // This starts the time again.
		expectLeft(t, d, database, "Fruits", day)
		time.Sleep(day - 1)
		expectLeft(t, d, database, "Fruits", 1)
		closeInside(t, database)
	})
}

func TestCollectionChanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		isAway := atomic.Bool{}
		d := &removalDisk{Disk: newDisk(), before: func(path string) error {
			if isAway.Load() && strings.HasPrefix(path, "/db/Fruits/") {
				return errors.New("only for this test")
			}
			return nil
		}}
		var told []string
		database := openInside(t, d, Config{KeepDeleted: day, CollectionChanged: func(collection string, state MarkState, reason error) {
			told = append(told, fmt.Sprint(collection, " ", state, " ", reason))
		}})
		expect := func(want ...string) {
			t.Helper()
			synctest.Wait()
			if !slices.Equal(told, want) {
				t.Errorf("the changes are %q, want %q", told, want)
			}
			told = nil
		}
		writeInside(t, database, "Fruits", "apple", 1)
		for range 2 { // The second call changes nothing.
			deleteInside(t, database, "Fruits")
		}
		expect("Fruits deleted <nil>")
		for range 2 {
			if err := database.RestoreCollection("Fruits"); err != nil {
				t.Fatal(err)
			}
		}
		expect("Fruits live <nil>")
		deleteInside(t, database, "Fruits")
		isAway.Store(true)
		time.Sleep(day)
		expect("Fruits deleted <nil>", "Fruits removing removing file: only for this test")
		isAway.Store(false)
		time.Sleep(time.Minute)
		expect("Fruits gone <nil>")
	})
}

// If the files cannot be removed when the time is over, that is tried again until it works, also by later programs.
func TestRemovalIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		attempts, isAway := atomic.Int64{}, atomic.Bool{}
		var listed int64 // how often the list of the collections was written
		observed := &removalDisk{Disk: d, before: func(path string) error {
			if strings.HasSuffix(path, register.FileNames[0]+".new") {
				listed++
			}
			if isAway.Load() && strings.HasPrefix(path, "/db/Fruits/") {
				attempts.Add(1)
				return errors.New("only for this test")
			}
			return nil
		}}
		database := openInside(t, observed, Config{KeepDeleted: day})
		writeInside(t, database, "Fruits", "apple", 1)
		writeInside(t, database, "Herbs", "dill", 1)
		deleteInside(t, database, "Fruits")
		time.Sleep(hour)
		deleteInside(t, database, "Herbs")
		isAway.Store(true)
		time.Sleep(day + time.Minute) // One that fails does not keep others for longer than the time until the next attempt.
		expectRemoved(t, d, database, "Herbs")
		for range 2 {
			_, err := database.Collection("Fruits").Write("pear", 1)
			if !errors.Is(err, ErrCollectionDeleted) || errors.Is(err, ErrUnavailable) || !strings.Contains(err.Error(), "only for this test") {
				t.Errorf("Write returned %v, want ErrCollectionDeleted with the reason why the name is not free", err)
			}
			if deleted, err := database.DeletedCollections(); err != nil || len(deleted) != 0 {
				t.Errorf("DeletedCollections returned %v, %v", deleted, err)
			}
			before, listedBefore := attempts.Load(), listed
			time.Sleep(hour)
			synctest.Wait()
			if listed != listedBefore {
				t.Errorf("the list was written %d times although nothing changed", listed-listedBefore)
			}
			if count := attempts.Load() - before; count < 30 || count > 90 {
				t.Errorf("there were %d attempts in one hour, want about one each minute", count)
			}
			closeInside(t, database)
			database = openInside(t, observed, Config{KeepDeleted: KeepForever}) // It is too late for that.
			synctest.Wait()
		}
		isAway.Store(false)
		time.Sleep(2 * time.Minute)
		expectRemoved(t, d, database, "Fruits")
		closeInside(t, database)
	})
}

type removalDisk struct {
	disk.Disk
	before func(path string) error
}

func (r *removalDisk) Remove(path string) error {
	if err := r.before(path); err != nil {
		return err
	}
	return r.Disk.Remove(path)
}

// Writing down the time must not keep the drive awake.
func TestTimeIsNotedOnceAnHour(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var changes atomic.Int64
		d := &observedDisk{Disk: newDisk()}
		d.creating.set(func(path string) error {
			if strings.Contains(path, register.FileNames[0]) {
				changes.Add(1)
			}
			return nil
		})
		d.flushing.set(passes)
		database := openInside(t, d, Config{})
		changes.Store(0) // A new database gets an empty list.
		writeInside(t, database, "Fruits", "apple", 1)
		writeInside(t, database, "Herbs", "apple", 1)
		writeInside(t, database, "Orders", "apple", 1)
		expectChanges := func(when string, least, most int64) {
			t.Helper()
			synctest.Wait()
			if count := changes.Swap(0); count < least || count > most {
				t.Errorf("%s, the list was written %d times, want %d to %d", when, count, least, most)
			}
		}
		expectChanges("for three new collections, before the first file and before the first write", 6, 6)
		time.Sleep(100 * hour)
		expectChanges("without a deleted collection", 0, 0)
		deleteInside(t, database, "Fruits")
		deleteInside(t, database, "Herbs")
		expectChanges("for two deletions", 2, 4)
		time.Sleep(100 * hour)
		expectChanges("in 100 hours", 99, 100)
		for range 10 { // Each deletion lets the maintainer look at once.
			deleteInside(t, database, "Orders")
			synctest.Wait()
			if err := database.RestoreCollection("Orders"); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
		}
		expectChanges("for 10 deletions and restorations", 20, 21)
		closeInside(t, database)
		expectChanges("at the end", 0, 1)
	})
}

// A backup neither counts nor removes, whatever its settings are. As the main copy, it goes on where the time was.
func TestGracePeriodInReplica(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		config := Config{Path: "/db", KeepDeleted: 3 * day}
		database := openInside(t, d, config)
		for _, name := range []string{"Fruits", "Herbs"} {
			writeInside(t, database, name, "apple", 1)
			deleteInside(t, database, name)
		}
		time.Sleep(2 * day)
		closeInside(t, database)
		config.KeepDeleted = day // It would be over.
		copied, err := openDatabase(d, config, access{isReadOnly: true, check: isUsable})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * day)
		synctest.Wait()
		if countDataFiles(t, d, "Fruits") == 0 {
			t.Error("the backup removed the files")
		}
		if err := copied.close(); err != nil {
			t.Fatal(err)
		}
		config.KeepDeleted = 3 * day
		database = openInside(t, d, config)
		expectLeft(t, d, database, "Fruits", day)
		time.Sleep(day)
		expectRemoved(t, d, database, "Fruits")
		expectRemoved(t, d, database, "Herbs")
		closeInside(t, database)
	})
}

// The database can be closed or lose its power at any moment while the time ends.
func TestEveryInterruptionOfTheEnd(t *testing.T) {
	for _, isPowerFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("power failure %t", isPowerFailure), func(t *testing.T) {
			for operations := 0; ; operations++ {
				isDone := false
				synctest.Test(t, func(t *testing.T) {
					d := simulated.New(rand.New(rand.NewPCG(uint64(operations), 1)))
					database := openInside(t, d, Config{KeepDeleted: day, FlushWrites: true})
					writeInside(t, database, "Fruits", "apple", 1)
					writeInside(t, database, "Herbs", "dill", 1)
					deleteInside(t, database, "Fruits")
					time.Sleep(day - time.Second)
					synctest.Wait()
					d.StopAfter(operations)
					time.Sleep(10 * time.Minute)
					_ = database.Close()
					_, err := d.Entries("/db")
					isDone = err == nil
					if isPowerFailure {
						d.FailPower()
					} else {
						d.Restart()
					}
					database = openInside(t, d, Config{KeepDeleted: day, FlushWrites: true})
					time.Sleep(2 * hour) // At most the last hour can be lost.
					expectRemoved(t, d, database, "Fruits")
					if document, err := database.Collection("Herbs").Document("dill"); err != nil {
						t.Errorf("stopped after %d operations, another collection returned %v, %v", operations, document, err)
					}
					writeInside(t, database, "Fruits", "pear", 1)
					closeInside(t, database)
				})
				if isDone || t.Failed() {
					break
				}
			}
		})
	}
}

// Removing many large files can take long, and Close must not wait for more than the one that is being removed.
func TestCloseDoesNotWaitForRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const slow = 10 * time.Second
		d := newDisk()
		var removed atomic.Int32
		var isSlow atomic.Bool
		observed := &removalDisk{Disk: d, before: func(path string) error {
			if isSlow.Load() && (strings.HasPrefix(path, "/db/Fruits/") || strings.HasPrefix(path, "/db/Herbs/")) {
				removed.Add(1)
				time.Sleep(slow)
			}
			return nil
		}}
		config := Config{KeepDeleted: day}
		database := openInside(t, observed, config)
		for _, name := range []string{"Fruits", "Herbs"} {
			writeInside(t, database, name, "apple", 1)
			deleteInside(t, database, name)
		}
		isSlow.Store(true)
		time.Sleep(day + time.Second)
		start := time.Now()
		closeInside(t, database)
		if took := time.Since(start); took > slow || removed.Load() != 1 {
			t.Errorf("Close took %v, and %d files were removed, want 1", took, removed.Load())
		}
		// Only a removal that has begun is finished, whatever the settings are.
		config.KeepDeleted = KeepForever
		database = openInside(t, d, config)
		expectRemoved(t, d, database, "Fruits")
		if err := database.RestoreCollection("Herbs"); err != nil {
			t.Errorf("RestoreCollection returned %v", err)
		}
		closeInside(t, database)
	})
}

// The time of one name can end long before that of another one for the same folder. Until then, that can be restored.
func TestTimeOfSecondLinkEndsFirst(t *testing.T) {
	path := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		config := Config{Path: path, KeepDeleted: 2 * day}
		openSystem := func() *Database {
			t.Helper()
			database, err := Open(config)
			if err != nil {
				t.Fatal(err)
			}
			return database
		}
		database := openSystem()
		writeInside(t, database, "Fruits", "apple", 1)
		closeInside(t, database)
		if err := os.Symlink("Fruits", filepath.Join(path, "Obst")); err != nil {
			t.Fatal(err)
		}
		testdamage.List(t, disk.System{}, path, "Obst", testdamage.InUse)
		database = openSystem()
		usable, alias := "Fruits", "Obst"
		if database.Collection(usable).Check() != nil {
			usable, alias = alias, usable
		}
		deleteInside(t, database, alias)
		time.Sleep(day)
		deleteInside(t, database, usable)
		time.Sleep(day + 23*hour)
		if err := database.RestoreCollection(usable); err != nil {
			t.Fatalf("RestoreCollection returned %v", err)
		}
		if _, err := database.Collection(usable).Document("apple"); err != nil {
			t.Errorf("the document of the restored collection: %v", err)
		}
		deleteInside(t, database, usable)
		time.Sleep(2*day + 2*time.Minute)
		if left, err := os.ReadDir(filepath.Join(path, "Fruits")); err == nil && len(left) > 0 {
			t.Errorf("%q are left although the time of both is over", left)
		}
		closeInside(t, database)
	})
}

// If a deletion fails in a way that leaves something on the drive, the maintainer goes on until a crash cannot bring it back.
func TestFailedDeletionIsSettled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		var failures atomic.Int32
		database := openInside(t, &flushingDisk{Disk: d, before: func(path string) error {
			if path == "/db" && failures.Load() > 0 {
				failures.Add(-1)
				return errors.New("only for this test")
			}
			return nil
		}}, Config{FlushWrites: true})
		writeInside(t, database, "Fruits", "apple", 1)
		failures.Store(5)
		if err := database.DeleteCollection("Fruits"); err == nil || errors.Is(err, ErrCollectionDeleted) {
			t.Fatalf("DeleteCollection returned %v", err)
		}
		writeInside(t, database, "Fruits", "pear", 1)
		time.Sleep(time.Minute)
		synctest.Wait()
		if left := failures.Load(); left != 0 {
			t.Errorf("nobody tried again, %d failures are left", left)
		}
		crashed := d.Clone(rand.New(rand.NewPCG(1, 1)))
		crashed.FailPower()
		closeInside(t, database)
		database = openInside(t, crashed, Config{FlushWrites: true})
		if documents, err := database.Collection("Fruits").Documents(); err != nil || len(documents) != 2 {
			t.Errorf("after a crash, there are %d documents, %v, want 2", len(documents), err)
		}
		closeInside(t, database)
	})
}

// flushingDisk calls a function before each flush of a folder.
type flushingDisk struct {
	disk.Disk
	before func(path string) error
}

func (f *flushingDisk) FlushFolder(path string) error {
	if err := f.before(path); err != nil {
		return err
	}
	return f.Disk.FlushFolder(path)
}

// Work that fails must not come back at once, however often somebody asks for it.
func TestRequestsDoNotEndAPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int64
		background := newWorker(func(string) error {
			attempts.Add(1)
			return errors.New("only for this test")
		}, 0, time.Second)
		stopped := make(chan struct{})
		go background.run(stopped)
		for range 6000 {
			background.request("Fruits")
			background.requestIn("Fruits", time.Millisecond)
			time.Sleep(10 * time.Millisecond)
		}
		close(stopped)
		if count := attempts.Load(); count < 5 || count > 7 { // after 0, 1, 3, 7, 15 and 31 seconds
			t.Errorf("there were %d attempts in a minute, want 6", count)
		}
	})
}

// Whoever uses a collection while it is deleted and restored must not get the error of files that were closed.
func TestWorkGoesOnAfterRestoration(t *testing.T) {
	database := openInside(t, newDisk(), Config{})
	repository := database.repository
	writeInside(t, database, "Fruits", "apple", 1)
	calls := 0
	read := func(opened *shelf.Shelf) error {
		if calls++; calls <= 3 {
			deleteInside(t, database, "Fruits")
			if err := database.RestoreCollection("Fruits"); err != nil {
				return err
			}
		}
		_, err := opened.Read("apple")
		return err
	}
	if err := repository.use("Fruits", repository.folder.Collection, read); err != nil || calls != 4 {
		t.Errorf("use returned %v after %d calls, want nil after 4", err, calls)
	}
	err := repository.use("Fruits", repository.folder.Collection, func(opened *shelf.Shelf) error {
		deleteInside(t, database, "Fruits")
		_, err := opened.Read("apple")
		return err
	})
	if !errors.Is(err, ErrCollectionDeleted) {
		t.Errorf("use returned %v, want ErrCollectionDeleted", err)
	}
}

// A list that begins again after a restoration must not have the documents from before twice. The deletion must come between two data files,
// because somebody who reads one keeps it open.
func TestListBeginsAgainAfterRestoration(t *testing.T) {
	const count = 12
	database := openInside(t, newDisk(), Config{})
	for number := range count {
		writeInside(t, database, "Fruits", fmt.Sprint(number), strings.Repeat("x", megabyte))
	}
	if err := database.repository.use("Fruits", database.repository.folder.Collection, (*shelf.Shelf).Maintain); err != nil {
		t.Fatal(err)
	}
	between, isInFile := 0, false
	documents, err := database.repository.list("Fruits", func() error {
		callers := make([]uintptr, 20)
		frames := runtime.CallersFrames(callers[:runtime.Callers(1, callers)])
		isInFile = false
		for hasMore := true; hasMore; {
			var frame runtime.Frame
			frame, hasMore = frames.Next()
			isInFile = isInFile || strings.Contains(frame.Function, "EachOf")
		}
		if isInFile {
			return nil
		}
		if between++; between == 2 {
			deleteInside(t, database, "Fruits")
			return database.RestoreCollection("Fruits")
		}
		return nil
	})
	if between < 2 {
		t.Fatal("the list was never between two files")
	}
	if err != nil || len(documents) != count {
		t.Errorf("the list has %d documents, %v, want %d", len(documents), err, count)
	}
}

// The maintenance can be at work when a collection is deleted, and must leave nothing behind that hinders its next use.
func TestCollectionClosesWhileItIsMaintained(t *testing.T) {
	d := newDisk()
	database := openInside(t, d, Config{})
	fillDataFile(t, database, "Fruits")
	for range 20 {
		deleteInside(t, database, "Fruits")
		if err := database.RestoreCollection("Fruits"); err != nil {
			t.Fatal(err)
		}
		for number := range 200 {
			writeInside(t, database, "Fruits", fmt.Sprint(number), strings.Repeat("x", 1000))
		}
	}
	opened, err := database.repository.folder.Collection("Fruits")
	if err != nil {
		t.Fatal(err)
	}
	if err := opened.Refusal(); err != nil {
		t.Errorf("the collection refuses changes: %v", err)
	}
	deleteInside(t, database, "Fruits")
	if err := opened.Maintain(); !errors.Is(err, shelf.ErrClosed) {
		t.Errorf("Maintain of a closed collection returned %v, want ErrClosed", err)
	}
	closeInside(t, database)
}
