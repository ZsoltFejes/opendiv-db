package replication

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

var (
	firstSeed = flag.Uint64("first-seed", 1, "seed of the first run of TestRandomInterruptions")
	seedCount = flag.Uint64("seeds", 10, "number of runs of TestRandomInterruptions")
)

// Whatever happens in whatever order, the backup never loses a document that nobody deleted, and both copies are equal when it is over and
// the owner has accepted the losses. For more runs:
//
//	go test ./replication -run TestRandomInterruptions -first-seed 1 -seeds 200
func TestRandomInterruptions(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seedCount; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { interruptAtRandom(t, rand.New(rand.NewPCG(seed, 0))) })
		})
	}
}

// copies says which documents the backup must have. The names are those of contentsOf.
type copies struct {
	// latest is the last value that was written, as JSON. A document that was deleted has none.
	latest map[string]string
	// copied has the documents that the backup had in this version at some time, unless they were deleted since or the test took them away.
	copied map[string]bool
	// deleted are the collections that the main copy deleted. What the backup had of them must still be there after a restoration.
	deleted map[string]bool
	// deletions has every deletion of the main copy by its time. The backup can hear late that a collection was restored.
	deletions map[deletionTime]bool
	// missed are the collections that were removed for ever without the backup having heard of the deletion. It must keep what it has.
	missed map[string]bool
}

type deletionTime struct {
	collection string
	at         time.Time
}

func (c copies) written(name, value string) { c.latest[name] = value }

// forget is called when the backup may lose a document. It must not be called after the document was damaged or lost on the main copy.
func (c copies) forget(name string) {
	delete(c.latest, name)
	delete(c.copied, name)
}

// lost is called when a document of the backup was damaged. It can come back from the main copy.
func (c copies) lost(name string) { delete(c.copied, name) }

// forAll calls do for all documents of a collection.
func (c copies) forAll(collection string, do func(name string)) {
	for _, name := range slices.Concat(slices.Collect(maps.Keys(c.latest)), slices.Collect(maps.Keys(c.copied))) {
		if strings.HasPrefix(name, collection+"/") {
			do(name)
		}
	}
}

// noteRemovals looks which of the deleted collections the main copy has begun to remove, because only then the backup may do that too. If the
// list of the main copy was lost, a deleted collection can be in use again.
func (c copies) noteRemovals(t testing.TB, database *opendivdb.Database) {
	t.Helper()
	deleted := deletedIn(t, database)
	collections, err := database.Collections()
	if err != nil {
		t.Fatal(err)
	}
	for collection := range c.deleted {
		if _, isDeleted := deleted[collection]; isDeleted {
			continue
		}
		delete(c.deleted, collection)
		if slices.ContainsFunc(collections, func(state opendivdb.CollectionState) bool { return state.Name == collection }) {
			delete(c.missed, collection)
			continue
		}
		c.forAll(collection, func(name string) {
			delete(c.latest, name)
			if !c.missed[collection] {
				c.forget(name)
			}
		})
	}
}

// noteMissed is called when the backup hears nothing until the time for restoring is over.
func (c copies) noteMissed(t testing.TB, database *opendivdb.Database, backup *Backup) {
	t.Helper()
	known := deletedIn(t, backup.Database())
	for collection, deletion := range deletedIn(t, database) {
		if own, isKnown := known[collection]; !isKnown || !own.DeletedAt.Equal(deletion.DeletedAt) {
			c.missed[collection] = true
		}
	}
}

// noteNewCollection is called before a write. If it creates another collection with the name, a comparison decides about the earlier documents,
// and removes them if they are few.
func (c copies) noteNewCollection(collection string) {
	if c.missed[collection] && !c.deleted[collection] {
		c.forAll(collection, c.forget)
		delete(c.missed, collection)
	}
}

// check expects everything in the backup that it had before.
func (c copies) check(t testing.TB, when string, database *opendivdb.Database, backup *Backup) {
	t.Helper()
	c.noteRemovals(t, database)
	contents, deleted := contentsOf(t, backup.Database()), deletedIn(t, backup.Database())
	for name := range c.copied {
		collection, _, _ := strings.Cut(name, "/")
		if deletion, isDeleted := deleted[collection]; isDeleted && c.deletions[deletionTime{collection, deletion.DeletedAt}] && !deletion.IsMissing {
			continue
		}
		if content, found := contents[name]; !found || content == "unreadable" {
			t.Errorf("%s, the backup does not have %s any more, although nobody deleted it", when, name)
			c.lost(name) // Once is enough.
		}
	}
	for name, content := range contents {
		if latest, found := c.latest[name]; found && strings.HasSuffix(content, " "+latest) {
			c.copied[name] = true
		}
	}
}

func interruptAtRandom(t *testing.T, random *rand.Rand) {
	both := newPair(t)
	setLimits := func() {
		both.server.limits = limits{
			requestBytes: 2 << 20, rememberedChanges: 5 + random.IntN(100), listNames: 1 + random.IntN(10), listTime: time.Second,
			answerDocuments: 1 + random.IntN(10), answerBytes: 1 + random.IntN(5000), strangers: 100, backups: 100,
		}
	}
	setLimits()
	if random.IntN(2) == 0 {
		both.backup.readTime = -1
	}
	stopServer, stopBackup := both.start(t)
	collections := []string{"Fruits", "Herbs", "Nuts"}
	folderOf := func(collection string) string { return filepath.Join(both.mainFolder, collection) }
	hidden := "" // the collection whose folder cannot be read at the moment
	show := func() {
		if hidden != "" {
			// Hiding does not keep root from removing the files, so a deleted collection can be gone by now.
			if err := os.Chmod(folderOf(hidden), 0o755); err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			hidden = ""
		}
	}
	defer show()
	// away is the collection with only an empty folder in the place of its volume, and arrive brings the volume.
	away, arrive := "", func() {}
	// isInPlace says whether the test can change the collection.
	isInPlace := func(collection string) bool { return collection != hidden && collection != away }
	expected := copies{
		latest: make(map[string]string), copied: make(map[string]bool), deleted: make(map[string]bool), deletions: make(map[deletionTime]bool),
		missed: make(map[string]bool),
	}
	// change writes, or deletes if there is no value. A collection refuses that until it is opened again if its folder was hidden before the
	// last write was flushed. Nobody knows then whether the change counts later.
	change := func(collection, id, value string) {
		expected.noteRemovals(t, both.database) // This can create another collection with the name.
		var err error
		if value == "" {
			err = both.database.Collection(collection).Delete(id)
		} else {
			_, err = both.database.Collection(collection).Write(id, value)
		}
		switch {
		case errors.Is(err, opendivdb.ErrCollectionDeleted):
			return // It changed nothing.
		case err != nil && !errors.Is(err, opendivdb.ErrUnavailable):
			t.Fatal(err)
		}
		if value == "" {
			expected.forget(collection + "/" + id)
		} else {
			expected.noteNewCollection(collection)
			expected.written(collection+"/"+id, strconv.Quote(value))
		}
	}
	// reopenMain closes the main copy, sometimes under its server, and calls whileClosed before it opens it again.
	reopenMain := func(whileClosed func()) {
		show()
		_ = both.database.Close() // It can return why a collection refused changes.
		if random.IntN(2) == 0 {
			time.Sleep(time.Duration(random.IntN(20*60)) * time.Second)
		}
		if err := stopServer(); err != nil {
			t.Fatal(err)
		}
		both.whileClosed(t, whileClosed)
		setLimits()
		stopServer = both.connection.start(t, both.server)
	}
	reopenBackup := func(whileClosed func()) {
		if err := stopBackup(); err != nil {
			t.Fatal(err)
		}
		both.whileBackupIsClosed(t, whileClosed)
		stopBackup = run(t, both.backup)
	}
	damageDataFiles := func(folder string) {
		if files, err := filepath.Glob(filepath.Join(folder, "*.data")); err != nil {
			t.Fatal(err)
		} else if len(files) > 0 {
			testdamage.Collection{Folder: folder}.DataFiles(t)
		}
	}
	isReadable := func(database *opendivdb.Database, collection, id string) bool {
		_, err := database.Collection(collection).Document(id)
		return err == nil
	}

	for step := range 100 {
		collection, id := collections[random.IntN(3)], []string{"document ", "Document "}[random.IntN(5)/4]+fmt.Sprint(random.IntN(9))
		switch action := random.IntN(32); {
		case action < 9:
			if isInPlace(collection) {
				change(collection, id, fmt.Sprint("step ", step))
			}
		case action < 12:
			if isInPlace(collection) {
				change(collection, id, "") // It may not exist.
			}
		case action < 13:
			if isInPlace(collection) && isReadable(both.database, collection, id) {
				damage(t, both.mainFolder, collection, id)
			}
		case action < 14:
			if isReadable(both.backup.Database(), collection, id) {
				damage(t, both.backupFolder, collection, id)
				expected.lost(collection + "/" + id)
			}
		case action < 16:
			bytes := 1 + random.IntN(20_000)
			change := func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, bytes) }
			if random.IntN(2) == 0 {
				change = slowly(500 + bytes)
			}
			both.connection.ChangeConnections(change)
			both.connection.Interrupt()
		case action < 17:
			if err := stopServer(); err != nil {
				t.Fatal(err)
			}
			setLimits()
			stopServer = both.connection.start(t, both.server)
		case action < 18:
			if err := stopBackup(); err != nil {
				t.Fatal(err)
			}
			stopBackup = run(t, both.backup)
		case action < 19:
			if hidden != "" {
				show()
			} else if _, err := os.Stat(folderOf(collection)); err == nil && collection != away {
				if err := os.Chmod(folderOf(collection), 0); err != nil {
					t.Fatal(err)
				}
				hidden = collection
			}
		case action < 20:
			reopenMain(func() {})
		case action < 21:
			switch cause := random.IntN(5); {
			case cause == 0 && collection != away:
				reopenMain(func() { loseCollection(t, both.mainFolder, collection) })
				expected.forAll(collection, expected.forget) // The backup removes them if they are few.
			case cause == 1 && collection != away:
				reopenMain(func() { damageDataFiles(folderOf(collection)) })
			case cause == 2:
				reopenBackup(func() { damageDataFiles(filepath.Join(both.backupFolder, collection)) })
				expected.forAll(collection, expected.lost)
			}
		case action < 24:
			if away != "" {
				arrive()
				away = ""
			} else if _, err := os.Stat(folderOf(collection)); err == nil {
				place, volume := folderOf(collection), filepath.Join(t.TempDir(), "volume")
				reopenMain(func() {
					if err := errors.Join(os.Rename(place, volume), os.Mkdir(place, 0o755)); err != nil {
						t.Fatal(err)
					}
					if random.IntN(2) == 0 {
						forgetCollections(t, both.mainFolder)
					}
				})
				away, arrive = collection, func() {
					if err := errors.Join(os.Remove(place), os.Rename(volume, place)); err != nil {
						t.Fatal(err)
					}
				}
				// Often, the volume arrives while the backup compares. The main copy looks for it once a second, so each step takes longer
				// here.
				if random.IntN(3) > 0 {
					both.connection.ChangeConnections(slowly(300 + random.IntN(300)))
					both.connection.Interrupt()
					for wait := 0; wait < 600 && !both.backup.Status().Connected; wait++ {
						time.Sleep(100 * time.Millisecond)
					}
					time.Sleep(time.Duration(random.IntN(40_000)) * time.Millisecond)
					arrive()
					away = ""
				}
			}
		case action < 29:
			if random.IntN(2) == 0 && isInPlace(collection) {
				change(collection, id, fmt.Sprint("before deletion ", step))
			}
			// It can also be missing or hidden. Then its files cannot always be closed, but it is deleted nevertheless.
			err := both.database.DeleteCollection(collection)
			if err != nil && !errors.Is(err, opendivdb.ErrCollectionDeleted) && !errors.Is(err, opendivdb.ErrNotFound) {
				t.Fatal(err)
			}
			if deletion, isDeleted := deletedIn(t, both.database)[collection]; isDeleted {
				expected.deleted[collection] = true
				expected.deletions[deletionTime{collection, deletion.DeletedAt}] = true
			}
		case action < 31:
			for deleted := range deletedIn(t, both.database) {
				collection = deleted
			}
			if err := both.database.RestoreCollection(collection); err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
				t.Fatal(err)
			}
			if random.IntN(2) == 0 && isInPlace(collection) {
				change(collection, id, fmt.Sprint("after restoration ", step))
			}
		case action < 32 && random.IntN(2) == 0:
			isAlone := random.IntN(4) > 0 // A day with a backup takes long, because it compares every few minutes.
			if isAlone {
				if err := stopServer(); err != nil {
					t.Fatal(err)
				}
				expected.noteMissed(t, both.database, both.backup)
			}
			time.Sleep(gracePeriod + time.Minute) // The end for everything that is deleted.
			if isAlone {
				stopServer = both.connection.start(t, both.server)
			}
			if isInPlace(collection) {
				change(collection, id, fmt.Sprint("maybe in a new collection ", step))
			}
		default:
			time.Sleep(time.Duration(random.IntN(20*60)) * time.Second)
		}
		if random.IntN(3) == 0 {
			synctest.Wait()
			expected.check(t, fmt.Sprint("after step ", step), both.database, both.backup)
		}
	}

	if away != "" {
		arrive()
	}
	both.connection.ChangeConnections(nil)
	both.connection.Interrupt()
	// Nothing on the main copy stays damaged, because the backup could not have that.
	reopenMain(func() {})
	time.Sleep(25 * time.Minute)
	synctest.Wait()
	expected.check(t, "before the main copy is repaired", both.database, both.backup)
	// If the main copy lost its list, nobody knows what became of a collection, and the backup keeps it as it is. It also reports that it keeps
	// one if it only knows an earlier deletion than the one that became final.
	mayBeKept := func(marks []opendivdb.CollectionMark, collection string) bool {
		hasMark := slices.ContainsFunc(marks, func(mark opendivdb.CollectionMark) bool { return mark.Collection == collection })
		return !hasMark || slices.Contains(both.backup.replica.Kept(), collection)
	}
	both.expectMarks(t, mayBeKept)
	// A repair makes the main copy forget its list, and then a deleted collection is in use again, also a damaged one.
	for {
		damaged, unopened := damagedCollections(t, both.database)
		if len(damaged)+len(unopened) == 0 {
			break
		}
		repairCollection(t, both, append(damaged, unopened...)[0], reopenMain)
	}
	if _, unopened := damagedCollections(t, both.backup.Database()); len(unopened) > 0 {
		reopenBackup(func() {
			for _, collection := range unopened {
				removeFolder(t, both.backupFolder, collection)
			}
		})
	}
	time.Sleep(25 * time.Minute) // The end of a pause and two comparisons.
	synctest.Wait()

	// The backup has everything that the main copy has, and more only where it kept something. There, the owner decides now.
	kept := both.backup.replica.Kept()
	main, backup := contentsOf(t, both.database), contentsOf(t, both.backup.Database())
	for name, content := range main {
		if backup[name] != content {
			t.Errorf("%s is %q in the backup, want %q", name, backup[name], content)
		}
	}
	for name, content := range backup {
		collection, _ := filepath.Split(name)
		if _, found := main[name]; !found && content != "unreadable" && !slices.Contains(kept, filepath.Clean(collection)) {
			t.Errorf("the backup still has %s", name)
		}
	}
	damaged, _ := damagedCollections(t, both.backup.Database())
	for _, collection := range damaged {
		if !slices.Contains(kept, collection) {
			t.Errorf("the backup did not repair %s", collection)
		}
	}
	deletedInBackup := deletedIn(t, both.backup.Database())
	reopenBackup(func() {
		for _, collection := range kept {
			if _, isDeleted := deletedInBackup[collection]; isDeleted {
				// The list of the backup has the earlier deletion, so without its files, the collection would still be kept. The status says that
				// the backup must start again without its data then.
				if err := errors.Join(os.RemoveAll(both.backupFolder), os.Mkdir(both.backupFolder, 0o755)); err != nil {
					t.Fatal(err)
				}
				return
			}
			removeFolder(t, both.backupFolder, collection)
		}
	})
	synctest.Wait()
	both.expectEqual(t)
	both.expectMarks(t, mayBeKept)
	deleted := deletedIn(t, both.database)
	for _, collection := range both.backup.replica.Kept() {
		// The record about a deleted collection ends only with its files, because the collection can be restored until then.
		if _, isDeleted := deleted[collection]; !isDeleted {
			t.Errorf("%s is still kept", collection)
		}
	}
}

// damagedCollections returns the collections with anything that cannot be read, and those that cannot be opened at all.
func damagedCollections(t testing.TB, database *opendivdb.Database) (damaged, unopened []string) {
	t.Helper()
	collections, err := database.Collections()
	if err != nil {
		t.Fatal(err)
	}
	for _, collection := range collections {
		if collection.Err != nil {
			unopened = append(unopened, collection.Name)
			continue
		}
		for _, err := range database.Collection(collection.Name).All() {
			if err != nil {
				damaged = append(damaged, collection.Name)
				break
			}
		}
	}
	return damaged, unopened
}

// repairCollection creates a collection of the main copy again, with everything in it that can be read, which can be nothing.
func repairCollection(t testing.TB, both *pair, collection string, reopenMain func(whileClosed func())) {
	t.Helper()
	var readable []opendivdb.Document
	for document, err := range both.database.Collection(collection).All() {
		if err == nil {
			readable = append(readable, document)
		}
	}
	reopenMain(func() { loseCollection(t, both.mainFolder, collection) })
	for _, document := range readable {
		write(t, both.database, collection, document.ID, document.Data)
	}
}

// Whenever WaitForBackup says that a backup has everything, it has, whatever happened to the connection, both programs and the
// documents. It is run like TestRandomInterruptions.
func TestRandomWaits(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seedCount; seed++ {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { waitAtRandom(t, rand.New(rand.NewPCG(seed, 1))) })
		})
	}
}

// waited is what the backup had at the moment when WaitForBackup returned: the numbers in the documents, by ID.
type waited struct {
	err    error
	copied map[string]int
}

func waitAtRandom(t *testing.T, random *rand.Rand) {
	both := newPair(t)
	setLimits := func() {
		both.server.limits.rememberedChanges = 5 + random.IntN(100)
		both.server.limits.answerDocuments = 1 + random.IntN(5)
		both.server.limits.listNames = 1 + random.IntN(5)
	}
	setLimits()
	both.backup.readTime = -1
	both.fill(t, 20)
	stopServer, stopBackup := both.connection.start(t, both.server), run(t, both.backup)
	synctest.Wait()

	// Each write and each deletion has a number. These are the latest ones of each document.
	written, deleted := make(map[string]int), make(map[string]int)
	// ended is nil while nobody waits. Otherwise, wanted has the latest numbers from before the waiting began.
	var ended chan waited
	var wanted map[string]int
	stopWaiting := func() {}
	defer func() { stopWaiting() }()
	startWaiting := func(longest time.Duration) {
		wanted = make(map[string]int)
		for _, id := range append(slices.Collect(maps.Keys(written)), slices.Collect(maps.Keys(deleted))...) {
			wanted[id] = max(written[id], deleted[id])
		}
		ctx, cancel := context.WithTimeout(t.Context(), longest)
		stopWaiting = cancel
		ended = make(chan waited, 1)
		go func(ended chan<- waited) {
			result := waited{err: both.server.WaitForBackup(ctx), copied: make(map[string]int)}
			if result.err != nil {
				ended <- result
				return
			}
			for document, err := range both.backup.Database().Collection("Herbs").All() {
				var number int
				if err := errors.Join(err, document.DataTo(&number)); err != nil {
					t.Errorf("reading the backup: %v", err)
				}
				result.copied[document.ID] = number
			}
			ended <- result
		}(ended)
	}
	check := func(result waited) {
		for id, number := range wanted {
			if deleted[id] > number {
				continue // The backup may not have heard of it yet and still have an older version.
			}
			if copied, found := result.copied[id]; found && copied < number {
				t.Errorf("the backup has number %d of document %s, want at least %d", copied, id, number)
			} else if !found && deleted[id] < number {
				t.Errorf("the backup does not have document %s, want at least number %d", id, number)
			}
		}
	}

	for step := 1; step <= 300; step++ {
		id := fmt.Sprint(random.IntN(12))
		switch action := random.IntN(20); {
		case action < 9:
			write(t, both.database, "Herbs", id, step)
			written[id] = step
		case action < 11:
			if written[id] > deleted[id] {
				remove(t, both.database, "Herbs", id)
				deleted[id] = step
			}
		case action < 13:
			change := slowly(200 + random.IntN(5000))
			if bytes := 1 + random.IntN(20_000); random.IntN(2) == 0 {
				change = func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, bytes) }
			}
			both.connection.ChangeConnections(change)
			both.connection.Interrupt()
		case action < 14 && random.IntN(3) == 0:
			if err := stopServer(); err != nil {
				t.Fatal(err)
			}
			setLimits()
			stopServer = both.connection.start(t, both.server)
		case action < 14 && random.IntN(3) == 0:
			if err := stopBackup(); err != nil {
				t.Fatal(err)
			}
			if random.IntN(2) == 0 {
				synctest.Wait() // Whoever was told that this backup has everything has looked at it now.
				both.backup = both.connection.backup(t, opendivdb.Config{}, testKey)
				both.backup.readTime = -1
			}
			stopBackup = run(t, both.backup)
		case action < 17 && ended == nil:
			startWaiting(time.Duration(1+random.IntN(300)) * time.Second)
		default:
			time.Sleep(time.Duration(random.IntN(5000)) * time.Millisecond)
		}
		select {
		case result := <-ended:
			if result.err == nil {
				check(result)
			}
			ended = nil
		default:
		}
	}

	// With a connection that works, waiting ends well.
	stopWaiting()
	if ended != nil {
		<-ended
	}
	both.connection.ChangeConnections(nil)
	both.connection.Interrupt()
	synctest.Wait() // The server may just have been started.
	startWaiting(time.Hour)
	if result := <-ended; result.err != nil {
		t.Errorf("WaitForBackup returned %v", result.err)
	} else {
		check(result)
	}
}
