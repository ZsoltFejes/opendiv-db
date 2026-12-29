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
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

var (
	firstSeed = flag.Uint64("first-seed", 1, "seed of the first run of TestRandomInterruptions")
	seedCount = flag.Uint64("seeds", 10, "number of runs of TestRandomInterruptions")
)

// Whatever happens in whatever order, both copies are equal when it is over and the owner has accepted the losses. For more runs:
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

func interruptAtRandom(t *testing.T, random *rand.Rand) {
	both := newPair(t)
	setLimits := func() {
		both.server.limits = limits{
			requestBytes: 16 << 20, rememberedChanges: 5 + random.IntN(100), listNames: 1 + random.IntN(10), listTime: time.Second,
			answerDocuments: 1 + random.IntN(10), answerBytes: 1 + random.IntN(5000), strangers: 100, backups: 100,
		}
	}
	setLimits()
	if random.IntN(2) == 0 {
		both.backup.readTime = -1
	}
	stopServer, stopBackup := both.start(t)
	// Opened before anything is damaged, because Open refuses a database in which it can read nothing.
	otherProgram := openDatabase(t, opendivdb.Config{Path: both.mainFolder})
	collections := []string{"Fruits", "Herbs", "Nuts"}
	folderOf := func(collection string) string { return filepath.Join(both.mainFolder, collection) }
	hidden := "" // the collection whose folder cannot be read at the moment
	show := func() {
		if hidden != "" {
			if err := os.Chmod(folderOf(hidden), 0o755); err != nil {
				t.Fatal(err)
			}
			hidden = ""
		}
	}
	defer show()

	name := func() (collection, id string) {
		return collections[random.IntN(3)], []string{"document ", "Document "}[random.IntN(5)/4] + fmt.Sprint(random.IntN(9))
	}
	for step := range 100 {
		collection, id := name()
		switch action := random.IntN(22); {
		case action < 8:
			if collection != hidden {
				write(t, both.database, collection, id, fmt.Sprint("step ", step))
			}
		case action < 11:
			if collection != hidden {
				// It may not exist.
				_ = both.database.Collection(collection).Delete(id)
			}
		case action < 12: // Another program damages or repairs a document without a notice.
			if collection != hidden && random.IntN(2) == 0 {
				writeFile(t, both.mainFolder, collection, id, "damaged")
			} else if collection != hidden {
				write(t, otherProgram, collection, id, "repaired")
			}
		case action < 13:
			writeFile(t, both.backupFolder, collection, id, "damaged in the backup")
		case action < 15:
			bytes := 1 + random.IntN(20_000)
			both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, bytes) })
			both.connection.Interrupt()
		case action < 16:
			if err := stopServer(); err != nil {
				t.Fatal(err)
			}
			setLimits()
			stopServer = both.connection.start(t, both.server)
		case action < 17:
			if err := stopBackup(); err != nil {
				t.Fatal(err)
			}
			stopBackup = run(t, both.backup)
		case action < 18:
			if hidden != "" {
				show()
			} else if _, err := os.Stat(folderOf(collection)); err == nil {
				if err := os.Chmod(folderOf(collection), 0); err != nil {
					t.Fatal(err)
				}
				hidden = collection
			}
		case action < 19: // Somebody removes a file by hand.
			if collection != hidden {
				if err := os.Remove(filepath.Join(folderOf(collection), id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
					t.Fatal(err)
				}
			}
		case action < 20 && random.IntN(4) == 0:
			if collection != hidden {
				if err := os.RemoveAll(folderOf(collection)); err != nil {
					t.Fatal(err)
				}
			}
		default:
			time.Sleep(time.Duration(random.IntN(20*60)) * time.Second)
		}
		if random.IntN(3) == 0 {
			synctest.Wait()
		}
	}

	show()
	both.connection.ChangeConnections(nil)
	both.connection.Interrupt()
	// Nothing on the main copy stays damaged, because the backup could not have that.
	for name, content := range contentsOf(t, both.database) {
		if content == "unreadable" {
			collection, id := filepath.Split(name)
			write(t, both.database, filepath.Clean(collection), id, "repaired in the end")
		}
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
	for name := range backup {
		collection, _ := filepath.Split(name)
		if _, found := main[name]; !found && !slices.Contains(kept, filepath.Clean(collection)) {
			t.Errorf("the backup still has %s", name)
		}
	}
	if err := stopBackup(); err != nil {
		t.Fatal(err)
	}
	for _, collection := range kept {
		if err := os.RemoveAll(filepath.Join(both.backupFolder, collection)); err != nil {
			t.Fatal(err)
		}
	}
	run(t, both.backup)
	synctest.Wait()
	both.expectEqual(t)
	if kept := both.backup.replica.Kept(); len(kept) != 0 {
		t.Errorf("%q are still kept", kept)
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
