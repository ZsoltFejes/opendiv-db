package opendivdb

import (
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/disk/simulated"
)

// openInside opens a database on a disk of the test.
func openInside(t testing.TB, d disk.Disk, config Config) *Database {
	t.Helper()
	if config.Path == "" {
		config.Path = "/db"
	}
	database, err := openDatabase(d, config, asMainCopy)
	if err != nil {
		t.Fatalf("openDatabase: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database
}

func newDisk() *simulated.Disk { return newRandomDisk(1) }

// newRandomDisk returns a drive whose power failures are different for each seed.
func newRandomDisk(seed uint64) *simulated.Disk { return simulated.New(rand.New(rand.NewPCG(1, seed))) }

func writeInside(t testing.TB, database *Database, collection, id string, value any) {
	t.Helper()
	if _, err := database.Collection(collection).Write(id, value); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

// observedDisk calls a hook before a file is created or flushed, whose error takes the place of doing that.
type observedDisk struct {
	disk.Disk
	creating, flushing hook
}

// hook can be replaced while others call it.
type hook struct {
	function atomic.Pointer[func(path string) error]
}

func (h *hook) set(function func(path string) error) { h.function.Store(&function) }

func (h *hook) call(path string) error {
	if function := h.function.Load(); function != nil {
		return (*function)(path)
	}
	return nil
}

func passes(string) error { return nil }

type observedFile struct {
	disk.File
	path string
	disk *observedDisk
}

func (d *observedDisk) Create(path string) (disk.File, error) {
	if err := d.creating.call(path); err != nil {
		return nil, err
	}
	file, err := d.Disk.Create(path)
	if err != nil {
		return nil, err
	}
	return observedFile{file, path, d}, nil
}

func (d *observedDisk) Open(path string) (disk.File, error) {
	file, err := d.Disk.Open(path)
	if err != nil {
		return nil, err
	}
	return observedFile{file, path, d}, nil
}

func (f observedFile) Flush() error {
	if err := f.disk.flushing.call(f.path); err != nil {
		return err
	}
	return f.File.Flush()
}

func isDataFileOf(collection, path string) bool {
	return strings.Contains(path, "/"+collection+"/") && filepath.Ext(path) == ".data"
}

// fillDataFile writes so many documents that their data file must be split.
func fillDataFile(t testing.TB, database *Database, collection string) {
	t.Helper()
	for number := range 5100 {
		writeInside(t, database, collection, fmt.Sprint(number), number)
	}
}

func countDataFiles(t testing.TB, d disk.Disk, collection string) (count int) {
	t.Helper()
	entries, err := d.Entries("/db/" + collection)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name) == ".data" {
			count++
		}
	}
	return count
}

func TestWritesAreFlushedAfterASecond(t *testing.T) {
	for seed := range uint64(20) { // What an unflushed file keeps is random.
		synctest.Test(t, func(t *testing.T) {
			d := newRandomDisk(seed)
			var journalFlushes atomic.Int64
			observed := &observedDisk{Disk: d}
			observed.flushing.set(func(path string) error {
				if filepath.Ext(path) == ".journal" {
					journalFlushes.Add(1)
				}
				return nil
			})
			database := openInside(t, observed, Config{})
			writeInside(t, database, "Fruits", "first", 1)
			time.Sleep(10 * time.Second)
			journalFlushes.Store(0)
			writeInside(t, database, "Fruits", "apple", 1)
			time.Sleep(500 * time.Millisecond)
			writeInside(t, database, "Fruits", "pear", 1)
			time.Sleep(499 * time.Millisecond)
			synctest.Wait()
			if count := journalFlushes.Load(); count != 0 {
				t.Errorf("there were %d flushes before a second had passed", count)
			}
			time.Sleep(time.Millisecond)
			synctest.Wait()
			if count := journalFlushes.Load(); count != 1 {
				t.Errorf("there were %d flushes after a second, want 1", count)
			}
			time.Sleep(time.Hour)
			if count := journalFlushes.Load(); count != 1 {
				t.Errorf("without a write, there were %d flushes, want 1", count)
			}
			d.FailPower()
			database = openInside(t, d, Config{})
			for _, id := range []string{"apple", "pear"} {
				if _, err := database.Collection("Fruits").Document(id); err != nil {
					t.Errorf("after a power failure, Document returned %v", err)
				}
			}
		})
	}
}

func TestFlushedWritesSurvivePowerFailure(t *testing.T) {
	for seed := range uint64(20) { // What an unflushed file keeps is random.
		d := newRandomDisk(seed)
		database := openInside(t, d, Config{FlushWrites: true})
		writeInside(t, database, "Fruits", "apple", 1)
		writeInside(t, database, "Fruits", "pear", 1)
		if err := database.Collection("Fruits").Delete("apple"); err != nil {
			t.Fatal(err)
		}
		d.FailPower()
		fruits := openInside(t, d, Config{}).Collection("Fruits")
		if _, err := fruits.Document("apple"); !errors.Is(err, ErrNotFound) {
			t.Errorf("the deleted document returned %v, want ErrNotFound", err)
		}
		if _, err := fruits.Document("pear"); err != nil {
			t.Errorf("the written document returned %v", err)
		}
	}
}

func TestSlowWorkDoesNotDelayFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		goOn := make(chan struct{})
		var isHanging, isFlushed atomic.Bool
		observed := &observedDisk{Disk: newDisk()}
		database := openInside(t, observed, Config{})
		writeInside(t, database, "Slow", "first", 1)
		writeInside(t, database, "Fast", "first", 1)
		time.Sleep(10 * time.Second)
		observed.creating.set(func(path string) error {
			if isDataFileOf("Slow", path) {
				isHanging.Store(true)
				<-goOn
			}
			return nil
		})
		observed.flushing.set(func(path string) error {
			if strings.HasPrefix(path, "/db/Fast/") {
				isFlushed.Store(true)
			}
			return nil
		})
		for number := 0; !isHanging.Load(); number++ { // Another write would have to wait for the split.
			if number > 10_000 {
				t.Fatal("the data file of the slow collection is not split")
			}
			writeInside(t, database, "Slow", fmt.Sprint(number), number)
			synctest.Wait()
		}
		writeInside(t, database, "Fast", "apple", 1)
		time.Sleep(time.Second)
		synctest.Wait()
		if !isFlushed.Load() {
			t.Error("the fast collection was not flushed within a second")
		}
		close(goOn)
	})
}

// Each volume can take its time, but no other one may wait for it.
func TestVolumeThatHangsDoesNotDelayFlushes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		observed, goOn := &observedDisk{Disk: d}, make(chan struct{})
		database := openInside(t, observed, Config{})
		for _, collection := range []string{"Fruits", "Herbs", "Slow"} {
			writeInside(t, database, collection, "first", 1)
		}
		time.Sleep(10 * time.Second)
		var running, most atomic.Int64
		var flushed sync.Map // the names of the collections
		observed.flushing.set(func(path string) error {
			if strings.HasPrefix(path, "/db/Slow/") {
				most.Store(max(most.Load(), running.Add(1)))
				<-goOn
				running.Add(-1)
			}
			flushed.Store(filepath.Base(filepath.Dir(path)), true)
			return nil
		})
		for number := range 5 {
			writeInside(t, database, "Slow", fmt.Sprint(number), 1)
			time.Sleep(10 * time.Second)
		}
		for _, collection := range []string{"Fruits", "Herbs"} {
			writeInside(t, database, collection, "apple", 1)
		}
		time.Sleep(flushDelay)
		synctest.Wait()
		for _, collection := range []string{"Fruits", "Herbs"} {
			if _, isFlushed := flushed.Load(collection); !isFlushed {
				t.Errorf("a second after a write to %s, it is not on the drive", collection)
			}
		}
		closed := make(chan error, 1)
		go func() { closed <- database.Close() }()
		time.Sleep(time.Minute)
		if len(closed) != 0 {
			t.Error("Close did not wait for the flush")
		}
		close(goOn)
		if err := <-closed; err != nil || most.Load() != 1 {
			t.Errorf("Close returned %v, and %d flushes of one collection ran at the same time, want 1", err, most.Load())
		}
	})
}

// hangingDisk does not answer when somebody looks into one folder, like a network volume whose server is away.
type hangingDisk struct {
	disk.Disk
	place   string
	isAway  atomic.Bool
	waiting chan struct{}
	back    chan struct{}
}

func (d *hangingDisk) Entries(path string) ([]disk.Entry, error) {
	if path == d.place && d.isAway.Load() {
		select {
		case d.waiting <- struct{}{}:
		default:
		}
		<-d.back
	}
	return d.Disk.Entries(path)
}

// While a volume does not answer, Close does not end, because a call is still looking into it. The other collections can be used meanwhile,
// and a program that closes the database then loses nothing.
func TestVolumeThatDoesNotAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newDisk()
		for _, path := range []string{"/db", "/db/Slow"} { // The empty folder can be the place of a volume.
			if err := d.CreateFolder(path); err != nil {
				t.Fatal(err)
			}
		}
		volume := &hangingDisk{Disk: d, place: "/db/Slow", waiting: make(chan struct{}, 1), back: make(chan struct{})}
		database := openInside(t, volume, Config{})
		writeInside(t, database, "Herbs", "basil", 1)
		time.Sleep(2 * time.Second) // Listing the collections looks into a folder again only after a second.

		volume.isAway.Store(true)
		listed, closed := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := database.Collections()
			listed <- err
		}()
		<-volume.waiting
		writeInside(t, database, "Fruits", "apple", 1)
		go func() { closed <- database.Close() }()
		select {
		case err := <-listed:
			t.Errorf("Collections returned %v while the disk did not answer", err)
			listed <- err
		case err := <-closed:
			t.Errorf("Close returned %v while the disk did not answer", err)
			closed <- err
		case <-time.After(time.Minute):
		}

		close(volume.back)
		if err := errors.Join(<-listed, <-closed); err != nil {
			t.Errorf("after the volume was back: %v", err)
		}
		again := openInside(t, d, Config{})
		for collection, id := range map[string]string{"Herbs": "basil", "Fruits": "apple"} {
			if _, err := again.Collection(collection).Document(id); err != nil {
				t.Error(err)
			}
		}
	})
}

func TestWorkIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts atomic.Int64
		observed := &observedDisk{Disk: newDisk()}
		database := openInside(t, observed, Config{})
		writeInside(t, database, "Fruits", "first", 1)
		observed.creating.set(func(path string) error {
			if isDataFileOf("Fruits", path) && attempts.Add(1) <= 3 {
				return syscall.ENOSPC
			}
			return nil
		})
		fillDataFile(t, database, "Fruits")
		for failures, pause := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second} {
			synctest.Wait()
			if attempts.Load() != int64(failures+1) || countDataFiles(t, observed, "Fruits") != 1 {
				t.Fatalf("before a pause of %v, there were %d attempts", pause, attempts.Load())
			}
			time.Sleep(pause)
		}
		synctest.Wait()
		if count := countDataFiles(t, observed, "Fruits"); count < 2 {
			t.Errorf("there are %d data files, so nothing was split", count)
		}
		writeInside(t, database, "Fruits", "last", 1)
	})
}

// A panic in a goroutine would end the whole program.
func TestPanicInBackground(t *testing.T) {
	for _, during := range []string{"flush", "work"} {
		synctest.Test(t, func(t *testing.T) {
			observed := &observedDisk{Disk: newDisk()}
			database := openInside(t, observed, Config{})
			writeInside(t, database, "Fruits", "first", 1)
			writeInside(t, database, "Others", "first", 1)
			time.Sleep(10 * time.Second)
			fail := func(path string) error {
				if strings.HasPrefix(path, "/db/Fruits/") {
					panic("only for this test")
				}
				return nil
			}
			if during == "flush" {
				observed.flushing.set(fail)
				writeInside(t, database, "Fruits", "apple", 1)
			} else {
				observed.creating.set(fail)
				for number := range 10_000 { // until the data file is split
					if _, err := database.Collection("Fruits").Write(fmt.Sprint(number), number); err != nil {
						break // The check below says whether it is the right error.
					}
				}
			}
			time.Sleep(2 * time.Second)
			synctest.Wait()
			observed.creating.set(passes)
			observed.flushing.set(passes)
			if _, err := database.Collection("Fruits").Write("pear", 1); !errors.Is(err, ErrUnavailable) {
				t.Errorf("after a panic during the %s, Write returned %v, want ErrUnavailable", during, err)
			}
			if _, err := database.Collection("Fruits").Document("first"); err != nil {
				t.Errorf("after a panic during the %s, Document returned %v", during, err)
			}
			writeInside(t, database, "Others", "apple", 1)
			if err := database.Close(); !errors.Is(err, ErrUnavailable) {
				t.Errorf("after a panic during the %s, Close returned %v, want ErrUnavailable", during, err)
			}
		})
	}
}

// The drive was full for a moment, and nothing was written since.
func TestRefusals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observed := &observedDisk{Disk: disk.System{}}
		replica, err := openReplica(observed, Config{Path: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		for _, collection := range []string{"Fruits", "Herbs"} {
			if err := replica.Store(Document{Collection: collection, ID: "first", Data: []byte("1")}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(5 * time.Second)
		if refusals, err := replica.Refusals(); err != nil || len(refusals) != 0 {
			t.Errorf("without a problem, Refusals returned %v, %v", refusals, err)
		}
		observed.flushing.set(func(path string) error {
			if strings.Contains(path, "/Fruits/") {
				return syscall.ENOSPC
			}
			return nil
		})
		if err := replica.Store(Document{Collection: "Fruits", ID: "last", Data: []byte("1")}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		observed.flushing.set(passes)
		time.Sleep(time.Hour)
		refusals, err := replica.Refusals()
		if err != nil || len(refusals) != 1 || refusals[0].Name != "Fruits" || !errors.Is(refusals[0].Err, ErrUnavailable) || !errors.Is(refusals[0].Err, syscall.ENOSPC) {
			t.Errorf("Refusals returned %v, %v, want Fruits because the drive was full", refusals, err)
		}
		if _, err := replica.Database().Collection("Fruits").Document("last"); err != nil {
			t.Errorf("reading returned %v", err)
		}
		_ = replica.Close() // It says that not everything was flushed.
		if _, err := replica.Refusals(); !errors.Is(err, ErrClosed) {
			t.Errorf("after Close, Refusals returned %v, want ErrClosed", err)
		}
	})
}

// All data files grow at the same speed, so in a large collection, many need to be split at the same time.
func TestCloseDoesNotWaitForAllMaintenance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observed := &observedDisk{Disk: newDisk()}
		database := openInside(t, observed, Config{})
		fillDataFile(t, database, "Fruits")
		time.Sleep(time.Minute)
		if count := countDataFiles(t, observed, "Fruits"); count < 2 {
			t.Fatalf("there are %d data files, want 2 that can grow", count)
		}
		// Both files get too large while nothing can be done about it.
		observed.creating.set(func(path string) error {
			if isDataFileOf("Fruits", path) {
				return syscall.ENOSPC
			}
			return nil
		})
		for number := range 11_000 {
			writeInside(t, database, "Fruits", fmt.Sprint("more ", number), number)
		}
		synctest.Wait()
		created, closed := 0, make(chan error, 1)
		observed.creating.set(func(path string) error {
			if !isDataFileOf("Fruits", path) {
				return nil
			}
			if created++; created == 1 {
				go func() { closed <- database.Close() }()
				<-database.repository.lifetime.ended
			}
			return nil
		})
		time.Sleep(2 * time.Minute)
		if err := <-closed; err != nil {
			t.Error(err)
		}
		if created != 2 {
			t.Errorf("%d data files were created, want the 2 that take the place of one", created)
		}
	})
}

func TestCloseWaitsForRunningCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		goOn := make(chan struct{})
		observed := &observedDisk{Disk: newDisk()}
		database := openInside(t, observed, Config{FlushWrites: true})
		writeInside(t, database, "Fruits", "first", 1)
		observed.flushing.set(func(string) error { <-goOn; return nil })
		written, closed := make(chan error, 1), make(chan error, 2)
		go func() {
			_, err := database.Collection("Fruits").Write("apple", 1)
			written <- err
		}()
		synctest.Wait()
		for range 2 { // The second call returns when everything is closed too.
			go func() { closed <- database.Close() }()
		}
		synctest.Wait()
		if _, err := database.Collection("Fruits").Document("first"); !errors.Is(err, ErrClosed) {
			t.Errorf("a call during Close returned %v, want ErrClosed", err)
		}
		if len(written) != 0 || len(closed) != 0 {
			t.Errorf("%d writes and %d calls of Close returned before the flush", len(written), len(closed))
		}
		close(goOn)
		if err := errors.Join(<-written, <-closed, <-closed); err != nil {
			t.Error(err)
		}
	})
}

func TestCloseWaitsForBackgroundWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openInside(t, newDisk(), Config{})
		for _, background := range []*worker{database.repository.flusher, database.repository.maintainer} {
			background.do = func(string) error { time.Sleep(time.Minute); return nil }
			background.request("Fruits")
		}
		time.Sleep(2 * time.Second)
		start := time.Now()
		if err := database.Close(); err != nil {
			t.Error(err)
		}
		if waited := time.Since(start); waited != 59*time.Second { // The flusher began a second later.
			t.Errorf("Close waited %v, want 59 seconds", waited)
		}
	})
}

// Each change of the list of the collections needs several flushes, and a main copy can have deleted many collections.
func TestCloseDuringTakeOver(t *testing.T) {
	const count = 20
	for name, isFinal := range map[string]bool{"deleted": false, "removed": true} {
		observed := &observedDisk{Disk: disk.System{}}
		replica, err := openReplica(observed, Config{Path: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		deletedAt := time.Unix(1000, 0)
		var deleted, gone []CollectionMark
		for number := range count {
			collection := fmt.Sprint("collection ", number)
			if err := replica.Store(Document{Collection: collection, ID: "apple", Data: []byte("1")}); err != nil {
				t.Fatal(err)
			}
			deleted = append(deleted, CollectionMark{Collection: collection, State: MarkDeleted, DeletedAt: deletedAt})
			gone = append(gone, CollectionMark{Collection: collection, State: MarkGone, DeletedAt: deletedAt, FinalDeletedAt: deletedAt})
		}
		marks := deleted
		if isFinal {
			if _, err := replica.TakeOver(deleted); err != nil {
				t.Fatal(err)
			}
			marks = gone
		}
		created, closed := 0, make(chan error, 1)
		observed.creating.set(func(path string) error {
			if !strings.HasPrefix(filepath.Base(path), ".opendivdb-collections-") {
				return nil
			}
			if created++; created == 1 {
				go func() { closed <- replica.Close() }()
				<-replica.database.repository.lifetime.ended
			}
			return nil
		})
		taken, err := replica.TakeOver(marks)
		if !errors.Is(err, ErrClosed) || len(taken.Blocked) != 0 {
			t.Errorf("%s: TakeOver returned %+v, %v, want ErrClosed", name, taken, err)
		}
		if err := <-closed; err != nil {
			t.Errorf("%s: Close returned %v", name, err)
		}
		if created != 2 {
			t.Errorf("%s: there were %d new copies of the list, want the 2 that were begun", name, created)
		}
	}
}

// Reading a large collection takes longer than whoever closes the database can wait.
func TestCloseDuringDocuments(t *testing.T) {
	database := openInside(t, newDisk(), Config{})
	for _, id := range []string{"apple", "cherry", "pear"} {
		writeInside(t, database, "Fruits", id, 1)
	}
	closed := make(chan error, 1)
	isClosing := false
	documents, err := database.repository.list("Fruits", func() error {
		if isClosing {
			t.Error("the list went on")
		} else {
			isClosing = true
			go func() { closed <- database.Close() }()
			<-database.repository.lifetime.ended
		}
		return nil
	})
	if !errors.Is(err, ErrClosed) {
		t.Errorf("the list returned %v, %v, want ErrClosed", documents, err)
	}
	if err := <-closed; err != nil {
		t.Error(err)
	}
}

// Another program can do something to the folder just before it is locked.
func TestFolderIsCheckedWithTheLock(t *testing.T) {
	d := newDisk()
	count := 0
	_, err := openDatabase(d, Config{Path: "/db"}, access{check: func(path string) error {
		if count++; count == 1 {
			return nil
		}
		if lock, err := d.Lock(path + "/.opendivdb-database"); !errors.Is(err, disk.ErrInUse) {
			t.Errorf("the folder is not locked during the second look: %v, %v", lock, err)
		}
		return ErrReplica
	}})
	if !errors.Is(err, ErrReplica) || count != 2 {
		t.Errorf("openDatabase returned %v after %d looks at the folder, want ErrReplica after 2", err, count)
	}
	openInside(t, d, Config{}) // The folder is not in use any more.
}

func TestFailedWriteChangesNothing(t *testing.T) {
	d := newDisk()
	database := openInside(t, d, Config{})
	writeInside(t, database, "Fruits", "apple", "old")
	d.SetSpace(0)
	if _, err := database.Collection("Fruits").Write("apple", "new"); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("Write returned %v, want ENOSPC", err)
	}
	for range 2 {
		if document, err := database.Collection("Fruits").Document("apple"); err != nil || string(document.Data) != `"old"` {
			t.Errorf("Document returned %s, %v, want the old one", document.Data, err)
		}
		d.SetSpace(1 << 20)
		if err := database.Close(); err != nil {
			t.Fatal(err)
		}
		database = openInside(t, d, Config{})
	}
}

// readCounter counts how many bytes are read from data files.
type readCounter struct {
	disk.Disk
	count atomic.Int64
}

type countedFile struct {
	disk.File
	counter *readCounter
}

func (r *readCounter) Open(path string) (disk.File, error) {
	file, err := r.Disk.Open(path)
	return countedFile{file, r}, err
}

func (f countedFile) ReadAt(target []byte, offset int64) (int, error) {
	count, err := f.File.ReadAt(target, offset)
	f.counter.count.Add(int64(count))
	return count, err
}

func TestMemoryLimit(t *testing.T) {
	d := newDisk()
	database := openInside(t, d, Config{})
	collections := []string{"Fruits", "Vegetables"}
	for number := range 1000 {
		for _, collection := range collections {
			writeInside(t, database, collection, fmt.Sprint(number), strings.Repeat("a", 100))
		}
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	const rounds = 10
	bytesRead := func(limit int64) int64 {
		counter := &readCounter{Disk: d}
		database := openInside(t, counter, Config{MemoryLimit: limit})
		for range rounds {
			for _, collection := range collections {
				if _, err := database.Collection(collection).Document("1"); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := database.Close(); err != nil {
			t.Fatal(err)
		}
		return counter.count.Load()
	}
	// With little memory, each read has to go through the whole file again.
	if plenty, little := bytesRead(0), bytesRead(1); little < rounds/2*plenty {
		t.Errorf("%d bytes were read with little memory, and %d with plenty", little, plenty)
	}
}

func TestWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var done []string
		failures := map[string]int{"b": 2, "panic": 1, "busy": 1}
		var worker *worker
		worker = newWorker(func(collection string) error {
			done = append(done, fmt.Sprintf("%s %v", collection, time.Since(started)))
			if collection == "again" && time.Since(started) < 3*time.Second {
				worker.request("again")
			}
			if failures[collection] > 0 {
				failures[collection]--
				if collection == "busy" {
					worker.request("busy") // It must not be tried again earlier because of this.
				}
				if collection == "panic" {
					panic("only for this test")
				}
				return errors.New("only for this test")
			}
			return nil
		}, time.Second, 5*time.Second)
		stopped, ended := make(chan struct{}), make(chan struct{})
		worker.request("early") // before there is anybody to do it
		go func() {
			defer close(ended)
			worker.run(stopped)
		}()
		time.Sleep(100 * time.Millisecond)
		worker.request("b")
		worker.request("early")
		time.Sleep(100 * time.Millisecond)
		worker.request("b")
		worker.request("panic")
		worker.request("busy")
		worker.request("again")
		time.Sleep(20 * time.Second)
		worker.request("late")
		close(stopped)
		<-ended
		worker.request("too late")
		want := []string{"early 1s", "b 1.1s", "panic 1.2s", "again 1.2s", "again 2.2s", "again 3.2s", "b 6.1s", "panic 6.2s", "b 16.1s", "busy 1.2s", "busy 6.2s"}
		slices.Sort(want)
		slices.Sort(done)
		if !slices.Equal(done, want) {
			t.Errorf("the worker did %v, want %v", done, want)
		}
	})
}

// A collection that refuses changes for good must not keep the drive busy, but a volume that comes back must be noticed.
func TestWorkerWaitsLongerAfterEachFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mutex sync.Mutex // for the variables that follow
		var seconds []int
		started, isFailing := time.Now(), true
		worker := newWorker(func(string) error {
			mutex.Lock()
			defer mutex.Unlock()
			seconds = append(seconds, int(time.Since(started).Seconds()))
			if isFailing {
				return errors.New("only for this test")
			}
			return nil
		}, 0, maintenanceRetry)
		stopped, ended := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(ended)
			worker.run(stopped)
		}()
		// expect compares the tries since the last call, and says whether those that follow fail.
		expect := func(when string, failsNext bool, want ...int) {
			t.Helper()
			synctest.Wait()
			mutex.Lock()
			defer mutex.Unlock()
			if !slices.Equal(seconds, want) {
				t.Errorf("%s, the worker tried after %v seconds, want %v", when, seconds, want)
			}
			seconds, started, isFailing = nil, time.Now(), failsNext
		}
		worker.request("Fruits")
		time.Sleep(4 * time.Minute)
		expect("while it failed", false, 0, 1, 3, 7, 15, 31, 63, 123, 183)
		time.Sleep(4 * time.Minute)
		expect("when it worked again", true, 3)
		worker.request("Fruits")
		time.Sleep(5 * time.Second)
		expect("after another failure", true, 0, 1, 3)
		close(stopped)
		<-ended
	})
}

// Work for a collection that is asked for while there is some is done afterwards, and the others do not wait for either.
func TestParallelWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mutex sync.Mutex
		var done []string
		started := time.Now()
		note := func(what string) {
			mutex.Lock()
			defer mutex.Unlock()
			done = append(done, fmt.Sprintf("%s %v", what, time.Since(started)))
		}
		worker := newWorker(func(collection string) error {
			note(collection)
			if collection == "slow" {
				time.Sleep(10 * time.Second)
				note("slow ended")
			}
			return nil
		}, time.Second, 0)
		worker.isParallel = true
		stopped, ended := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(ended)
			worker.run(stopped)
		}()
		worker.request("slow")
		time.Sleep(2 * time.Second)
		for range 3 {
			worker.request("slow")
			worker.request("fast")
			time.Sleep(2 * time.Second)
		}
		time.Sleep(4 * time.Second)
		close(stopped)
		<-ended
		want := []string{"slow 1s", "fast 3s", "fast 5s", "fast 7s", "slow ended 11s", "slow 11s", "slow ended 21s"}
		if !slices.Equal(done, want) {
			t.Errorf("the worker did %v, want %v", done, want)
		}
	})
}

func TestWorkerWithoutRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		counts := map[string]int{}
		worker := newWorker(func(collection string) error {
			counts[collection]++
			return errors.New("only for this test")
		}, time.Second, 0)
		stopped, ended := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(ended)
			worker.run(stopped)
		}()
		worker.request("a")
		time.Sleep(time.Minute)
		close(stopped)
		<-ended
		if want := map[string]int{"a": 1}; !maps.Equal(counts, want) {
			t.Errorf("the worker did %v, want %v", counts, want)
		}
	})
}

func TestLargestDocument(t *testing.T) {
	if err := checkSize(1 << 30); err != nil {
		t.Errorf("a document of 1 GiB: %v", err)
	}
	if err := checkSize(1<<30 + 1); err == nil {
		t.Error("a document of more than 1 GiB is accepted")
	}
}
