package replication

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

// pair is a main copy and a backup that are not connected yet.
type pair struct {
	mainFolder, backupFolder string
	database                 *opendivdb.Database
	server                   *Server
	connection               *network
	backup                   *Backup
}

func newPair(t testing.TB) *pair {
	t.Helper()
	return newPairIn(t, t.TempDir(), t.TempDir())
}

// gracePeriod is how long the main copy of a pair keeps deleted collections.
const gracePeriod = 24 * time.Hour

func (p *pair) mainConfig() opendivdb.Config {
	return opendivdb.Config{Path: p.mainFolder, KeepDeleted: gracePeriod}
}

func newPairIn(t testing.TB, mainFolder, backupFolder string) *pair {
	t.Helper()
	p := &pair{mainFolder: mainFolder, backupFolder: backupFolder, connection: &network{}}
	p.database = openDatabase(t, p.mainConfig())
	p.server = newServer(t, p.database)
	p.backup = p.connection.backup(t, opendivdb.Config{Path: backupFolder}, testKey)
	return p
}

// whileClosed closes the main copy for a moment, as if its program ended and started again. The server must be started again if it ran.
func (p *pair) whileClosed(t testing.TB, change func()) {
	t.Helper()
	if err := p.database.Close(); err != nil {
		t.Fatal(err)
	}
	change()
	limits := p.server.limits
	p.database = openDatabase(t, p.mainConfig())
	p.server = newServer(t, p.database)
	p.server.limits = limits
}

// whileBackupIsClosed does the same with the backup, which must not run.
func (p *pair) whileBackupIsClosed(t testing.TB, change func()) {
	t.Helper()
	if err := p.backup.Close(); err != nil {
		t.Fatal(err)
	}
	change()
	readTime := p.backup.readTime
	p.backup = p.connection.backup(t, opendivdb.Config{Path: p.backupFolder}, testKey)
	p.backup.readTime = readTime
}

// rebuildBackup starts with an empty folder, which is how the owner accepts what the main copy has. The backup must not run.
func (p *pair) rebuildBackup(t testing.TB) {
	t.Helper()
	p.whileBackupIsClosed(t, func() { p.backupFolder = t.TempDir() })
}

// damage makes a document unreadable in all files of a database without a key.
func damage(t testing.TB, folder, collection, id string) {
	t.Helper()
	testdamage.Collection{Folder: filepath.Join(folder, collection)}.Document(t, id)
}

func removeFolder(t testing.TB, folder, collection string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(folder, collection)); err != nil {
		t.Fatal(err)
	}
}

// loseCollection lets a closed main copy lose a collection together with the list that says that it was there.
func loseCollection(t testing.TB, folder, collection string) {
	t.Helper()
	removeFolder(t, folder, collection)
	forgetCollections(t, folder)
}

// forgetCollections lets a closed database lose the list of the collections, and writes it again from the folders that are there. Then nobody
// knows about the others.
func forgetCollections(t testing.TB, folder string) {
	t.Helper()
	for _, number := range []string{"1", "2"} {
		if err := os.Remove(filepath.Join(folder, ".opendivdb-collections-"+number)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := opendivdb.RebuildList(opendivdb.Config{Path: folder}); err != nil {
		t.Fatal(err)
	}
}

// makeUnavailable takes away the permission for a collection until the test ends or available is called. Before that, it waits until the
// last writes are on the drive, because a collection that cannot flush them stays unavailable until it is opened again.
func makeUnavailable(t testing.TB, folder, collection string) (available func()) {
	t.Helper()
	time.Sleep(2 * time.Second)
	synctest.Wait()
	path := filepath.Join(folder, collection)
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0o755) })
	if _, err := os.ReadDir(path); err == nil {
		t.Skip("this user can read everything")
	}
	return func() {
		if err := os.Chmod(path, 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

// start starts both sides and waits until nothing happens any more.
func (p *pair) start(t testing.TB) (stopServer, stopBackup func() error) {
	t.Helper()
	stopServer, stopBackup = p.connection.start(t, p.server), run(t, p.backup)
	synctest.Wait()
	return stopServer, stopBackup
}

func (p *pair) expectEqual(t testing.TB) {
	t.Helper()
	expectEqualCopies(t, p.database, p.backup)
	expectNoProblem(t, p.backup)
	if status := p.backup.Status(); status.UpToDate.IsZero() {
		t.Error("the backup is not up to date")
	}
}

// filesIn returns the time and content of each file, so that a file that was written again is noticed.
func filesIn(t testing.TB, folder string) map[string]string {
	t.Helper()
	files := make(map[string]string)
	err := filepath.WalkDir(folder, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		content, readErr := os.ReadFile(path)
		info, statErr := entry.Info()
		if err := errors.Join(readErr, statErr); err != nil {
			return err
		}
		files[path] = info.ModTime().Format(time.RFC3339Nano) + " " + string(content)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func expectSameFiles(t testing.TB, before, after map[string]string) {
	t.Helper()
	for path, content := range before {
		if after[path] != content {
			t.Errorf("%s was changed", path)
		}
	}
	for path := range after {
		if _, found := before[path]; !found {
			t.Errorf("%s was added", path)
		}
	}
}

// sampleDatabases returns databases with documents of all sizes, of which one is damaged.
func sampleDatabases(t testing.TB) map[string]*opendivdb.Database {
	t.Helper()
	databases := make(map[string]*opendivdb.Database)
	for kind, key := range map[string]string{"plain": "", "encrypted": mainKey} {
		folder := t.TempDir()
		database := openDatabase(t, opendivdb.Config{Path: folder, EncryptionKey: key})
		for _, collection := range []string{"Fruits", "Herbs", "Nuts"} {
			for number := range 40 {
				write(t, database, collection, fmt.Sprint(number), strings.Repeat("x", number*number*number))
			}
		}
		testdamage.Collection{Folder: filepath.Join(folder, "Herbs"), EncryptionKey: key}.Document(t, "7")
		databases[kind] = database
	}
	return databases
}

func TestFirstCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for name, database := range sampleDatabases(t) {
			connection, folder := &network{}, t.TempDir()
			server := newServer(t, database)
			connection.start(t, server)
			backup := connection.backup(t, opendivdb.Config{Path: folder, EncryptionKey: backupKey}, testKey)
			run(t, backup)
			synctest.Wait()

			readable, unreadable := contentsOf(t, database), 0
			for document, content := range readable {
				if content == "unreadable" {
					delete(readable, document)
					unreadable++
				}
			}
			copied := contentsOf(t, backup.Database())
			if len(readable) != 119 || len(copied) != len(readable) {
				t.Errorf("%s: %d of %d documents were copied", name, len(copied), len(readable))
			}
			for document, content := range readable {
				if copied[document] != content {
					t.Errorf("%s: %s is %q in the backup, want %q", name, document, copied[document], content)
				}
			}
			if status := backup.Status(); status.NotCopiedCount != unreadable || status.Problem != nil || status.UpToDate.IsZero() {
				t.Errorf("%s: with %d unreadable documents, the status is %+v", name, unreadable, status)
			}

			time.Sleep(time.Minute) // Until the files are flushed.
			before := filesIn(t, folder)
			_, position := backup.replica.Position()
			time.Sleep(15 * time.Minute) // The second comparison.
			synctest.Wait()
			expectSameFiles(t, before, filesIn(t, folder))
			if _, later := backup.replica.Position(); later != position {
				t.Errorf("%s: the second comparison fetched documents", name)
			}
		}
	})
}

func TestCatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		for _, id := range []string{"apple", "banana", "cherry", "date", "elderberry"} {
			write(t, both.database, "Fruits", id, 1)
		}
		stopServer, stopBackup := both.start(t)
		both.expectEqual(t)
		for _, serverEnds := range []bool{false, true} {
			if err := stopBackup(); err != nil {
				t.Fatal(err)
			}
			if serverEnds {
				if err := stopServer(); err != nil {
					t.Fatal(err)
				}
			}
			time.Sleep(time.Hour)
			write(t, both.database, "Fruits", "apple", fmt.Sprint("replaced ", serverEnds))
			write(t, both.database, "Fruits", fmt.Sprint("fig ", serverEnds), 1)
			write(t, both.database, "Herbs", fmt.Sprint("mint ", serverEnds), 1)
			remove(t, both.database, "Fruits", map[bool]string{false: "banana", true: "cherry"}[serverEnds])
			if serverEnds {
				stopServer = both.connection.start(t, both.server)
			}
			stopBackup = run(t, both.backup)
			synctest.Wait()
			both.expectEqual(t)
		}
	})
}

// The program with the main copy can start again while the backup runs.
func TestMainCopyStartsAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		stopServer, _ := both.start(t)
		if err := stopServer(); err != nil {
			t.Fatal(err)
		}
		both.connection.Listen().Close()
		write(t, both.database, "Fruits", "pear", 1)
		remove(t, both.database, "Fruits", "apple")
		both.whileClosed(t, func() { time.Sleep(100 * time.Second) }) // Too short for the next regular comparison.
		both.connection.start(t, both.server)
		time.Sleep(30 * time.Second) // The next attempt is 123 s after the end of the server.
		synctest.Wait()
		both.expectEqual(t)
	})
}

func TestComparisonRepairs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		var cherry opendivdb.Document
		for _, id := range []string{"apple", "banana", "cherry"} {
			cherry = write(t, both.database, "Fruits", id, 1)
		}
		both.start(t)
		// Only a comparison notices what is wrong in the backup.
		damage(t, both.backupFolder, "Fruits", "apple")
		if err := both.backup.replica.Remove("Fruits", "banana"); err != nil {
			t.Fatal(err)
		}
		cherry.Data = []byte("2")
		store(t, both.backup, cherry)
		for _, id := range []string{"date", "damaged and not on the main copy"} {
			store(t, both.backup, opendivdb.Document{Collection: "Fruits", ID: id, Data: []byte("1")})
		}
		damage(t, both.backupFolder, "Fruits", "damaged and not on the main copy")

		time.Sleep(9 * time.Minute)
		synctest.Wait()
		if contents := contentsOf(t, both.backup.Database()); contents["Fruits/apple"] != "unreadable" || contents["Fruits/date"] == "" {
			t.Errorf("after 9 minutes, the backup has %v", contents)
		}
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// A comparison that takes long must not keep both sides busy all the time.
func TestPauseAfterLongComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", strings.Repeat("x", 30_000))
		both.connection.ChangeConnections(func(fast net.Conn) net.Conn { return testnetwork.Slow(fast, 200) })
		started := time.Now()
		both.start(t)
		for both.backup.Status().UpToDate.IsZero() {
			time.Sleep(time.Second)
			if time.Since(started) > time.Hour {
				t.Fatalf("the first comparison did not end: %+v", both.backup.Status())
			}
		}
		duration := time.Since(started)
		if duration < 2*time.Minute {
			t.Fatalf("the comparison took only %v", duration)
		}
		damage(t, both.backupFolder, "Fruits", "apple")
		// The connection was set up before the comparison started, so the duration is not exactly that of the comparison.
		time.Sleep(15 * duration)
		if contents := contentsOf(t, both.backup.Database()); contents["Fruits/apple"] != "unreadable" {
			t.Errorf("after a comparison of %v, the next one was over within %v", duration, 15*duration)
		}
		time.Sleep(10 * duration)
		both.expectEqual(t)
	})
}

// The time without a connection does not count as work, so it must not delay the next comparison.
func TestPauseAfterInterruptedComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.listNames = 5
		both.fill(t, 80)
		both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn {
			both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, 1) })
			return testnetwork.Cut(ordinary, 9000)
		})
		both.start(t)
		time.Sleep(time.Hour)
		if !both.backup.Status().UpToDate.IsZero() {
			t.Fatal("the comparison was not interrupted")
		}
		both.connection.ChangeConnections(nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		both.expectEqual(t)
		damage(t, both.backupFolder, "Fruits", "003")
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

func TestForgottenNumber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.rememberedChanges = 10
		write(t, both.database, "Fruits", "apple", 1)
		both.start(t)
		both.expectEqual(t)
		both.connection.Interrupt()
		for number := range 11 {
			write(t, both.database, "Fruits", fmt.Sprint(number), number)
		}
		interrupted := time.Now()
		time.Sleep(30 * time.Second)
		write(t, both.database, "Fruits", "apple", "changed meanwhile")
		synctest.Wait()
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 1 || !strings.HasSuffix(contents["Fruits/apple"], `"changed meanwhile"`) {
			t.Errorf("before the comparison, the backup has %v", contents)
		}
		if status := both.backup.Status(); status.UpToDate.After(interrupted) || !status.Connected || status.Problem != nil {
			t.Errorf("before the comparison, the status is %+v", status)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		both.expectEqual(t)
		if status := both.backup.Status(); !status.UpToDate.After(interrupted) {
			t.Errorf("after the comparison, the status is %+v", status)
		}
	})
}

// steps does the comparison by hand, so that a test can change something in between.
type steps struct {
	*follower
}

func (p *pair) steps(t testing.TB) steps {
	t.Helper()
	p.connection.start(t, p.server)
	config, err := clientTLS(testKey)
	if err != nil {
		t.Fatal(err)
	}
	follower := &follower{Backup: p.backup, client: newClient(t.Context(), "main.example:7400", config, p.connection.Dial)}
	answer, err := follower.client.connect(t.Context(), opendivdb.Position{})
	if err != nil {
		t.Fatal(err)
	}
	follower.source, follower.session, follower.number = answer.Source, answer.Session, answer.Last
	follower.comparison = newComparison(follower)
	if err := follower.compare(t.Context()); err != nil { // It takes over the marks first, without which there are no answers.
		t.Fatal(err)
	}
	return steps{follower}
}

// until does steps until reached returns true or the comparison is complete.
func (s steps) until(t testing.TB, reached func() bool) {
	t.Helper()
	for !reached() && s.comparison.next != nil {
		err := s.comparison.next(t.Context())
		if errors.Is(err, errNewMarks) {
			err = s.takeMarks(t.Context())
			if s.comparison == nil {
				s.comparison = newComparison(s.follower)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

func never() bool { return false }

func (s steps) followChangesNow(t testing.TB) {
	t.Helper()
	synctest.Wait()
	if _, err := s.followChanges(t.Context(), false); err != nil {
		t.Fatal(err)
	}
}

func store(t testing.TB, backup *Backup, document opendivdb.Document) {
	t.Helper()
	if err := backup.replica.Store(document); err != nil {
		t.Fatal(err)
	}
}

// Documents can be written after the main copy listed those that it had.
func TestMissedDocumentsAreNotRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		for number := range 13 {
			store(t, both.backup, write(t, both.database, "Fruits", fmt.Sprint(number), 1))
			if number > 0 {
				remove(t, both.database, "Fruits", fmt.Sprint(number))
			}
		}
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unsettled) > 0 })
		if len(steps.comparison.own["Fruits"]) != 12 {
			t.Fatalf("%d documents were missed", len(steps.comparison.own["Fruits"]))
		}
		for number := range 12 {
			write(t, both.database, "Fruits", fmt.Sprint(number+1), 2)
		}
		steps.until(t, never)
		expectEqualCopies(t, both.database, both.backup)
		if status := both.backup.Status(); status.NotCopiedCount != 0 {
			t.Errorf("reported are %+v", status.NotCopied)
		}
	})
}

func TestCreatedAgainDuringRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		store(t, both.backup, write(t, both.database, "Fruits", "apple", 1))
		remove(t, both.database, "Fruits", "apple")
		steps := both.steps(t)
		advance, asked := both.server.advance, false
		both.server.advance = func() (opendivdb.Position, error) {
			if !asked { // The answer that the document is deleted is on its way.
				asked = true
				write(t, both.database, "Fruits", "apple", "again")
			}
			return advance()
		}
		steps.until(t, never)
		if !asked || len(contentsOf(t, both.backup.Database())) != 0 {
			t.Error("the document was not removed")
		}
		steps.followChangesNow(t)
		expectEqualCopies(t, both.database, both.backup)
	})
}

// Changes arrive between all steps, in collections that were compared already and in others.
func TestChangesDuringComparison(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.backup.readTime = -1 // One document in each step.
		both.server.limits.listNames = 2
		both.server.limits.answerDocuments = 3
		for _, collection := range []string{"Fruits", "Herbs", "Nuts"} {
			for number := range 12 {
				document := write(t, both.database, collection, fmt.Sprintf("%02d", number), number)
				if number%3 != 0 {
					store(t, both.backup, document)
				}
			}
			remove(t, both.database, collection, "01") // Only the backup still has it.
		}
		steps := both.steps(t)
		count := 0
		steps.until(t, func() bool {
			time.Sleep(time.Millisecond)
			collection := []string{"Fruits", "Herbs", "Nuts"}[count%3]
			write(t, both.database, collection, fmt.Sprintf("%02d", 2+count%10), fmt.Sprint("changed ", count))
			write(t, both.database, collection, fmt.Sprint("new ", count), count)
			if count%2 == 0 && count > 2 {
				remove(t, both.database, []string{"Fruits", "Herbs", "Nuts"}[(count-3)%3], fmt.Sprint("new ", count-3))
			}
			count++
			steps.followChangesNow(t)
			return false
		})
		if count < 40 {
			t.Errorf("the comparison had only %d steps", count)
		}
		steps.followChangesNow(t)
		expectEqualCopies(t, both.database, both.backup)
	})
}

// expectOneReport expects that only one collection or one part of a collection is reported, with this text in the reason.
func expectOneReport(t testing.TB, backup *Backup, collection, text string) {
	t.Helper()
	status := backup.Status()
	if status.Problem != nil || status.NotCopiedCount != 1 || status.NotCopied[0].Collection != collection || status.NotCopied[0].ID != "" ||
		!strings.Contains(status.NotCopied[0].Reason.Error(), text) {
		t.Errorf("the status is %+v, want only %s in it because of %q", status, collection, text)
	}
}

// A collection that the backup cannot read must not look like one without documents, and not stop the others.
func TestOwnCollectionNotAvailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 20)
		available := makeUnavailable(t, both.backupFolder, "Fruits")
		both.start(t)
		write(t, both.database, "Herbs", "basil", 1)
		synctest.Wait()
		if _, err := both.backup.Database().Collection("Herbs").Document("basil"); err != nil {
			t.Errorf("the other collection was not followed: %v", err)
		}
		expectOneReport(t, both.backup, "Fruits", "in the backup: ")
		if status := both.backup.Status(); status.UpToDate.IsZero() {
			t.Error("the comparison did not end")
		}
		available()
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The place of a collection can be a mount point whose volume is not there.
func TestOwnCollectionCannotBeCreated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		if err := os.Mkdir(filepath.Join(both.backupFolder, "Fruits"), 0o555); err != nil {
			t.Fatal(err)
		}
		write(t, both.database, "Fruits", "apple", 1)
		write(t, both.database, "Herbs", "basil", 1)
		both.start(t)
		if contents := contentsOf(t, both.backup.Database()); contents["Fruits/apple"] != "" {
			t.Skip("this user can write everywhere")
		} else if contents["Herbs/basil"] == "" {
			t.Error("the other collection was not copied")
		}
		expectOneReport(t, both.backup, "Fruits", "in the backup: ")
		if err := os.Chmod(filepath.Join(both.backupFolder, "Fruits"), 0o755); err != nil {
			t.Fatal(err)
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The drive refused to flush, so the collection cannot be changed until it is opened again.
func TestOwnCollectionRefusesChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		_, stop := both.start(t)
		available := makeUnavailable(t, both.backupFolder, "Fruits")
		write(t, both.database, "Fruits", "during", 1)
		time.Sleep(2 * time.Second)
		available()
		write(t, both.database, "Fruits", "later", 1)
		write(t, both.database, "Herbs", "basil", 1)
		for range 2 { // The comparison finds the same.
			synctest.Wait()
			if _, err := both.backup.Database().Collection("Herbs").Document("basil"); err != nil {
				t.Errorf("the other collection was not followed: %v", err)
			}
			expectOneReport(t, both.backup, "Fruits", "in the backup: ")
			time.Sleep(11 * time.Minute)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		_ = both.backup.Close() // It says that it could not flush everything.
		both.backup = both.connection.backup(t, opendivdb.Config{Path: both.backupFolder}, testKey)
		run(t, both.backup)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The last write was copied, but it may never reach the drive. Without another one, nothing returns an error.
func TestOwnCollectionRefusesChangesUnnoticed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		both.start(t)
		available := makeUnavailable(t, both.backupFolder, "Fruits")
		write(t, both.database, "Fruits", "last", 1)
		time.Sleep(3 * time.Second)
		available()
		for range 3 { // It is reported before the next comparison and after it.
			time.Sleep(2 * time.Minute)
			synctest.Wait()
			expectOneReport(t, both.backup, "Fruits", "until the backup is started again")
			time.Sleep(9 * time.Minute)
		}
		if err := both.server.WaitForBackup(t.Context()); err != nil {
			t.Error(err)
		}
	})
}

// The main copy can still read everything, so the backup needs it more than ever.
func TestMainCopyRefusesChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 5)
		both.start(t)
		available := makeUnavailable(t, both.mainFolder, "Fruits")
		write(t, both.database, "Fruits", "last", 1)
		time.Sleep(3 * time.Second)
		available()
		if _, err := both.database.Collection("Fruits").Write("refused", 1); !errors.Is(err, opendivdb.ErrUnavailable) {
			t.Fatalf("Write returned %v, want ErrUnavailable", err)
		}
		for range 2 {
			time.Sleep(11 * time.Minute)
			synctest.Wait()
			if _, err := both.backup.Database().Collection("Fruits").Document("last"); err != nil {
				t.Errorf("the backup does not have the last document: %v", err)
			}
			both.expectEqual(t)
		}
		if err := both.server.WaitForBackup(t.Context()); err != nil {
			t.Error(err)
		}
	})
}

// A change can show in the middle of each step that the backup cannot use a collection any more.
func TestOwnCollectionFailsDuringComparison(t *testing.T) {
	for name, reached := range map[string]func(c *comparison) bool{
		"while its documents are read": func(c *comparison) bool { return len(c.own["Fruits"]) == 2 },
		"while it is listed":           func(c *comparison) bool { return c.listedThrough != opendivdb.Place{} },
		"before fetching":              func(c *comparison) bool { return len(c.wanted) > 0 },
		"before settling":              func(c *comparison) bool { return len(c.unsettled) > 0 },
		"before removing":              func(c *comparison) bool { return len(c.missing) > 0 },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				both := newCopiedPair(t, 8)
				both.lose(t, 3, false)
				write(t, both.database, "Fruits", "new", 1)
				both.backup.readTime, both.server.limits.listNames = -1, 2
				steps := both.steps(t)
				steps.until(t, func() bool { return reached(steps.comparison) })
				if steps.comparison.next == nil {
					t.Fatal("the comparison ended too early")
				}
				if err := steps.reportUnchanged(opendivdb.DocumentName{Collection: "Fruits", ID: "apple"}, opendivdb.ErrUnavailable); err != nil {
					t.Fatal(err)
				}
				wanted := len(steps.comparison.wanted)
				write(t, both.database, "Fruits", "later", 1)
				steps.followChangesNow(t)
				if own, found := steps.comparison.own["Fruits"]; found {
					t.Errorf("the comparison goes on with %d documents of the collection", len(own))
				}
				steps.until(t, func() bool {
					if len(steps.comparison.wanted) > wanted {
						t.Error("the comparison asks for more documents of the collection")
					}
					return false
				})
				if documents, err := both.backup.Database().Collection("Fruits").Documents(); err != nil || len(documents) < 8 {
					t.Errorf("the backup has %d documents, %v, want at least the 8 that it had", len(documents), err)
				}
				expectOneReport(t, both.backup, "Fruits", "in the backup: ")
			})
		})
	}
}

func TestCollectionNotAvailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		for number := range 20 {
			write(t, both.database, "Fruits", fmt.Sprint(number), 1)
		}
		write(t, both.database, "Herbs", "mint", 1)
		both.start(t)
		both.expectEqual(t)
		before := contentsOf(t, both.backup.Database())

		available := makeUnavailable(t, both.mainFolder, "Fruits")
		time.Sleep(11 * time.Minute)
		write(t, both.database, "Herbs", "basil", 1)
		synctest.Wait()
		contents := contentsOf(t, both.backup.Database())
		if contents["Herbs/basil"] == "" {
			t.Error("the other collection was not followed")
		}
		delete(contents, "Herbs/basil")
		if len(contents) != len(before) {
			t.Errorf("the backup has %d documents of %d", len(contents), len(before))
		}
		expectOneReport(t, both.backup, "Fruits", "permission denied")

		available()
		write(t, both.database, "Fruits", "0", "changed later")
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The folder cannot be read any more after the main copy named its collections.
func TestCollectionNotAvailableForList(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		store(t, both.backup, write(t, both.database, "Fruits", "apple", 1))
		write(t, both.database, "Herbs", "mint", 1)
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unlisted) > 0 })
		makeUnavailable(t, both.mainFolder, "Fruits")
		steps.until(t, never)
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 2 {
			t.Errorf("the backup has %v", contents)
		}
		expectOneReport(t, both.backup, "Fruits", "permission denied")
	})
}

func TestDamagedOnMainCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		good := write(t, both.database, "Fruits", "apple", "good")
		write(t, both.database, "Fruits", "pear", 1)
		stop, _ := both.start(t)
		both.connection.Interrupt()
		write(t, both.database, "Fruits", "quince", "never copied")
		damage(t, both.mainFolder, "Fruits", "quince")
		damage(t, both.mainFolder, "Fruits", "apple")
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		if document, err := both.backup.Database().Collection("Fruits").Document("apple"); err != nil || string(document.Data) != string(good.Data) {
			t.Errorf("the backup has %+v, %v", document, err)
		}
		status := both.backup.Status()
		if status.NotCopiedCount != 2 || status.NotCopied[0].ID != "apple" || status.NotCopied[1].ID != "quince" || status.Problem != nil {
			t.Errorf("the status is %+v", status)
		}

		// Both are repaired without a notice.
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		write(t, both.database, "Fruits", "apple", "repaired")
		remove(t, both.database, "Fruits", "quince")
		both.connection.start(t, both.server)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

// The backup keeps what may have been in a damaged data file, but not what was deleted later.
func TestDamagedPartOfMainCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newCopiedPair(t, 30)
		both.whileClosed(t, func() {
			testdamage.Collection{Folder: filepath.Join(both.mainFolder, "Fruits")}.DataFiles(t)
		})
		for number := range 3 {
			remove(t, both.database, "Fruits", fmt.Sprintf("%03d", number))
		}
		write(t, both.database, "Fruits", "003", "written after the damage")
		both.start(t)
		for range 2 {
			remove(t, both.database, "Fruits", "004")
			synctest.Wait()
			contents := contentsOf(t, both.backup.Database())
			for number := range 30 {
				id := fmt.Sprintf("%03d", number)
				if _, isThere := contents["Fruits/"+id]; isThere != (number >= 3 && number != 4) {
					t.Errorf("the backup has document %s: %t", id, isThere)
				}
			}
			if !strings.HasSuffix(contents["Fruits/003"], `"written after the damage"`) {
				t.Errorf("document 003 is %s", contents["Fruits/003"])
			}
			expectOneReport(t, both.backup, "Fruits", "a part of Fruits")
			found, isDamage := errors.AsType[*opendivdb.DamageError](both.backup.Status().NotCopied[0].Reason)
			if !isDamage || found.Collection != "Fruits" || found.Last == 0 {
				t.Errorf("the reason is %#v, want a DamageError with a range", both.backup.Status().NotCopied[0].Reason)
			}
			time.Sleep(11 * time.Minute)
		}
	})
}

func TestUnusualNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		names := []string{
			" ", "  two  ", "new\nline", "tab\t", "quote\"'`", "100%2F", "?a=b&c=d#e", "CON", "a:b", "trailing.", "caf\u00e9", "re\u0301sume\u0301",
			"\u4f60\u597d", "\U0001f600", "\u200b", "\u202eabc", "-rf", "~", "$HOME", "*", strings.Repeat("n", 200), "\x01\x7f",
		}
		written := 0
		for _, name := range names {
			if _, err := both.database.Collection(name).Write(name, name); err == nil {
				written++
			}
			if _, err := both.database.Collection("Fruits").Write(name, name); err != nil {
				t.Logf("%q is not possible here: %v", name, err)
			}
		}
		if written < 10 {
			t.Fatalf("only %d of %d names are possible here", written, len(names))
		}
		both.start(t)
		both.expectEqual(t)
		for _, name := range names {
			if _, err := both.database.Collection("Herbs").Write(name, name); err != nil {
				continue
			}
			if err := both.database.Collection("Fruits").Delete(name); err != nil {
				t.Errorf("deleting %q: %v", name, err)
			}
		}
		synctest.Wait()
		both.expectEqual(t)
	})
}

// Nobody can use a folder with such a name, but its files must not go unnoticed.
func TestNamesThatAreNotUTF8(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		write(t, both.database, "Herbs", "mint", 1)
		const name = "invalid \xff\xfe UTF-8"
		both.whileClosed(t, func() {
			if err := os.Rename(filepath.Join(both.mainFolder, "Herbs"), filepath.Join(both.mainFolder, name)); err != nil {
				t.Skipf("such names are not possible here: %v", err)
			}
			forgetCollections(t, both.mainFolder) // Otherwise, Herbs is reported as missing too.
		})
		both.start(t)
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 1 || contents["Fruits/apple"] == "" {
			t.Errorf("the backup has %v", contents)
		}
		expectOneReport(t, both.backup, name, "UTF-8")
	})
}

func TestStopDuringFirstCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.answerDocuments = 3
		for number := range 40 {
			write(t, both.database, "Fruits", fmt.Sprintf("%02d", number), strings.Repeat("x", 500))
		}
		both.connection.start(t, both.server)
		both.connection.ChangeConnections(func(fast net.Conn) net.Conn { return testnetwork.Slow(fast, 1000) })
		main, runs, copied := contentsOf(t, both.database), 0, 0
		for both.backup.Status().UpToDate.IsZero() {
			stop := run(t, both.backup)
			time.Sleep(20 * time.Second)
			if err := stop(); err != nil {
				t.Fatal(err)
			}
			contents := contentsOf(t, both.backup.Database())
			for name, content := range contents {
				if content != main[name] {
					t.Errorf("%s is %q in the backup, want %q", name, content, main[name])
				}
			}
			if len(contents) < copied {
				t.Errorf("run %d lost documents: %d, before %d", runs, len(contents), copied)
			}
			copied = len(contents)
			if runs++; runs > 100 {
				t.Fatalf("after %d runs, only %d documents were copied", runs, copied)
			}
		}
		if runs < 3 {
			t.Errorf("everything was copied in %d runs", runs)
		}
		expectEqualCopies(t, both.database, both.backup)
	})
}

// fill gives both sides documents that are equal, different or only on one side.
func (p *pair) fill(t testing.TB, count int) {
	t.Helper()
	for number := range count {
		id := fmt.Sprintf("%03d", number)
		document := write(t, p.database, "Fruits", id, strings.Repeat("x", 200))
		switch number % 8 {
		case 0: // Only on the main copy.
		case 1:
			store(t, p.backup, document)
			remove(t, p.database, "Fruits", id)
		case 2:
			store(t, p.backup, document)
			write(t, p.database, "Fruits", id, "changed")
		default:
			store(t, p.backup, document)
		}
	}
}

func TestInterruptedComparison(t *testing.T) {
	follow := func(t *testing.T, bytes int) (moved int) {
		synctest.Test(t, func(t *testing.T) {
			both := newPair(t)
			both.server.limits.listNames, both.server.limits.answerDocuments = 20, 3
			both.fill(t, 48)
			var first *testnetwork.CutConnection
			both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn {
				if first == nil {
					first = testnetwork.Cut(ordinary, bytes)
					return first
				}
				return ordinary
			})
			both.start(t)
			time.Sleep(2 * time.Second)
			synctest.Wait()
			both.expectEqual(t)
			moved = first.Moved()
		})
		return moved
	}
	complete := follow(t, 1<<30)
	if complete < 10_000 {
		t.Fatalf("everything together had only %d bytes", complete)
	}
	for bytes := 1000; bytes < complete; bytes += 1000 {
		t.Run(fmt.Sprintf("after %d bytes", bytes), func(t *testing.T) {
			t.Parallel()
			if moved := follow(t, bytes); moved != bytes {
				t.Errorf("the connection was not cut, it moved %d bytes", moved)
			}
		})
	}
}

// No connection lasts long enough for a whole comparison.
func TestComparisonGoesOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.listNames, both.server.limits.answerDocuments = 5, 5
		both.fill(t, 120)
		both.connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, 9000) })
		both.start(t)
		started := time.Now()
		for both.backup.Status().UpToDate.IsZero() {
			time.Sleep(time.Second)
			if time.Since(started) > time.Hour {
				t.Fatalf("the comparison did not end: %+v", both.backup.Status())
			}
		}
		expectEqualCopies(t, both.database, both.backup)
		if both.connection.Dialed() < 5 {
			t.Errorf("%d connections were enough", both.connection.Dialed())
		}
	})
}
