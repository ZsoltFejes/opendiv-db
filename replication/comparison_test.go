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

func newPairIn(t testing.TB, mainFolder, backupFolder string) *pair {
	t.Helper()
	p := &pair{mainFolder: mainFolder, backupFolder: backupFolder, connection: &network{}}
	p.database = openDatabase(t, opendivdb.Config{Path: mainFolder})
	p.server = newServer(t, p.database)
	p.backup = p.connection.backup(t, opendivdb.Config{Path: backupFolder}, testKey)
	return p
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

func TestFirstCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for name, database := range sampleDatabases(t) {
			connection, folder := &network{}, t.TempDir()
			server := newServer(t, database)
			connection.start(t, server)
			backup := connection.backup(t, opendivdb.Config{Path: folder, EncryptionKey: "of the backup"}, testKey)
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
			if len(readable) == 0 || len(copied) != len(readable) {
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
		both.connection.listen().Close()
		write(t, both.database, "Fruits", "pear", 1)
		remove(t, both.database, "Fruits", "apple")
		time.Sleep(100 * time.Second) // Too short for the next regular comparison.
		both.connection.start(t, newServer(t, openDatabase(t, opendivdb.Config{Path: both.mainFolder})))
		time.Sleep(30 * time.Second) // The next attempt is 123 s after the end of the server.
		synctest.Wait()
		both.expectEqual(t)
	})
}

func TestComparisonRepairs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		for _, id := range []string{"apple", "banana", "cherry", "date"} {
			write(t, both.database, "Fruits", id, 1)
		}
		both.start(t)
		writeFile(t, both.backupFolder, "Fruits", "apple", "damaged")
		if err := os.Remove(filepath.Join(both.backupFolder, "Fruits", "banana")); err != nil {
			t.Fatal(err)
		}
		writeFile(t, both.backupFolder, "Fruits", "nothing", "damaged and not on the main copy")
		// Nobody notices what another program does.
		another := openDatabase(t, opendivdb.Config{Path: both.mainFolder})
		time.Sleep(time.Second)
		write(t, another, "Fruits", "cherry", 2)
		remove(t, another, "Fruits", "date")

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
		both.connection.changeConnections(func(fast net.Conn) net.Conn { return slow(fast, 200) })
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
		writeFile(t, both.backupFolder, "Fruits", "apple", "damaged")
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
		both.connection.changeConnections(func(ordinary net.Conn) net.Conn {
			both.connection.changeConnections(func(ordinary net.Conn) net.Conn { return &cutConnection{Conn: ordinary, left: 1} })
			return &cutConnection{Conn: ordinary, left: 9000}
		})
		both.start(t)
		time.Sleep(time.Hour)
		if !both.backup.Status().UpToDate.IsZero() {
			t.Fatal("the comparison was not interrupted")
		}
		both.connection.changeConnections(nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		both.expectEqual(t)
		writeFile(t, both.backupFolder, "Fruits", "003", "damaged")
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
		both.connection.interrupt()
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
	follower := &follower{Backup: p.backup, client: newClient(t.Context(), "main.example:7400", config, p.connection.dial)}
	answer, err := follower.client.connect(t.Context(), opendivdb.Position{})
	if err != nil {
		t.Fatal(err)
	}
	follower.source, follower.session, follower.number = answer.Source, answer.Session, answer.Last
	follower.comparison = newComparison(follower)
	return steps{follower}
}

// until does steps until reached returns true or the comparison is complete.
func (s steps) until(t testing.TB, reached func() bool) {
	t.Helper()
	for !reached() && s.comparison.next != nil {
		if err := s.comparison.next(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
}

func never() bool { return false }

func (s steps) followChangesNow(t testing.TB) {
	t.Helper()
	synctest.Wait()
	if err := s.followChanges(t.Context(), false); err != nil {
		t.Fatal(err)
	}
}

func store(t testing.TB, backup *Backup, document opendivdb.Document) {
	t.Helper()
	if err := backup.replica.Store(document); err != nil {
		t.Fatal(err)
	}
}

// Lists of files can miss some that are renamed at that moment.
func TestMissedFilesAreNotRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		folder, hidden := filepath.Join(both.mainFolder, "Fruits"), t.TempDir()
		for number := range 13 {
			store(t, both.backup, write(t, both.database, "Fruits", fmt.Sprint(number), 1))
			if number > 0 {
				if err := os.Rename(filepath.Join(folder, fmt.Sprint(number)), filepath.Join(hidden, fmt.Sprint(number))); err != nil {
					t.Fatal(err)
				}
			}
		}
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unsettled) > 0 })
		if len(steps.comparison.own["Fruits"]) != 12 {
			t.Fatalf("%d documents were missed", len(steps.comparison.own["Fruits"]))
		}
		for number := range 12 {
			if err := os.Rename(filepath.Join(hidden, fmt.Sprint(number+1)), filepath.Join(folder, fmt.Sprint(number+1))); err != nil {
				t.Fatal(err)
			}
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
		advance, asked := both.server.advance, false
		both.server.advance = func() (opendivdb.Position, error) {
			if !asked { // The answer that the document is deleted is on its way.
				asked = true
				write(t, both.database, "Fruits", "apple", "again")
			}
			return advance()
		}
		steps := both.steps(t)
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

// Without the error, the backup would take its own documents for missing ones.
func TestOwnCollectionNotAvailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		store(t, both.backup, write(t, both.database, "Fruits", "apple", 1))
		steps := both.steps(t)
		steps.until(t, func() bool { return len(steps.comparison.unread) > 0 })
		folder := filepath.Join(both.backupFolder, "Fruits")
		if err := os.Chmod(folder, 0); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(folder, 0o755)
		if _, err := os.ReadDir(folder); err == nil {
			t.Skip("this user can read everything")
		}
		if err := steps.comparison.next(t.Context()); err == nil {
			t.Error("reading a folder without permission returned nil")
		}
		if err := os.Chmod(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		steps.until(t, never)
		expectEqualCopies(t, both.database, both.backup)
		if _, position := both.backup.replica.Position(); position.Run != "" {
			t.Error("the comparison fetched something")
		}
	})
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

		folder := filepath.Join(both.mainFolder, "Fruits")
		if err := os.Chmod(folder, 0); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(folder, 0o755)
		if _, err := os.ReadDir(folder); err == nil {
			t.Skip("this user can read everything")
		}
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
		status := both.backup.Status()
		if status.NotCopiedCount != 1 || status.NotCopied[0].Collection != "Fruits" || status.NotCopied[0].ID != "" || status.NotCopied[0].Reason == nil || status.Problem != nil {
			t.Errorf("the status is %+v", status)
		}

		if err := os.Chmod(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		write(t, openDatabase(t, opendivdb.Config{Path: both.mainFolder}), "Fruits", "0", "changed meanwhile")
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
		folder := filepath.Join(both.mainFolder, "Fruits")
		if err := os.Chmod(folder, 0); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(folder, 0o755)
		if _, err := os.ReadDir(folder); err == nil {
			t.Skip("this user can read everything")
		}
		steps.until(t, never)
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 2 {
			t.Errorf("the backup has %v", contents)
		}
		status := both.backup.Status()
		if status.NotCopiedCount != 1 || status.NotCopied[0].Collection != "Fruits" || status.NotCopied[0].ID != "" {
			t.Errorf("not copied are %+v", status.NotCopied)
		}
	})
}

func TestDamagedOnMainCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		good := write(t, both.database, "Fruits", "apple", "good")
		write(t, both.database, "Fruits", "pear", 1)
		both.start(t)
		writeFile(t, both.mainFolder, "Fruits", "apple", "damaged")
		writeFile(t, both.mainFolder, "Fruits", "quince", "damaged and never copied")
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
		write(t, openDatabase(t, opendivdb.Config{Path: both.mainFolder}), "Fruits", "apple", "repaired")
		if err := os.Remove(filepath.Join(both.mainFolder, "Fruits", "quince")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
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

// The ID in such a document is not the name that the main copy reports when it is deleted.
func TestNamesThatAreNotUTF8(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		const name = "invalid \xff\xfe UTF-8"
		if _, err := both.database.Collection(name).Write(name, 1); err != nil {
			t.Skipf("such names are not possible here: %v", err)
		}
		both.start(t)
		both.expectEqual(t)
		remove(t, both.database, name, name)
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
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
		both.connection.changeConnections(func(fast net.Conn) net.Conn { return slow(fast, 1000) })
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
			var first *cutConnection
			both.connection.changeConnections(func(ordinary net.Conn) net.Conn {
				if first == nil {
					first = &cutConnection{Conn: ordinary, left: bytes}
					return first
				}
				return ordinary
			})
			both.start(t)
			time.Sleep(2 * time.Second)
			synctest.Wait()
			both.expectEqual(t)
			first.mutex.Lock()
			defer first.mutex.Unlock()
			moved = bytes - first.left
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
		both.connection.changeConnections(func(ordinary net.Conn) net.Conn { return &cutConnection{Conn: ordinary, left: 9000} })
		both.start(t)
		started := time.Now()
		for both.backup.Status().UpToDate.IsZero() {
			time.Sleep(time.Second)
			if time.Since(started) > time.Hour {
				t.Fatalf("the comparison did not end: %+v", both.backup.Status())
			}
		}
		expectEqualCopies(t, both.database, both.backup)
		both.connection.mutex.Lock()
		defer both.connection.mutex.Unlock()
		if both.connection.dialed < 5 {
			t.Errorf("%d connections were enough", both.connection.dialed)
		}
	})
}

// caseSensitiveFolder skips the test if no disk that tells letter case apart is known.
func caseSensitiveFolder(t testing.TB) string {
	t.Helper()
	disk := os.Getenv("OPENDIVDB_TEST_DISK")
	if disk == "" {
		t.Skip("OPENDIVDB_TEST_DISK is not set to a folder on a disk that tells letter case apart")
	}
	folder, err := os.MkdirTemp(disk, "case")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(folder) })
	return folder
}

// copiedFromOtherDisk returns a pair whose main copy has the document apple in the file Apple. That is what happens when apple
// replaces Apple on a disk that ignores letter case, and the database is then copied to one that does not.
func copiedFromOtherDisk(t testing.TB) *pair {
	t.Helper()
	both := newPairIn(t, caseSensitiveFolder(t), t.TempDir())
	write(t, both.database, "Fruits", "apple", "old")
	fruits := filepath.Join(both.mainFolder, "Fruits")
	if err := os.Rename(filepath.Join(fruits, "apple"), filepath.Join(fruits, "Apple")); err != nil {
		t.Fatal(err)
	}
	return both
}

// The main copy cannot say which document was in the damaged file.
func TestDamagedFileWithOtherSpelling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := copiedFromOtherDisk(t)
		store(t, both.backup, write(t, both.database, "Fruits", "pear", 1))
		both.start(t)
		both.expectEqual(t)
		writeFile(t, both.mainFolder, "Fruits", "Apple", "damaged")
		if err := os.Remove(filepath.Join(both.mainFolder, "Fruits", "pear")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 1 || !strings.HasSuffix(contents["Fruits/apple"], `"old"`) {
			t.Errorf("the backup has %v, want only its version of the damaged document", contents)
		}
		if status := both.backup.Status(); status.NotCopiedCount != 1 || status.NotCopied[0].ID != "Apple" {
			t.Errorf("the status is %+v, want the damaged file in it", status)
		}
	})
}

func TestTwoFilesWithTheSameDocument(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := copiedFromOtherDisk(t)
		time.Sleep(time.Second)
		write(t, both.database, "Fruits", "apple", "new")
		both.start(t)
		for range 3 {
			if document, err := both.backup.Database().Collection("Fruits").Document("apple"); err != nil || string(document.Data) != `"new"` {
				t.Errorf("the backup has %s, %v, want the version that the library returns", document.Data, err)
			}
			if status := both.backup.Status(); status.NotCopiedCount != 1 || status.NotCopied[0].ID != "Apple" {
				t.Errorf("the status is %+v, want the file with the old version in it", status)
			}
			time.Sleep(11 * time.Minute)
			synctest.Wait()
		}
		if err := os.Remove(filepath.Join(both.mainFolder, "Fruits", "Apple")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(11 * time.Minute)
		synctest.Wait()
		both.expectEqual(t)
	})
}

func TestRenamedLetterCase(t *testing.T) {
	folderOn := func(t *testing.T, other bool) string {
		if !other {
			return t.TempDir()
		}
		return caseSensitiveFolder(t)
	}
	caseSensitiveFolder(t) // Skips the whole test if there is none.
	for _, mainOnOther := range []bool{false, true} {
		for _, backupOnOther := range []bool{false, true} {
			t.Run(fmt.Sprintf("main %t, backup %t", mainOnOther, backupOnOther), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					both := newPairIn(t, folderOn(t, mainOnOther), folderOn(t, backupOnOther))
					write(t, both.database, "Fruits", "Apple", 0)
					_, stop := both.start(t)
					both.expectEqual(t)
					for number, names := range [][2]string{{"Apple", "apple"}, {"apple", "Apple"}} {
						remove(t, both.database, "Fruits", names[0])
						write(t, both.database, "Fruits", names[1], number)
						synctest.Wait()
						both.expectEqual(t)
					}
					for number, names := range [][2]string{{"Apple", "apple"}, {"apple", "Apple"}} {
						if err := stop(); err != nil {
							t.Fatal(err)
						}
						remove(t, both.database, "Fruits", names[0])
						write(t, both.database, "Fruits", names[1], number)
						stop = run(t, both.backup)
						synctest.Wait()
						both.expectEqual(t)
					}
				})
			})
		}
	}
}
