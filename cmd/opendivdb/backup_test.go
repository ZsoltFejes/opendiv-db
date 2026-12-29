package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/client"
)

func (s *system) write(database *client.Database, collection, id string) {
	s.Helper()
	if _, err := database.Collection(collection).Write(s.Context(), id, testContent); err != nil {
		s.Fatal(err)
	}
}

func TestBackup(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	main.write(main.connect(serving), "Fruits", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("starting the backup", "version="+testVersion, serving.address("backups can connect"))
	copying.waitFor("connected to the main copy")
	copying.waitFor("up to date for the first time", "not_copied=0")

	serving.stop()
	if lines := serving.lines(); !strings.Contains(lines[len(lines)-1], "a connected backup has every change") {
		t.Errorf("the last line of the main copy is %q", lines[len(lines)-1])
	}
	copying.waitFor("nothing can be copied at the moment", "problem=")

	// The main copy comes back at the same address, and with a damaged document.
	writeFile(t, testContent, main.data(), "Fruits", "damaged")
	content, err := os.ReadFile(main.file)
	if err != nil {
		t.Fatal(err)
	}
	main.file = writeFile(t, strings.Replace(string(content), `listen: "127.0.0.1:0"`, fmt.Sprintf("listen: %q", serving.address("backups can connect")), 1), main.folder, "again.yml")
	main.serve()
	copying.waitFor("up to date again")
	copying.waitFor("some documents could not be copied", "count=1")
	copying.waitFor("not copied", "collection=Fruits", "id=damaged")
	if connected := copying.lines("connected to the main copy"); len(connected) != 2 {
		t.Errorf("the backup reported %d connections, want 2", len(connected))
	}
	copying.stop()
	// The damaged document is named again at the end, and nothing comes after this line.
	if lines := copying.lines(); !strings.Contains(lines[len(lines)-1], "msg=stopping") || !strings.Contains(lines[len(lines)-1], "terminated") || !strings.Contains(lines[len(lines)-1], "not_copied=1") {
		t.Errorf("the last line of the backup is %q", lines[len(lines)-1])
	}
	if named := copying.lines("not copied", "id=damaged"); len(named) != 2 {
		t.Errorf("the damaged document is named %d times, want 2", len(named))
	}
	if found := copying.lines("up to date for the first time"); len(found) != 1 {
		t.Errorf("the backup was up to date for the first time %d times", len(found))
	}
}

func TestBackupWithWrongSettings(t *testing.T) {
	t.Parallel()
	const tooShort = "hunter2"
	other := newSystem(t, mainSettings+"  main: \"127.0.0.1:1\"\n")
	copying := other.startWith("backup", "OPENDIVDB_BACKUP_KEY="+tooShort)
	copying.expectEnd(1)
	copying.waitFor("opendivdb: ", "backup.key_file", "OPENDIVDB_BACKUP_KEY", "7 characters")
	copying.expectNone(tooShort)

	// This is the folder of a main copy.
	if _, err := other.open().Collection("Fruits").Write("apple", testContent); err != nil {
		t.Fatal(err)
	}
	copying = other.start("backup")
	copying.expectEnd(1)
	copying.waitFor("opendivdb: ", "database.path", "must be empty", opendivdb.ErrNotReplica.Error())
}

// When the backup gives up, somebody has to decide something, so the program must not go on.
func TestBackupGivesUp(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	main.write(main.connect(serving), "Fruits", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	copying.stop()

	another := newSystem(t, mainSettings).serve()
	other.file = writeFile(t, mainSettings+fmt.Sprintf("  main: %q\n", another.address("backups can connect")), other.folder, "another.yml")
	copying = other.start("backup")
	copying.expectEnd(1)
	copying.waitFor("level=ERROR", "stopping", "to protect its documents")
	copying.waitFor("opendivdb: ", "to protect its documents", "opendivdb promote")
}

func TestPromoteWrongFolder(t *testing.T) {
	t.Parallel()
	promote := func(s *system, wanted ...string) {
		t.Helper()
		before := fmt.Sprint(allFiles(t, s.folder))
		promoting := s.start("promote")
		promoting.expectEnd(1)
		promoting.waitFor(append(wanted, "opendivdb: ", "database.path")...)
		if after := fmt.Sprint(allFiles(t, s.folder)); after != before {
			t.Errorf("the files changed from\n%s\nto\n%s", before, after)
		}
	}
	missing := newSystem(t, mainSettings)
	promote(missing, "not the folder of a backup")
	ordinary := newSystem(t, mainSettings)
	if _, err := ordinary.open().Collection("Fruits").Write("apple", testContent); err != nil {
		t.Fatal(err)
	}
	promote(ordinary, "not the folder of a backup")
	// serve has used it for backups, so it has a file that says that it is a main copy.
	if _, err := ordinary.open().Source(); err != nil {
		t.Fatal(err)
	}
	promote(ordinary, "not the folder of a backup")
}

// The identity file belongs to the folder, so its error must not lead to the key of the backup.
func TestDamagedIdentityFile(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	copying.stop()
	serving.stop()
	for command, damaged := range map[string]*system{"serve": main, "backup": other} {
		writeFile(t, "damaged", damaged.data(), ".opendivdb-identity")
		started := damaged.start(command)
		started.expectEnd(1)
		started.waitFor("opendivdb: ", "database.path", ".opendivdb-identity", opendivdb.ErrIdentity.Error())
		started.expectNone("backup.key_file")
		started.expectNone(damaged.data())
	}
}

// allFiles returns the paths and the content of all files below a folder.
func allFiles(t testing.TB, folder string) map[string]string {
	t.Helper()
	found := make(map[string]string)
	err := filepath.WalkDir(folder, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			found[path] = "folder"
			return err
		}
		content, err := os.ReadFile(path)
		found[path] = string(content)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// promote cannot notice a backup that still runs. But the backup notices it before it stores anything else, and ends.
func TestPromoteWhileBackupRuns(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	database := main.connect(serving)
	main.write(database, "Fruits", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	other.start("promote").expectEnd(0)
	main.write(database, "Fruits", "pear")
	copying.expectEnd(1)
	copying.waitFor("opendivdb: ", opendivdb.ErrIdentity.Error())
	if document, err := other.open().Collection("Fruits").Document("pear"); err == nil {
		t.Errorf("the backup still stored %s", document.ID)
	}
}

// A request that is in progress when the main copy stops can still be confirmed, so the backup must be asked only after it.
func TestLastRequestReachesTheBackup(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	address := serving.address("clients can connect")
	rest, answered := saveSlowly(t, new(net.Dialer).DialContext, address, "apple")
	serving.send(syscall.SIGTERM)
	serving.waitFor("stopping")
	for { // When nobody can connect any more, the server for clients is ending.
		connection, err := new(net.Dialer).DialContext(t.Context(), "tcp", address)
		if err != nil {
			break
		}
		connection.Close()
	}
	if _, err := io.WriteString(rest, `"`+testContent+`"`); err != nil {
		t.Fatal(err)
	}
	serving.expectNone("a connected backup has every change")
	rest.Close()
	if err := <-answered; err != nil {
		t.Errorf("the request in progress returned %v", err)
	}
	serving.expectEnd(0)
	serving.waitFor("a connected backup has every change")
	copying.stop()
	other.start("promote").expectEnd(0)
	if _, err := other.open().Collection("Fruits").Document("apple"); err != nil {
		t.Errorf("the last document is not in the backup: %v", err)
	}
}

// Two documents cannot be copied one after the other within a minute. serve then says that the end of the log of the backup names
// what is missing, so the second one must be there.
func TestEndOfTheLogNamesWhatIsMissing(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	folder := caseSensitiveFolder(t)
	main.file = writeFile(t, strings.Replace(mainSettings, `path: "data"`, fmt.Sprintf("path: %q", folder), 1), main.folder, "opendivdb.yml")
	serving := main.serve()
	database := main.connect(serving)
	other := followed(t, serving)
	if isCaseSensitive(t, other.folder) {
		t.Skip("both disks tell letter case apart")
	}
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	main.write(database, "Fruits", "Apple")
	main.write(database, "Fruits", "apple")
	copying.waitFor("not copied", "id=apple")
	if err := database.Collection("Fruits").Delete(t.Context(), "apple"); err != nil {
		t.Fatal(err)
	}
	main.write(database, "Fruits", "Pear")
	main.write(database, "Fruits", "pear")
	serving.stop()
	serving.waitFor("a connected backup has every change that could be copied")
	copying.stop()
	copying.waitFor("not copied", "id=pear")
	copying.waitFor("msg=stopping", "not_copied=1")
	// Started again, it cannot know this without the main copy, so it must not say that nothing is missing.
	again := other.start("backup")
	again.waitFor("nothing can be copied at the moment")
	again.stop()
	again.waitFor("msg=stopping", "not_copied=unknown")
}

// caseSensitiveFolder returns a folder on a disk that tells letter case apart.
func caseSensitiveFolder(t *testing.T) string {
	t.Helper()
	disk := os.Getenv("OPENDIVDB_TEST_DISK")
	if disk == "" {
		t.Skip("OPENDIVDB_TEST_DISK is not set")
	}
	folder, err := os.MkdirTemp(disk, "opendivdb-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(folder) })
	if !isCaseSensitive(t, folder) {
		t.Skip("the disk of OPENDIVDB_TEST_DISK does not tell letter case apart")
	}
	return folder
}

func isCaseSensitive(t *testing.T, folder string) bool {
	t.Helper()
	file := writeFile(t, "", folder, "letter-case")
	defer os.Remove(file)
	_, err := os.Stat(filepath.Join(folder, "LETTER-CASE"))
	return err != nil
}

// possible has the values that a document can have after everything that a writer did. "" means that there is none.
type possible map[string][]string

// writeUntilFailure adds, replaces and deletes documents until something fails, and returns what must be there. After a failure,
// the change can have been made or not. confirmed is called for each write that succeeded.
func (s *system) writeUntilFailure(database *client.Database, writer int, confirmed func()) possible {
	expected := make(possible)
	documents := database.Collection(fmt.Sprintf("Writer %d", writer%3))
	for number := 0; ; number++ {
		id, value := fmt.Sprintf("%d-%d", writer, number), fmt.Sprintf("%s %d", testContent, number)
		if number%3 == 1 { // The document before is replaced.
			id = fmt.Sprintf("%d-%d", writer, number-1)
		}
		_, err := documents.Write(s.Context(), id, value)
		value = `"` + value + `"`
		if err == nil && number%5 == 4 {
			expected[id] = []string{value}
			value, err = "", documents.Delete(s.Context(), id)
		}
		if err != nil {
			if expected[id] == nil {
				expected[id] = []string{""}
			}
			expected[id] = append(expected[id], value)
			return expected
		}
		expected[id] = []string{value}
		confirmed()
	}
}

// Every change that a client got confirmed must be in the promoted backup, although clients write until the last moment.
func TestSwitchOver(t *testing.T) {
	needSignals(t)
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	database := main.connect(serving)
	main.write(database, "Before", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time", "not_copied=0")

	// The clients start only now, because together they write faster than the backup can follow for long.
	const writers, enough = 8, 500
	results := make([]possible, writers)
	confirmations := make(chan struct{}, enough)
	var writing sync.WaitGroup
	for writer := range writers {
		writing.Go(func() {
			results[writer] = main.writeUntilFailure(database, writer, func() {
				select {
				case confirmations <- struct{}{}:
				default:
				}
			})
		})
	}
	limit := time.After(longestWait)
	for range enough {
		select {
		case <-confirmations:
		case <-limit:
			t.Fatal("the clients cannot write")
		}
	}
	serving.stop()
	lines := serving.lines()
	if last := lines[len(lines)-1]; !strings.Contains(last, "a connected backup has every change") {
		t.Errorf("the last line of the main copy is %q", last)
	}
	writing.Wait()
	copying.stop()

	promoting := other.start("promote")
	promoting.expectEnd(0)
	promoting.waitFor(fmt.Sprintf("opendivdb serve --config %q", other.file))
	promoted := other.serve()
	documents := other.connect(promoted)
	found := make(map[string]string)
	for number := range 3 {
		collection := documents.Collection(fmt.Sprintf("Writer %d", number))
		all, err := collection.Documents(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		for _, document := range all {
			found[document.ID] = string(document.Data)
		}
	}
	confirmed := 0
	for _, expected := range results {
		for id, values := range expected {
			value := found[id]
			delete(found, id)
			isPossible := false
			for _, allowed := range values {
				isPossible = isPossible || value == allowed
			}
			if !isPossible {
				t.Errorf("%s is %q, want one of %q", id, value, values)
			}
			if len(values) == 1 {
				confirmed++
			}
		}
	}
	if len(found) > 0 {
		t.Errorf("nobody wrote these documents: %v", found)
	}
	if _, err := documents.Collection("Before").Document(t.Context(), "apple"); err != nil {
		t.Errorf("the document from before the backup: %v", err)
	}
	t.Logf("%d documents were confirmed", confirmed)
	other.write(documents, "Fruits", "apple")
	started := time.Now()
	promoted.send(syscall.SIGTERM)
	promoted.expectEnd(0)
	promoted.waitFor("could not confirm that a backup has every change", "no backup is connected")
	if took := time.Since(started); took > longestStop {
		t.Errorf("stopping took %v", took)
	}
}
