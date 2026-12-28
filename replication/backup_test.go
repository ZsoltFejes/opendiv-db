package replication

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
)

func (n *network) backup(t testing.TB, config opendivdb.Config, key string) *Backup {
	t.Helper()
	if config.Path == "" {
		config.Path = t.TempDir()
	}
	backup, err := OpenBackup(config, "main.example:7400", key)
	if err != nil {
		t.Fatal(err)
	}
	backup.dial = n.dial
	return backup
}

// run follows until stop is called or the test ends. stop returns the error of Run.
func run(t testing.TB, backup *Backup) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- backup.Run(ctx) }()
	stop = sync.OnceValue(func() error {
		cancel()
		return <-ended
	})
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("Run returned %v", err)
		}
	})
	return stop
}

// contentsOf returns the time and data of each document, by collection and ID, and "unreadable" for those that are.
func contentsOf(t testing.TB, database *opendivdb.Database) map[string]string {
	t.Helper()
	collections, err := database.Collections()
	if err != nil {
		t.Fatal(err)
	}
	contents := make(map[string]string)
	for _, collection := range collections {
		for document, err := range database.Collection(collection.Name).All() {
			switch {
			case errors.Is(err, opendivdb.ErrUnreadable):
				contents[collection.Name+"/"+document.FileName] = "unreadable"
			case err != nil:
				t.Fatal(err)
			default:
				contents[collection.Name+"/"+document.ID] = document.UpdatedAt.Format(time.RFC3339Nano) + " " + string(document.Data)
			}
		}
	}
	return contents
}

func expectEqualCopies(t testing.TB, database *opendivdb.Database, backup *Backup) {
	t.Helper()
	main, copied := contentsOf(t, database), contentsOf(t, backup.Database())
	for name, content := range main {
		if copied[name] != content {
			t.Errorf("%s is %q in the backup, want %q", name, copied[name], content)
		}
	}
	for name, content := range copied {
		if _, found := main[name]; !found {
			t.Errorf("the backup still has %s: %q", name, content)
		}
	}
}

func expectNoProblem(t testing.TB, backup *Backup) {
	t.Helper()
	if status := backup.Status(); !status.Connected || status.Problem != nil || status.NotCopiedCount != 0 || len(status.NotCopied) != 0 {
		t.Errorf("the status is %+v", status)
	}
}

func TestOpenBackupRefuses(t *testing.T) {
	for name, test := range map[string]struct {
		config       opendivdb.Config
		address, key string
	}{
		"a short key":             {opendivdb.Config{Path: t.TempDir()}, "main.example:7400", "short"},
		"an address with no port": {opendivdb.Config{Path: t.TempDir()}, "main.example", testKey},
		"no folder":               {opendivdb.Config{}, "main.example:7400", testKey},
	} {
		if _, err := OpenBackup(test.config, test.address, test.key); err == nil {
			t.Errorf("%s was accepted", name)
		}
		if test.config.Path == "" {
			continue
		}
		if entries, err := os.ReadDir(test.config.Path); err != nil || len(entries) != 0 {
			t.Errorf("%s: the folder was changed: %v, %v", name, entries, err)
		}
	}
	folder := t.TempDir()
	write(t, openDatabase(t, opendivdb.Config{Path: folder}), "Fruits", "apple", 1)
	if _, err := OpenBackup(opendivdb.Config{Path: folder}, "main.example:7400", testKey); !errors.Is(err, opendivdb.ErrNotReplica) {
		t.Errorf("the folder of a database returned %v, want ErrNotReplica", err)
	}
}

func TestChangeArrives(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database, connection := openDatabase(t, opendivdb.Config{EncryptionKey: "of the main copy"}), &network{}
		server := newServer(t, database)
		advance := server.advance
		var latest opendivdb.Position
		server.advance = func() (position opendivdb.Position, err error) {
			latest, err = advance()
			return latest, err
		}
		connection.start(t, server)
		backup := connection.backup(t, opendivdb.Config{EncryptionKey: "of the backup"}, testKey)
		run(t, backup)
		synctest.Wait()
		subscription, err := backup.Database().Collection("Fruits").Subscribe()
		if err != nil {
			t.Fatal(err)
		}
		defer subscription.Unsubscribe()
		started := time.Now()
		for _, change := range []func(){
			func() { write(t, database, "Fruits", "apple", 1) },
			func() { write(t, database, "Fruits", "apple", "two") },
			func() { remove(t, database, "Fruits", "apple") },
			func() {
				for number := range 30 {
					write(t, database, "Fruits", fmt.Sprint(number), number)
				}
			},
		} {
			time.Sleep(time.Millisecond) // Each change has its own time.
			change()
			synctest.Wait()
			expectEqualCopies(t, database, backup)
			if source, position := backup.replica.Position(); source != server.source.ID() || position != latest {
				t.Errorf("the backup recorded %s, %v, want %s, %v", source, position, server.source.ID(), latest)
			}
		}
		if duration := time.Since(started); duration >= time.Second {
			t.Errorf("copying took %v", duration)
		}
		want, err := database.Collection("Fruits").Documents()
		if err != nil {
			t.Fatal(err)
		}
		if got, err := subscription.Next(t.Context()); err != nil || len(got) != len(want) {
			t.Errorf("the subscription of the backup returned %d documents, %v, want %d", len(got), err, len(want))
		}
		expectNoProblem(t, backup)
	})
}

func TestRetryPauses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		var mutex sync.Mutex
		var attempts []time.Time
		backup := connection.backup(t, opendivdb.Config{}, testKey)
		backup.dial = func(ctx context.Context, network, address string) (net.Conn, error) {
			mutex.Lock()
			defer mutex.Unlock()
			attempts = append(attempts, time.Now())
			return connection.dial(ctx, network, address)
		}
		expectAttempts := func(started time.Time, want ...int) {
			t.Helper()
			mutex.Lock()
			defer mutex.Unlock()
			var got []int
			for _, attempt := range attempts {
				if !attempt.Before(started) {
					got = append(got, int(attempt.Sub(started).Round(time.Second)/time.Second))
				}
			}
			if !slices.Equal(got, want) {
				t.Errorf("attempts after %v seconds, want %v", got, want)
			}
		}
		started := time.Now()
		run(t, backup)
		time.Sleep(4 * time.Minute)
		synctest.Wait()
		expectAttempts(started, 0, 1, 3, 7, 15, 31, 63, 123, 183)
		if status := backup.Status(); status.Connected || !errors.Is(status.Problem, syscall.ECONNREFUSED) || !status.UpToDate.IsZero() {
			t.Errorf("without a main copy, the status is %+v", status)
		}

		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		stop := connection.start(t, server)
		time.Sleep(time.Minute)
		synctest.Wait()
		expectNoProblem(t, backup)
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		connection.listen().Close()
		started = time.Now()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		expectAttempts(started, 1, 3)
	})
}

// If the backup cannot store what it gets, it must not ask for the same documents every second.
func TestPausesGrowWhileStoringFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database, connection, folder := openDatabase(t, opendivdb.Config{}), &network{}, t.TempDir()
		connection.start(t, newServer(t, database))
		backup := connection.backup(t, opendivdb.Config{Path: folder}, testKey)
		run(t, backup)
		synctest.Wait()
		// The identity file can still be changed, but no collection can be created.
		if err := os.Chmod(folder, 0o555); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(folder, 0o755)
		if err := os.Mkdir(filepath.Join(folder, "test"), 0o755); err == nil {
			t.Skip("this user can write everywhere")
		}
		write(t, database, "Fruits", "apple", 1)
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		connection.mutex.Lock()
		dialed := connection.dialed
		connection.mutex.Unlock()
		if dialed > 10 {
			t.Errorf("the backup connected %d times in 3 minutes", dialed)
		}
		if status := backup.Status(); status.Problem == nil || status.Connected || time.Since(status.UpToDate) < 3*time.Minute {
			t.Errorf("while storing fails, the status is %+v", status)
		}
		if err := os.Chmod(folder, 0o755); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		expectEqualCopies(t, database, backup)
		expectNoProblem(t, backup)
	})
}

func TestInterruptedChanges(t *testing.T) {
	// follow returns how many bytes the first connection moved. It breaks after a number of them.
	follow := func(t *testing.T, bytes int) (moved int) {
		synctest.Test(t, func(t *testing.T) {
			database, connection := openDatabase(t, opendivdb.Config{}), &network{}
			connection.start(t, newServer(t, database))
			backup := connection.backup(t, opendivdb.Config{}, testKey)
			var first *cutConnection
			connection.changeConnections(func(ordinary net.Conn) net.Conn {
				if first == nil {
					first = &cutConnection{Conn: ordinary, left: bytes}
					return first
				}
				return ordinary
			})
			run(t, backup)
			time.Sleep(2 * time.Second) // The second attempt connects.
			synctest.Wait()
			for number := range 4 {
				write(t, database, "Fruits", fmt.Sprint(number), strings.Repeat("x", 300))
				synctest.Wait()
				if number%2 == 0 {
					remove(t, database, "Fruits", fmt.Sprint(number))
					synctest.Wait()
				}
			}
			time.Sleep(2 * time.Second)
			synctest.Wait()
			expectEqualCopies(t, database, backup)
			expectNoProblem(t, backup)
			first.mutex.Lock()
			defer first.mutex.Unlock()
			moved = bytes - first.left
		})
		return moved
	}
	complete := follow(t, 1<<30)
	if complete < 4000 {
		t.Fatalf("everything together had only %d bytes", complete)
	}
	for bytes := 500; bytes < complete; bytes += 500 {
		t.Run(fmt.Sprintf("after %d bytes", bytes), func(t *testing.T) {
			t.Parallel()
			if moved := follow(t, bytes); moved != bytes {
				t.Errorf("the connection was not cut, it moved %d bytes", moved)
			}
		})
	}
}

func TestStatusOfUnreadableDocuments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database, connection := openDatabase(t, opendivdb.Config{Path: folder}), &network{}
		connection.start(t, newServer(t, database))
		backup := connection.backup(t, opendivdb.Config{}, testKey)
		run(t, backup)
		synctest.Wait()

		// The documents are damaged while the backup cannot ask for them.
		connection.interrupt()
		write(t, database, "Fruits", "good", 1)
		for number := range 150 {
			id := fmt.Sprintf("%03d", number)
			write(t, database, "Fruits", id, number)
			writeFile(t, folder, "Fruits", id, "damaged")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		status := backup.Status()
		if status.NotCopiedCount != 150 || len(status.NotCopied) != 100 || !status.Connected || status.Problem != nil {
			t.Fatalf("the status has %d of %d documents, connected %t, problem %v", len(status.NotCopied), status.NotCopiedCount, status.Connected, status.Problem)
		}
		for number, document := range status.NotCopied {
			if document.Collection != "Fruits" || document.ID != fmt.Sprintf("%03d", number) || document.Reason == nil {
				t.Errorf("document %d in the status is %+v", number, document)
			}
		}
		before := status.UpToDate
		time.Sleep(time.Minute)
		synctest.Wait()
		if after := backup.Status().UpToDate; !after.After(before) {
			t.Errorf("up to date at %v and a minute later at %v", before, after)
		}

		write(t, database, "Fruits", "000", 1)
		remove(t, database, "Fruits", "001")
		synctest.Wait()
		if status := backup.Status(); status.NotCopiedCount != 148 || status.NotCopied[0].ID != "002" {
			t.Errorf("after two were repaired, the status has %d documents and starts with %+v", status.NotCopiedCount, status.NotCopied[0])
		}
		if document, err := backup.Database().Collection("Fruits").Document("000"); err != nil || string(document.Data) != "1" {
			t.Errorf("the repaired document is %+v, %v", document, err)
		}
	})
}

func TestStatusOfOtherServers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database, connection := openDatabase(t, opendivdb.Config{}), &network{}
		other, err := NewServer(database, testKey+"!")
		if err != nil {
			t.Fatal(err)
		}
		stop := connection.start(t, other)
		backup := connection.backup(t, opendivdb.Config{}, testKey)
		run(t, backup)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if status := backup.Status(); status.Connected || !errors.Is(status.Problem, ErrWrongKey) {
			t.Errorf("with a wrong key, the status is %+v", status)
		}
		if err := stop(); err != nil {
			t.Fatal(err)
		}
		connection.start(t, newServer(t, database))
		time.Sleep(time.Minute)
		synctest.Wait()
		write(t, database, "Fruits", "apple", 1)
		synctest.Wait()
		expectNoProblem(t, backup)
		expectEqualCopies(t, database, backup)
	})
}

// The counter of the main copy cannot be raised, for example because its disk does not work.
func TestStatusOfProblemOnMainCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database, connection := openDatabase(t, opendivdb.Config{}), &network{}
		server := newServer(t, database)
		advance := server.advance
		broken := make(chan struct{})
		server.advance = func() (opendivdb.Position, error) {
			select {
			case <-broken:
				return advance()
			default:
				return opendivdb.Position{}, syscall.EIO
			}
		}
		connection.start(t, server)
		backup := connection.backup(t, opendivdb.Config{}, testKey)
		run(t, backup)
		synctest.Wait()
		write(t, database, "Fruits", "apple", 1)
		time.Sleep(time.Second)
		synctest.Wait()
		if status := backup.Status(); status.Problem == nil || !strings.Contains(status.Problem.Error(), syscall.EIO.Error()) {
			t.Errorf("the problem of the main copy is reported as %v", status.Problem)
		}
		if contents := contentsOf(t, backup.Database()); len(contents) != 0 {
			t.Errorf("the backup has %v", contents)
		}
		close(broken)
		time.Sleep(time.Minute)
		synctest.Wait()
		expectNoProblem(t, backup)
		expectEqualCopies(t, database, backup)
	})
}

// The bubble also fails the test if a goroutine is left.
func TestRunEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		backup := connection.backup(t, opendivdb.Config{}, testKey)
		stopWithoutServer := run(t, backup)
		time.Sleep(10 * time.Second)
		started := time.Now()
		if err := stopWithoutServer(); err != nil || time.Since(started) != 0 {
			t.Errorf("without a server, Run returned %v after %v", err, time.Since(started))
		}
		connection.start(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		for range 2 {
			stop := run(t, backup)
			synctest.Wait()
			expectNoProblem(t, backup)
			if err := backup.Run(t.Context()); err == nil {
				t.Error("a second Run at the same time returned nil")
			}
			started := time.Now()
			if err := stop(); err != nil {
				t.Errorf("Run returned %v", err)
			}
			if duration := time.Since(started); duration != 0 {
				t.Errorf("ending took %v", duration)
			}
			connection.expectClosed(t)
			if status := backup.Status(); status.Connected || status.Problem != nil {
				t.Errorf("after Run, the status is %+v", status)
			}
		}
	})
}

// Without changes, the backup must notice too that its folder is not its own any more.
func TestLostFolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.connection.start(t, both.server)
		ended := make(chan error, 1)
		go func() { ended <- both.backup.Run(t.Context()) }()
		synctest.Wait()
		both.expectEqual(t)
		if err := os.RemoveAll(both.backupFolder); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if err := <-ended; !errors.Is(err, opendivdb.ErrIdentity) || time.Since(started) > longestWait {
			t.Errorf("Run returned %v after %v, want ErrIdentity", err, time.Since(started))
		}
		synctest.Wait()
		both.connection.expectClosed(t)
	})
}

func TestSoonWellAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		write(t, both.database, "Fruits", "apple", 1)
		both.start(t)
		both.connection.interrupt()
		synctest.Wait()
		if status := both.backup.Status(); status.Connected || status.Problem == nil {
			t.Errorf("after an interruption, the status is %+v", status)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		both.expectEqual(t)
		if since := time.Since(both.backup.Status().UpToDate); since != 0 {
			t.Errorf("the backup was up to date %v ago", since)
		}
	})
}

func TestUpToDateOnlyWithoutMore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.answerDocuments = 1
		steps := both.steps(t)
		steps.until(t, never)
		steps.comparison, steps.compared = nil, true
		write(t, both.database, "Fruits", "apple", 1)
		write(t, both.database, "Fruits", "pear", 1)
		steps.followChangesNow(t)
		if status := both.backup.Status(); !status.UpToDate.IsZero() {
			t.Error("the backup claims to be up to date with one of two changes")
		}
		steps.followChangesNow(t)
		if status := both.backup.Status(); status.UpToDate.IsZero() {
			t.Error("the backup is not up to date with both changes")
		}
	})
}

func TestApply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		steps := both.steps(t)
		position, err := both.server.advance()
		if err != nil {
			t.Fatal(err)
		}
		apple := documentItem(opendivdb.Document{Collection: "Fruits", ID: "apple", UpdatedAt: time.Now(), Data: []byte("1")})
		impossible := apple
		impossible.ID = strings.Repeat("n", 5000)
		expect := func(documents, notCopied int) {
			t.Helper()
			if contents := contentsOf(t, both.backup.Database()); len(contents) != documents {
				t.Errorf("the backup has %v, want %d documents", contents, documents)
			}
			if status := both.backup.Status(); status.NotCopiedCount != notCopied {
				t.Errorf("%d documents are reported, want %d", status.NotCopiedCount, notCopied)
			}
		}
		if err := steps.apply(t.Context(), []item{impossible, apple}, position); err != nil {
			t.Errorf("a name that is not possible here stopped everything: %v", err)
		}
		expect(1, 1)
		if err := steps.apply(t.Context(), []item{unreadableItem("Fruits", "apple", "damaged")}, position); err != nil {
			t.Error(err)
		}
		expect(1, 2)
		if err := steps.apply(t.Context(), []item{deletedItem("Fruits", impossible.ID), deletedItem("Fruits", "apple")}, position); err != nil {
			t.Error(err)
		}
		expect(0, 0)

		unknown := apple
		unknown.State = 9
		if err := steps.apply(t.Context(), []item{unknown}, position); !errors.Is(err, ErrIncompatible) {
			t.Errorf("an unknown state returned %v, want ErrIncompatible", err)
		}
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		if err := steps.apply(ended, []item{apple}, position); !errors.Is(err, context.Canceled) {
			t.Errorf("after the end, apply returned %v", err)
		}
		expect(0, 0)
	})
}

// A wrong answer must never be taken for missing documents.
func TestWrongAnswers(t *testing.T) {
	for name, test := range map[string]struct {
		path   string
		answer any
	}{
		"list of another part":        {listPath, listAnswer{After: "x", Through: "y", End: true}},
		"list with a missing entry":   {listPath, listAnswer{Count: 1, End: true}},
		"list without progress":       {listPath, listAnswer{}},
		"fetch without items":         {fetchPath, fetchAnswer{}},
		"fetch with a missing item":   {fetchPath, fetchAnswer{Answered: 2, Items: []item{deletedItem("Fruits", "apple")}}},
		"fetch of another document":   {fetchPath, fetchAnswer{Answered: 1, Items: []item{deletedItem("Fruits", "pear")}}},
		"fetch of another collection": {fetchPath, fetchAnswer{Answered: 1, Items: []item{deletedItem("Herbs", "apple")}}},
		"fetch with too many items":   {fetchPath, fetchAnswer{Answered: 2, Items: []item{deletedItem("Fruits", "apple"), deletedItem("Fruits", "apple")}}},
	} {
		encryption, err := serverTLS(testKey)
		if err != nil {
			t.Fatal(err)
		}
		web := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			if request.URL.Path != test.path {
				t.Errorf("%s: %s was asked", name, request.URL.Path)
			}
			if err := writeMessage(writer, test.answer); err != nil {
				t.Error(err)
			}
		}))
		web.TLS = encryption
		web.StartTLS()
		config, err := clientTLS(testKey)
		if err != nil {
			t.Fatal(err)
		}
		client := newClient(t.Context(), web.Listener.Addr().String(), config, new(net.Dialer).DialContext)
		if test.path == listPath {
			_, err = client.list(t.Context(), "Fruits", "")
		} else {
			_, err = client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", FileName: "apple", ID: "apple"}})
		}
		if !errors.Is(err, errWrongAnswer) {
			t.Errorf("%s returned %v, want errWrongAnswer", name, err)
		}
		client.http.CloseIdleConnections()
		web.Close()
	}
}

// JSON can hold this time, but Go writes no years after 9999 in UTC.
func TestDocumentThatCannotBeWritten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		writeFile(t, both.mainFolder, "Fruits", "apple", `{"ID":"apple","Collection":"Fruits","Updated_at":"9999-12-31T23:59:59-01:00","Data":1}`)
		write(t, both.database, "Fruits", "pear", 1)
		both.start(t)
		if contents := contentsOf(t, both.backup.Database()); len(contents) != 1 || contents["Fruits/pear"] == "" {
			t.Errorf("the backup has %v, want the pear", contents)
		}
		status := both.backup.Status()
		if status.Problem != nil || status.UpToDate.IsZero() || status.NotCopiedCount != 1 || status.NotCopied[0].ID != "apple" {
			t.Errorf("the status is %+v, want only the apple in it", status)
		}
	})
}

func TestPromotedFolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database, connection, folder := openDatabase(t, opendivdb.Config{}), &network{}, t.TempDir()
		connection.start(t, newServer(t, database))
		backup := connection.backup(t, opendivdb.Config{Path: folder}, testKey)
		ended := make(chan error, 1)
		go func() { ended <- backup.Run(t.Context()) }()
		synctest.Wait()
		write(t, database, "Fruits", "apple", 1)
		synctest.Wait()
		if err := opendivdb.Promote(folder); err != nil {
			t.Fatal(err)
		}
		write(t, database, "Fruits", "pear", 1)
		if err := <-ended; !errors.Is(err, opendivdb.ErrIdentity) {
			t.Errorf("Run returned %v, want ErrIdentity", err)
		}
		if status := backup.Status(); status.Connected || !errors.Is(status.Problem, opendivdb.ErrIdentity) {
			t.Errorf("the status is %+v", status)
		}
		if contents := contentsOf(t, openDatabase(t, opendivdb.Config{Path: folder})); len(contents) != 1 {
			t.Errorf("the promoted folder has %v", contents)
		}
	})
}

// The disk of the backup may not tell apart what the main copy has as two documents.
func TestDocumentsWithSimilarNames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mainFolder, backupFolder := os.Getenv("OPENDIVDB_TEST_DISK"), t.TempDir()
		if mainFolder == "" {
			t.Skip("OPENDIVDB_TEST_DISK is not set to a folder on a disk that tells letter case apart")
		}
		mainFolder, err := os.MkdirTemp(mainFolder, "main")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(mainFolder)
		writeFile(t, backupFolder, ".", ".probe", "")
		if _, err := os.Stat(filepath.Join(backupFolder, ".PROBE")); err != nil {
			t.Skip("the disk of the backup tells letter case apart")
		}
		database, connection := openDatabase(t, opendivdb.Config{Path: mainFolder}), &network{}
		connection.start(t, newServer(t, database))
		backup := connection.backup(t, opendivdb.Config{Path: backupFolder}, testKey)
		run(t, backup)
		synctest.Wait()
		write(t, database, "Fruits", "apple", 1)
		synctest.Wait()
		write(t, database, "Fruits", "Apple", 2)
		write(t, database, "fruits", "pear", 3)
		synctest.Wait()
		if contents := contentsOf(t, backup.Database()); len(contents) != 1 || !strings.HasSuffix(contents["Fruits/apple"], " 1") {
			t.Errorf("the backup has %v, want the first document", contents)
		}
		status := backup.Status()
		var notCopied []string
		for _, document := range status.NotCopied {
			notCopied = append(notCopied, document.Collection+"/"+document.ID)
		}
		if !slices.Equal(notCopied, []string{"Fruits/Apple", "fruits/pear"}) || status.Problem != nil {
			t.Errorf("not copied are %v, problem %v", notCopied, status.Problem)
		}

		// The notice about the deletion comes after the one about the new document, but the place is free already.
		remove(t, database, "Fruits", "apple")
		write(t, database, "Fruits", "Apple", 4)
		synctest.Wait()
		if contents := contentsOf(t, backup.Database()); len(contents) != 1 || !strings.HasSuffix(contents["Fruits/Apple"], " 4") {
			t.Errorf("the backup has %v, want only the new document", contents)
		}
		if status := backup.Status(); status.NotCopiedCount != 1 {
			t.Errorf("not copied are %+v", status.NotCopied)
		}
	})
}
