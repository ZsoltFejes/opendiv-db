package replication

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/testnetwork"
)

func write(t testing.TB, database *opendivdb.Database, collection, id string, value any) opendivdb.Document {
	t.Helper()
	document, err := database.Collection(collection).Write(id, value)
	if err != nil {
		t.Fatal(err)
	}
	return document
}

func remove(t testing.TB, database *opendivdb.Database, collection, id string) {
	t.Helper()
	if err := database.Collection(collection).Delete(id); err != nil {
		t.Fatal(err)
	}
}

// describeItems makes items short enough to compare: "Fruits/apple=1", "Fruits/pear deleted" or "Fruits/plum unreadable".
func describeItems(items []item) []string {
	described := []string{}
	for _, item := range items {
		text := item.Collection + "/" + item.ID
		switch item.State {
		case exists:
			text += "=" + string(item.Data)
		case deleted:
			text += " deleted"
		case unreadable:
			text += " unreadable"
			if item.Problem == "" {
				text += " without a reason"
			}
		default:
			text += fmt.Sprintf(" has state %d", item.State)
		}
		described = append(described, text)
	}
	return described
}

func expectItems(t testing.TB, items []item, want ...string) {
	t.Helper()
	if got := describeItems(items); !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestPortInUse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	defer listener.Close()
	if err := newServer(t, openDatabase(t, opendivdb.Config{})).ListenAndServe(t.Context(), listener.Addr().String()); err == nil {
		t.Error("ListenAndServe returned nil although the port is in use")
	}
}

func TestListenAfterTheEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	server := newServer(t, openDatabase(t, opendivdb.Config{}))
	for _, address := range []string{"127.0.0.1:0", "localhost:0"} {
		if err := server.ListenAndServe(ctx, address); err != nil {
			t.Errorf("ListenAndServe(%q) returned %v, want nil", address, err)
		}
	}
}

func TestNewServerRefuses(t *testing.T) {
	if _, err := NewServer(openDatabase(t, opendivdb.Config{}), "too short"); err == nil {
		t.Error("a short key was accepted")
	}
	replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewServer(replica.Database(), testKey); !errors.Is(err, opendivdb.ErrReplica) {
		t.Errorf("the database of a backup returned %v, want ErrReplica", err)
	}
}

// The bubble also fails the test if a goroutine is left.
func TestServeEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		stop := connection.start(t, server)
		client := connection.client(t, testKey)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		waiting := make(chan error)
		go func() {
			_, err := client.changes(t.Context(), 0, true)
			waiting <- err
		}()
		synctest.Wait()
		if err := server.ListenAndServe(t.Context(), "127.0.0.1:0"); err == nil {
			t.Error("a second ListenAndServe at the same time returned nil")
		}
		started := time.Now()
		if err := stop(); err != nil {
			t.Errorf("the server ended with %v", err)
		}
		if err := <-waiting; err == nil {
			t.Error("the waiting request got an answer from a server that ended")
		}
		if duration := time.Since(started); duration != 0 {
			t.Errorf("ending took %v", duration)
		}
		connection.start(t, server) // It can start again.
		if _, err := client.changes(t.Context(), 0, false); !errors.Is(err, errUnknownSession) {
			t.Errorf("the session of the first run returned %v, want errUnknownSession", err)
		}
	})
}

func TestConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		source, err := database.Source()
		if err != nil {
			t.Fatal(err)
		}
		position, err := source.Advance()
		if err != nil {
			t.Fatal(err)
		}
		connection := &network{}
		connection.start(t, newServer(t, database))
		client := connection.client(t, testKey)
		later := opendivdb.Position{Run: position.Run, Count: position.Count + 1}
		for name, test := range map[string]struct {
			position opendivdb.Position
			reached  bool
		}{
			"the same":         {position, true},
			"a later position": {later, false},
			"another run":      {opendivdb.Position{Run: "another", Count: 1}, false},
		} {
			answer, err := client.connect(t.Context(), test.position)
			if err != nil || answer.Source != source.ID() || answer.Reached != test.reached || answer.Session == "" {
				t.Errorf("%s: connect returned %+v, %v", name, answer, err)
			}
		}
	})
}

func TestChangesWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		_, client := connected(t, newServer(t, database))
		expect := func(after uint64, wait bool, duration time.Duration, want ...string) {
			t.Helper()
			started := time.Now()
			answer, err := client.changes(t.Context(), after, wait)
			if err != nil || !answer.Known || answer.Last < after || answer.More {
				t.Errorf("changes after %d returned %+v, %v", after, answer, err)
			}
			if len(answer.Items) == 0 && answer.Last != after {
				t.Errorf("without changes, the last number after %d is %d", after, answer.Last)
			}
			if took := time.Since(started); took != duration {
				t.Errorf("changes after %d took %v, want %v", after, took, duration)
			}
			expectItems(t, answer.Items, want...)
		}
		expect(0, false, 0)
		expect(0, true, 30*time.Second)
		go func() {
			time.Sleep(10 * time.Second)
			write(t, database, "Fruits", "apple", 1)
		}()
		expect(0, true, 10*time.Second, "Fruits/apple=1")
		write(t, database, "Fruits", "apple", 2)
		synctest.Wait() // Changes that are noticed together have no order.
		write(t, database, "Fruits", "pear", 1)
		remove(t, database, "Fruits", "pear")
		synctest.Wait()
		expect(1, true, 0, "Fruits/apple=2", "Fruits/pear deleted")
		latest, err := client.connect(t.Context(), opendivdb.Position{})
		if err != nil {
			t.Fatal(err)
		}
		if answer, err := client.changes(t.Context(), latest.Last+1, true); err != nil || answer.Known || answer.Last != latest.Last {
			t.Errorf("changes after a number of the future returned %+v, %v, want the number %d", answer, err, latest.Last)
		}
	})
}

func TestAnswerLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		if server.limits.answerDocuments != 1000 || server.limits.answerBytes != 8<<20 {
			t.Errorf("the limits are %+v", server.limits)
		}
		server.limits.answerDocuments, server.limits.answerBytes = 3, 1000
		_, client := connected(t, server)
		var wanted []wantedDocument
		want := func(id string) {
			wanted = append(wanted, wantedDocument{Collection: "Fruits", FileName: id, ID: id})
			synctest.Wait() // Changes that are noticed together have no order.
		}
		for number := range 4 {
			id := fmt.Sprint(number)
			write(t, database, "Fruits", id, number)
			want(id)
		}
		large := strings.Repeat("x", 100_000)
		write(t, database, "Fruits", "large", large)
		want("large")
		write(t, database, "Fruits", "small", 1)
		want("small")

		sizes := func(items []item) []int {
			var sizes []int
			for _, item := range items {
				sizes = append(sizes, len(item.Data))
			}
			return sizes
		}
		parts := [][]int{{1, 1, 1}, {1, len(large) + 2}, {1}}
		after := uint64(0)
		for number, part := range parts {
			answer, err := client.changes(t.Context(), after, false)
			if err != nil || answer.More != (number < 2) || !slices.Equal(sizes(answer.Items), part) {
				t.Errorf("changes %d has documents of %v bytes, more %t, %v; want %v", number, sizes(answer.Items), answer.More, err, part)
			}
			after = answer.Last

			fetched, err := client.fetch(t.Context(), wanted)
			if err != nil || fetched.Answered != len(part) || !slices.Equal(sizes(fetched.Items), part) {
				t.Errorf("fetch %d has %d documents of %v bytes, %v; want %v", number, fetched.Answered, sizes(fetched.Items), err, part)
			}
			wanted = wanted[min(fetched.Answered, len(wanted)):]
		}
		if latest := after; latest != 6 {
			t.Errorf("the last number is %d, want 6", latest)
		}
	})
}

func TestListParts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database := openDatabase(t, opendivdb.Config{Path: folder})
		server := newServer(t, database)
		if server.limits.listNames != 10_000 || server.limits.listTime != 500*time.Millisecond {
			t.Errorf("the limits are %+v", server.limits)
		}
		server.limits.listNames = 10
		_, client := connected(t, server)
		for number := range 25 {
			write(t, database, "Fruits", fmt.Sprintf("%02d", number), number)
		}
		writeFile(t, folder, "Fruits", "07", "damaged")
		writeFile(t, folder, "Fruits", ".DS_Store", "of the system")
		after, listed := "", 0
		for part, want := range []struct {
			count   int
			through string
			end     bool
		}{{10, "09", false}, {10, "19", false}, {5, "24", true}} {
			answer, err := client.list(t.Context(), "Fruits", after)
			if err != nil || answer.After != after || answer.Through != want.through || answer.End != want.end ||
				answer.Count != want.count || len(answer.Entries) != want.count || answer.Problem != "" {
				t.Fatalf("part %d is %+v, %v", part, answer, err)
			}
			for _, entry := range answer.Entries {
				name := fmt.Sprintf("%02d", listed)
				listed++
				if name == "07" {
					if entry.FileName != name || entry.ID != "" || entry.Problem == "" {
						t.Errorf("the damaged document is listed as %+v", entry)
					}
					continue
				}
				document, err := database.Collection("Fruits").Document(name)
				if err != nil {
					t.Fatal(err)
				}
				if want := (listEntry{FileName: name, ID: name, Fingerprint: fingerprint(document)}); entry != want {
					t.Errorf("listed %+v, want %+v", entry, want)
				}
			}
			after = answer.Through
		}
		if answer, err := client.list(t.Context(), "Vegetables", ""); err != nil || !answer.End || answer.Count != 0 {
			t.Errorf("a missing collection is listed as %+v, %v", answer, err)
		}
	})
}

func TestListEndsInTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		server.limits.listTime = -1 // It is over at once, but each part has at least one document.
		_, client := connected(t, server)
		for _, id := range []string{"apple", "pear"} {
			write(t, database, "Fruits", id, 1)
		}
		first, firstErr := client.list(t.Context(), "Fruits", "")
		second, secondErr := client.list(t.Context(), "Fruits", first.Through)
		if err := errors.Join(firstErr, secondErr); err != nil || first.Count != 1 || first.End || second.Count != 1 || !second.End {
			t.Errorf("the parts are %+v and %+v, %v", first, second, err)
		}
	})
}

// A folder that was restored must never have the counter of an answer without also having its documents. So the counter is
// raised when everything is read.
func TestCounterIsRaisedAfterReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		advance := server.advance
		server.advance = func() (opendivdb.Position, error) {
			write(t, database, "Fruits", "apple", "written after reading")
			return advance()
		}
		_, client := connected(t, server)
		write(t, database, "Fruits", "apple", "old")
		synctest.Wait()
		changed, err := client.changes(t.Context(), 0, false)
		if err != nil {
			t.Fatal(err)
		}
		expectItems(t, changed.Items, `Fruits/apple="old"`)
		write(t, database, "Fruits", "apple", "old")
		fetched, err := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", FileName: "apple", ID: "apple"}})
		if err != nil {
			t.Fatal(err)
		}
		expectItems(t, fetched.Items, `Fruits/apple="old"`)
		if changed.Position.Run == "" || fetched.Position.Run != changed.Position.Run || fetched.Position.Count != changed.Position.Count+1 {
			t.Errorf("the positions are %v and then %v", changed.Position, fetched.Position)
		}
	})
}

func TestAnswersWithoutItemsRaiseNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		server.advance = func() (opendivdb.Position, error) {
			t.Error("the counter was raised")
			return opendivdb.Position{}, nil
		}
		write(t, database, "Fruits", "apple", 1)
		_, client := connected(t, server)
		_, changesErr := client.changes(t.Context(), 0, true)
		_, collectionsErr := client.collections(t.Context())
		_, listErr := client.list(t.Context(), "Fruits", "")
		if err := errors.Join(changesErr, collectionsErr, listErr); err != nil {
			t.Error(err)
		}
	})
}

// Without its identity file, a folder may be an empty one in the place of the database.
func TestMissingIdentityFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database := openDatabase(t, opendivdb.Config{Path: folder})
		write(t, database, "Fruits", "apple", 1)
		_, client := connected(t, newServer(t, database))
		if err := os.Remove(filepath.Join(folder, ".opendivdb-identity")); err != nil {
			t.Fatal(err)
		}
		_, connectErr := client.connect(t.Context(), opendivdb.Position{})
		_, changesErr := client.changes(t.Context(), 0, false)
		_, collectionsErr := client.collections(t.Context())
		_, listErr := client.list(t.Context(), "Fruits", "")
		_, emptyListErr := client.list(t.Context(), "Herbs", "")
		_, fetchErr := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", FileName: "apple", ID: "apple"}})
		for name, err := range map[string]error{
			"connect": connectErr, "changes": changesErr, "collections": collectionsErr, "fetch": fetchErr,
			"list": listErr, "list of a missing collection": emptyListErr,
		} {
			if err == nil || !strings.Contains(err.Error(), opendivdb.ErrIdentity.Error()) {
				t.Errorf("%s returned %v, want the reason", name, err)
			}
		}
	})
}

func TestFetchTellsReasonsApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database := openDatabase(t, opendivdb.Config{Path: folder})
		_, client := connected(t, newServer(t, database))
		write(t, database, "Fruits", "apple", 1)
		writeFile(t, folder, "Fruits", "damaged", "damaged")
		write(t, database, "Secret", "apple", 1)
		if err := os.Chmod(filepath.Join(folder, "Secret"), 0); err != nil {
			t.Fatal(err)
		}
		defer os.Chmod(filepath.Join(folder, "Secret"), 0o755)
		if _, err := os.ReadDir(filepath.Join(folder, "Secret")); err == nil {
			t.Skip("this user can read everything")
		}
		var wanted []wantedDocument
		for _, name := range [][2]string{
			{"Fruits", "apple"}, {"Fruits", "nothing"}, {"Fruits", "Apple"}, {"Fruits", "damaged"}, {"fruits", "apple"}, {"Herbs", "mint"}, {"Secret", "apple"},
		} {
			wanted = append(wanted, wantedDocument{Collection: name[0], FileName: name[1], ID: name[1]})
		}
		answer, err := client.fetch(t.Context(), wanted)
		if err != nil {
			t.Fatal(err)
		}
		// The other spellings can lead to the document, depending on the disk, but it does not have these names.
		expectItems(t, answer.Items, "Fruits/apple=1", "Fruits/nothing deleted", "Fruits/Apple deleted", "Fruits/damaged unreadable",
			"fruits/apple deleted", "Herbs/mint deleted", "Secret/apple unreadable")

		collections, err := client.collections(t.Context())
		if err != nil || !slices.Equal(collections.Names, []string{"Fruits", "Secret"}) {
			t.Errorf("the collections are %+v, %v", collections, err)
		}
		if list, err := client.list(t.Context(), "Secret", ""); err != nil || list.Problem == "" {
			t.Errorf("a collection that cannot be read is listed as %+v, %v", list, err)
		}
		if list, err := client.list(t.Context(), "fruits", ""); err != nil || list.Count != 0 || !list.End || list.Problem != "" {
			t.Errorf("a collection with another spelling is listed as %+v, %v", list, err)
		}
	})
}

// The volume with a collection can disappear while its documents are being read.
func TestFetchChecksCollectionsAfterReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder, volume := t.TempDir(), t.TempDir()
		if err := os.Symlink(volume, filepath.Join(folder, "Fruits")); err != nil {
			t.Skip(err)
		}
		database := openDatabase(t, opendivdb.Config{Path: folder})
		session := &session{Server: newServer(t, database)}
		write(t, database, "Fruits", "apple", 1)
		items := []item{session.wantedItem(wantedDocument{Collection: "Fruits", FileName: "apple", ID: "apple"})}
		if err := os.RemoveAll(volume); err != nil {
			t.Fatal(err)
		}
		items = append(items, session.wantedItem(wantedDocument{Collection: "Fruits", FileName: "pear", ID: "pear"}))
		session.checkCollections(items)
		expectItems(t, items, "Fruits/apple=1", "Fruits/pear unreadable")
	})
}

// On a disk that ignores letter case, writing Apple replaces apple.
func TestReplacedByOtherSpelling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		database := openDatabase(t, opendivdb.Config{Path: folder})
		_, client := connected(t, newServer(t, database))
		write(t, database, "Fruits", "apple", 1)
		if _, err := os.Stat(filepath.Join(folder, "Fruits", "Apple")); errors.Is(err, fs.ErrNotExist) {
			t.Skip("this disk does not ignore case")
		}
		synctest.Wait() // Changes that are noticed together have no order.
		write(t, database, "Fruits", "Apple", 2)
		synctest.Wait()
		answer, err := client.changes(t.Context(), 0, false)
		if err != nil {
			t.Fatal(err)
		}
		expectItems(t, answer.Items, "Fruits/apple deleted", "Fruits/Apple=2", "Fruits/Apple=2")
	})
}

func TestUnknownSessionAndVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, client := connected(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		if _, err := ask[connectAnswer](t.Context(), client, "/opendivdb/2/connect", connectRequest{}); !errors.Is(err, ErrIncompatible) {
			t.Errorf("another version returned %v, want ErrIncompatible", err)
		}
		if _, err := ask[connectAnswer](t.Context(), client, connectPath, "not this message"); err == nil || errors.Is(err, ErrIncompatible) {
			t.Errorf("a wrong message returned %v", err)
		}
		client.session = "another"
		_, changesErr := client.changes(t.Context(), 0, false)
		_, collectionsErr := client.collections(t.Context())
		_, listErr := client.list(t.Context(), "Fruits", "")
		_, fetchErr := client.fetch(t.Context(), nil)
		for name, err := range map[string]error{"changes": changesErr, "collections": collectionsErr, "list": listErr, "fetch": fetchErr} {
			if !errors.Is(err, errUnknownSession) {
				t.Errorf("%s of another session returned %v, want errUnknownSession", name, err)
			}
		}
	})
}

func TestLargeRequestIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		if server.limits.requestBytes != 16<<20 {
			t.Errorf("the limits are %+v", server.limits)
		}
		server.limits.requestBytes = 10_000
		_, client := connected(t, server)
		for size, accepted := range map[int]bool{9_000: true, 10_000: false} {
			wanted := []wantedDocument{{Collection: strings.Repeat("x", size)}}
			if _, err := client.fetch(t.Context(), wanted); (err == nil) != accepted {
				t.Errorf("a request with %d bytes returned %v", size, err)
			}
		}
	})
}

func TestSlowConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		connection, client := connected(t, newServer(t, database))
		write(t, database, "Fruits", "apple", strings.Repeat("x", 60_000))
		synctest.Wait()
		client.http.CloseIdleConnections()
		connection.ChangeConnections(func(fast net.Conn) net.Conn { return testnetwork.Slow(fast, 100) })
		started := time.Now()
		answer, err := client.changes(t.Context(), 0, false)
		if err != nil || len(answer.Items) != 1 {
			t.Errorf("with 100 bytes per second, changes returned %d items, %v", len(answer.Items), err)
		}
		if duration := time.Since(started); duration < 10*time.Minute {
			t.Errorf("60,000 bytes took only %v", duration)
		}
	})
}

// silentConnection stops moving anything after the encryption is set up.
type silentConnection struct {
	net.Conn
	left   *int
	closed chan struct{}
}

func (c silentConnection) Read(buffer []byte) (int, error) {
	if *c.left <= 0 {
		<-c.closed
		return 0, net.ErrClosed
	}
	count, err := c.Conn.Read(buffer[:min(len(buffer), *c.left)])
	*c.left -= count
	return count, err
}

func (c silentConnection) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return c.Conn.Close()
}

func TestSilentConnectionIsGivenUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		write(t, database, "Fruits", "apple", strings.Repeat("x", 100_000))
		connection, client := connected(t, newServer(t, database))
		client.http.CloseIdleConnections()
		left := 20_000
		connection.ChangeConnections(func(ordinary net.Conn) net.Conn {
			return silentConnection{Conn: ordinary, left: &left, closed: make(chan struct{})}
		})
		started := time.Now()
		if _, err := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", FileName: "apple", ID: "apple"}}); err == nil {
			t.Error("fetch returned nil although the answer never arrived")
		}
		if duration := time.Since(started); duration != 90*time.Second {
			t.Errorf("giving up took %v, want 90 s", duration)
		}
	})
}

// A backup that asks and then never reads the answer must not occupy the server for ever.
func TestBackupThatDoesNotListen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		connection.start(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		config, err := clientTLS(testKey)
		if err != nil {
			t.Fatal(err)
		}
		plain, err := connection.Dial(t.Context(), "", "")
		if err != nil {
			t.Fatal(err)
		}
		defer plain.Close()
		encrypted := tls.Client(plain, config)
		if _, err := fmt.Fprintf(encrypted, "POST %s HTTP/1.1\r\nHost: main.example\r\nContent-Length: 0\r\n\r\n", connectPath); err != nil {
			t.Fatal(err)
		}
		time.Sleep(longestSilence + time.Second)
		if _, err := plain.Write([]byte{0}); !errors.Is(err, io.ErrClosedPipe) {
			t.Errorf("the server still has the connection: %v", err)
		}
	})
}

func TestServeEndsAlthoughNobodyListens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		stop := connection.start(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		config, err := clientTLS(testKey)
		if err != nil {
			t.Fatal(err)
		}
		plain, err := connection.Dial(t.Context(), "", "")
		if err != nil {
			t.Fatal(err)
		}
		defer plain.Close()
		if err := tls.Client(plain, config).HandshakeContext(t.Context()); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if err := stop(); err != nil {
			t.Errorf("the server ended with %v", err)
		}
		if duration := time.Since(started); duration != 0 {
			t.Errorf("ending took %v", duration)
		}
	})
}

// countingConnection counts the bytes in both directions.
type countingConnection struct {
	net.Conn
	moved *atomic.Int64
}

func (c countingConnection) Read(buffer []byte) (int, error) {
	count, err := c.Conn.Read(buffer)
	c.moved.Add(int64(count))
	return count, err
}

func (c countingConnection) Write(content []byte) (int, error) {
	count, err := c.Conn.Write(content)
	c.moved.Add(int64(count))
	return count, err
}

func TestAnswerWithoutItsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		write(t, database, "Fruits", "apple", 1)
		connection, client := connected(t, newServer(t, database))
		var moved atomic.Int64
		connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return countingConnection{Conn: ordinary, moved: &moved} })
		client.http.CloseIdleConnections()
		if _, err := client.list(t.Context(), "Fruits", ""); err != nil {
			t.Fatal(err)
		}
		all := int(moved.Load())
		connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, all-1) })
		client.http.CloseIdleConnections()
		if answer, err := client.list(t.Context(), "Fruits", ""); err == nil {
			t.Errorf("without the last byte, list returned %+v and no error", answer)
		}
	})
}

func TestStrangerPrintsNothing(t *testing.T) {
	var printed bytes.Buffer
	log.SetOutput(&printed)
	defer log.SetOutput(os.Stderr)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	server := newServer(t, openDatabase(t, opendivdb.Config{}))
	go func() { ended <- server.serve(ctx, listener) }()

	plain, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(plain, "GET / HTTP/1.1\r\nHost: stranger\r\n\r\n")
	io.Copy(io.Discard, plain) // Until the server closes the connection.
	plain.Close()
	stranger := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	if response, err := stranger.Post("https://"+listener.Addr().String()+connectPath, "", nil); err == nil {
		response.Body.Close()
		t.Errorf("a stranger got the answer %s", response.Status)
	}
	config, err := clientTLS(testKey)
	if err != nil {
		t.Fatal(err)
	}
	backup := newClient(ctx, listener.Addr().String(), config, new(net.Dialer).DialContext)
	if _, err := backup.connect(t.Context(), opendivdb.Position{}); err != nil {
		t.Errorf("connect over a real port: %v", err)
	}
	cancel()
	if err := <-ended; err != nil {
		t.Errorf("the server ended with %v", err)
	}
	if printed.Len() > 0 {
		t.Errorf("the library printed %s", printed.String())
	}
}

// Every connection is an open file of the main program, so those who never prove that they have the key must not keep them.
func TestSilentStrangers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		server.limits.connections = 3
		connection.start(t, server)
		client := connection.client(t, testKey)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		var strangers []net.Conn
		for range 5 {
			stranger, err := connection.Dial(t.Context(), "", "")
			if err != nil {
				t.Fatal(err)
			}
			defer stranger.Close()
			strangers = append(strangers, stranger)
		}
		countOpen := func() int {
			synctest.Wait()
			open := 0
			for _, stranger := range strangers {
				_ = stranger.SetReadDeadline(time.Now().Add(time.Millisecond)) // This fails if the connection is closed.
				if _, err := stranger.Read(make([]byte, 1)); errors.Is(err, os.ErrDeadlineExceeded) {
					open++
				}
			}
			return open
		}
		if open := countOpen(); open != 2 {
			t.Errorf("%d strangers are connected, want 2", open)
		}
		time.Sleep(longestGreeting)
		if open := countOpen(); open != 0 {
			t.Errorf("after 30 s, %d strangers are still connected", open)
		}
		// Those with the key stay, and new ones get in again.
		if _, err := client.collections(t.Context()); err != nil {
			t.Errorf("the backup lost its connection: %v", err)
		}
		if connection.Dialed() != 6 {
			t.Errorf("there were %d connections, want 6", connection.Dialed())
		}
		if _, err := connection.client(t, testKey).connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Errorf("another backup cannot connect: %v", err)
		}
	})
}

func TestWrongKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		connection.start(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		client := connection.client(t, testKey+"!")
		if _, err := client.connect(t.Context(), opendivdb.Position{}); !errors.Is(err, ErrWrongKey) {
			t.Errorf("connect with another key returned %v, want ErrWrongKey", err)
		}
	})
}

func TestNumbersInAnswersAreExact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		_, client := connected(t, newServer(t, database))
		document := write(t, database, "Fruits", "apple", json.RawMessage(`{"n": 12345678901234567890123}`))
		answer, err := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", FileName: "apple", ID: "apple"}})
		if err != nil || len(answer.Items) != 1 || fingerprint(answer.Items[0].document()) != fingerprint(document) {
			t.Errorf("fetch returned %+v, %v, want %+v", answer, err, document)
		}
	})
}
