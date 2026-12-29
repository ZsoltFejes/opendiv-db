package replication

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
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
		case withoutCollection:
			text += " without collection"
		case unreadable:
			text += " unreadable"
			if item.Problem.Text == "" {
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

// A program that opens the listener itself knows the address before the server runs, also if the system chooses the port.
func TestServeWithListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	backup, err := OpenBackup(opendivdb.Config{Path: t.TempDir()}, listener.Addr().String(), testKey)
	if err != nil {
		t.Fatal(err)
	}
	server := newServer(t, openDatabase(t, opendivdb.Config{}))
	ctx, stop := context.WithCancel(t.Context())
	served, copied := make(chan error, 1), make(chan error, 1)
	go func() { served <- server.Serve(ctx, listener) }()
	copying, stopCopying := context.WithCancel(t.Context())
	go func() { copied <- backup.Run(copying) }()
	waiting, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for err = errNotServing; errors.Is(err, errNotServing); { // The server takes a moment to start.
		err = server.WaitForBackup(waiting)
	}
	if err != nil {
		t.Errorf("the backup did not reach the server: %v", err)
	}
	stop()
	stopCopying()
	if err := errors.Join(<-served, <-copied); err != nil {
		t.Error(err)
	}
	if err := listener.Close(); !errors.Is(err, net.ErrClosed) {
		t.Errorf("closing the listener again returned %v, want ErrClosed", err)
	}
}

func TestNewServerRefuses(t *testing.T) {
	if _, err := NewServer(openDatabase(t, opendivdb.Config{}), "too short"); err == nil {
		t.Error("a short key was accepted")
	}
	if _, err := NewServer(openReplica(t, opendivdb.Config{}).Database(), testKey); !errors.Is(err, opendivdb.ErrReplica) {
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
			wanted = append(wanted, wantedDocument{Collection: "Fruits", ID: id})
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
		var ids []string
		for number := range 25 {
			ids = append(ids, fmt.Sprintf("%02d", number))
			write(t, database, "Fruits", ids[number], number)
		}
		damage(t, folder, "Fruits", "07")
		slices.SortFunc(ids, func(one, other string) int {
			return cmp.Compare(opendivdb.PlaceOf(one).Hash, opendivdb.PlaceOf(other).Hash)
		})
		after, listed, damaged := opendivdb.Place{}, 0, 0
		for part, want := range []struct {
			count int
			end   bool
		}{{10, false}, {10, false}, {5, true}} {
			answer, err := client.list(t.Context(), "Fruits", after)
			through := opendivdb.PlaceOf(ids[listed+want.count-1])
			if err != nil || answer.After != after || answer.Through != through || answer.End != want.end || answer.Problem != "" ||
				answer.Count != want.count || len(answer.Entries)+len(answer.Damage) != want.count {
				t.Fatalf("part %d is %+v, %v, want it to end at %v", part, answer, err, through)
			}
			for _, damage := range answer.Damage {
				if damage.ID != "07" || !damage.IsDamage || damage.Text == "" {
					t.Errorf("the damaged document is listed as %+v", damage)
				}
				damaged++
			}
			var wantEntries []listEntry
			for _, id := range ids[listed:][:want.count] {
				if id == "07" {
					continue
				}
				document, err := database.Collection("Fruits").Document(id)
				if err != nil {
					t.Fatal(err)
				}
				wantEntries = append(wantEntries, listEntry{ID: id, Fingerprint: fingerprint(document)})
			}
			if !slices.Equal(answer.Entries, wantEntries) {
				t.Errorf("part %d has %+v, want %+v", part, answer.Entries, wantEntries)
			}
			after, listed = answer.Through, listed+want.count
		}
		if damaged != 1 {
			t.Errorf("%d documents are listed as damaged, want 1", damaged)
		}
		if answer, err := client.list(t.Context(), "Vegetables", opendivdb.Place{}); err != nil || !answer.IsGone || answer.End || answer.Count != 0 {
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
		first, firstErr := client.list(t.Context(), "Fruits", opendivdb.Place{})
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
		fetched, err := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", ID: "apple"}})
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
		_, listErr := client.list(t.Context(), "Fruits", opendivdb.Place{})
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
		_, listErr := client.list(t.Context(), "Fruits", opendivdb.Place{})
		_, emptyListErr := client.list(t.Context(), "Herbs", opendivdb.Place{})
		_, fetchErr := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", ID: "apple"}})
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
		write(t, database, "Secret", "apple", 1)
		if err := errors.Join(database.Close(), os.Chmod(filepath.Join(folder, "Secret"), 0)); err != nil {
			t.Fatal(err)
		}
		database = openDatabase(t, opendivdb.Config{Path: folder})
		_, client := connected(t, newServer(t, database))
		write(t, database, "Fruits", "apple", 1)
		write(t, database, "Fruits", "damaged", 1)
		damage(t, folder, "Fruits", "damaged")
		defer os.Chmod(filepath.Join(folder, "Secret"), 0o755)
		if _, err := os.ReadDir(filepath.Join(folder, "Secret")); err == nil {
			t.Skip("this user can read everything")
		}
		var wanted []wantedDocument
		for _, name := range [][2]string{
			{"Fruits", "apple"}, {"Fruits", "nothing"}, {"Fruits", "Apple"}, {"Fruits", "damaged"}, {"fruits", "apple"}, {"Herbs", "mint"}, {"Secret", "apple"},
		} {
			wanted = append(wanted, wantedDocument{Collection: name[0], ID: name[1]})
		}
		answer, err := client.fetch(t.Context(), wanted)
		if err != nil {
			t.Fatal(err)
		}
		expectItems(t, answer.Items, "Fruits/apple=1", "Fruits/nothing deleted", "Fruits/Apple deleted", "Fruits/damaged unreadable",
			"fruits/apple without collection", "Herbs/mint without collection", "Secret/apple unreadable")

		collections, err := client.collections(t.Context())
		if err != nil || !slices.Equal(collections.Names, []string{"Fruits", "Secret"}) {
			t.Errorf("the collections are %+v, %v", collections, err)
		}
		if list, err := client.list(t.Context(), "Secret", opendivdb.Place{}); err != nil || list.Problem == "" {
			t.Errorf("a collection that cannot be read is listed as %+v, %v", list, err)
		}
		if list, err := client.list(t.Context(), "fruits", opendivdb.Place{}); err != nil || list.Count != 0 || !list.IsGone || list.End || list.Problem != "" {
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
		expectCurrent(t, session, "pear", "Fruits/pear deleted")
		if err := os.RemoveAll(volume); err != nil {
			t.Fatal(err)
		}
		expectCurrent(t, session, "apple", "Fruits/apple=1") // The files stay open.
		expectCurrent(t, session, "pear", "Fruits/pear unreadable")
	})
}

func expectCurrent(t testing.TB, session *session, id, want string) {
	t.Helper()
	current, err := session.currentItem(opendivdb.DocumentName{Collection: "Fruits", ID: id})
	if err != nil {
		t.Fatal(err)
	}
	expectItems(t, []item{current}, want)
}

func TestUnknownSessionAndVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, client := connected(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		if _, err := ask[connectAnswer](t.Context(), client, "/opendivdb/1/connect", connectRequest{}, longestConnectAnswer); !errors.Is(err, ErrIncompatible) {
			t.Errorf("another version returned %v, want ErrIncompatible", err)
		}
		if _, err := ask[connectAnswer](t.Context(), client, connectPath, "not this message", longestConnectAnswer); err == nil || errors.Is(err, ErrIncompatible) {
			t.Errorf("a wrong message returned %v", err)
		}
		client.session = "another"
		_, changesErr := client.changes(t.Context(), 0, false)
		_, collectionsErr := client.collections(t.Context())
		_, listErr := client.list(t.Context(), "Fruits", opendivdb.Place{})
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
		longest := fetchRequest{Session: strings.Repeat("s", 26), Wanted: make([]wantedDocument, mostWanted)}
		for number := range longest.Wanted {
			longest.Wanted[number] = wantedDocument{Collection: strings.Repeat("c", 255), ID: strings.Repeat("i", 1024)}
		}
		var encoded bytes.Buffer
		if err := writeMessage(&encoded, longest); err != nil {
			t.Fatal(err)
		}
		if server.limits.requestBytes != 2<<20 || encoded.Len() > 2<<20 {
			t.Errorf("a request can have %d bytes, and the longest has %d", server.limits.requestBytes, encoded.Len())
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

// Empty entries need few bytes in a message and many in memory.
func TestRequestForManyDocumentsIsRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, client := connected(t, newServer(t, openDatabase(t, opendivdb.Config{})))
		for count, accepted := range map[int]bool{mostWanted: true, mostWanted + 1: false} {
			if _, err := client.fetch(t.Context(), make([]wantedDocument, count)); (err == nil) != accepted {
				t.Errorf("a request for %d documents returned %v", count, err)
			}
		}
	})
}

// Whoever answers has the key, but a wrong answer must not take all the memory.
func TestLongAnswerIsRefused(t *testing.T) {
	encryption, err := serverTLS(testKey)
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("x", 100<<10)
	web := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		answer := any(connectAnswer{Session: long})
		if request.URL.Path == listPath {
			answer = listAnswer{Problem: long}
		}
		_ = writeMessage(writer, answer)
	}))
	web.TLS = encryption
	web.StartTLS()
	defer web.Close()
	config, err := clientTLS(testKey)
	if err != nil {
		t.Fatal(err)
	}
	client := newClient(t.Context(), web.Listener.Addr().String(), config, new(net.Dialer).DialContext)
	defer client.http.CloseIdleConnections()
	if answer, err := client.connect(t.Context(), opendivdb.Position{}); !errors.Is(err, errLongAnswer) {
		t.Errorf("a session with a name of %d bytes returned %v, want errLongAnswer", len(answer.Session), err)
	}
	if answer, err := client.list(t.Context(), "Fruits", opendivdb.Place{}); err != nil || answer.Problem != long {
		t.Errorf("a list with a long text returned %v", err)
	}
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
		if _, err := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", ID: "apple"}}); err == nil {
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
		if _, err := client.list(t.Context(), "Fruits", opendivdb.Place{}); err != nil {
			t.Fatal(err)
		}
		all := int(moved.Load())
		connection.ChangeConnections(func(ordinary net.Conn) net.Conn { return testnetwork.Cut(ordinary, all-1) })
		client.http.CloseIdleConnections()
		if answer, err := client.list(t.Context(), "Fruits", opendivdb.Place{}); err == nil {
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
	go func() { ended <- server.Serve(ctx, listener) }()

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

// countOpen returns how many of the connections the server has not closed.
func countOpen(connections []net.Conn) int {
	synctest.Wait()
	open := 0
	for _, connection := range connections {
		_ = connection.SetReadDeadline(time.Now().Add(time.Millisecond)) // This fails if the connection is closed.
		if _, err := connection.Read(make([]byte, 1)); errors.Is(err, os.ErrDeadlineExceeded) {
			open++
		}
	}
	return open
}

// Every connection is an open file of the main program, so those who never prove that they have the key must not keep them. And
// however many there are, they must not keep out a backup.
func TestSilentStrangers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		server.limits.strangers = 3
		connection.start(t, server)
		client := connection.client(t, testKey)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		var strangers []net.Conn
		connect := func(count int) {
			for range count {
				stranger, err := connection.Dial(t.Context(), "", "")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { stranger.Close() })
				strangers = append(strangers, stranger)
			}
		}
		connect(5)
		if open, latest := countOpen(strangers), countOpen(strangers[2:]); open != 3 || latest != 3 {
			t.Errorf("%d strangers are connected, %d of them the latest three, want 3", open, latest)
		}
		if _, err := connection.client(t, testKey).connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Errorf("a backup cannot connect next to strangers: %v", err)
		}
		connect(1)
		if count, address := server.Refused(); count != 3 || address != "client 4" {
			t.Errorf("Refused returned %d and %q, want the three oldest strangers, of which client 4 came last", count, address)
		}
		time.Sleep(longestGreeting)
		if open := countOpen(strangers); open != 0 {
			t.Errorf("after 30 s, %d strangers are still connected", open)
		}
		if count, _ := server.Refused(); count != 6 {
			t.Errorf("Refused returned %d, want 6", count)
		}
		if _, err := client.collections(t.Context()); err != nil {
			t.Errorf("the backup lost its connection: %v", err)
		}
		if connection.Dialed() != 8 {
			t.Errorf("there were %d connections, want 8", connection.Dialed())
		}
	})
}

func TestTooManyBackups(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		server.limits.backups = 2
		connection.start(t, server)
		clients := []*client{connection.client(t, testKey), connection.client(t, testKey)}
		for range 2 {
			for number, client := range clients {
				if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
					t.Fatalf("backup %d: %v", number, err)
				}
			}
			if _, err := connection.client(t, testKey).connect(t.Context(), opendivdb.Position{}); err == nil {
				t.Error("one backup more could connect")
			}
		}
		if count, address := server.Refused(); count != 2 || address != "client 4" {
			t.Errorf("Refused returned %d and %q, want 2 and client 4", count, address)
		}
		clients[0].http.CloseIdleConnections()
		synctest.Wait()
		if _, err := connection.client(t, testKey).connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Errorf("after one has left, another cannot connect: %v", err)
		}
	})
}

func TestRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		connection := &network{}
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		stop := connection.start(t, server)
		expect := func(when string, want int64, wantAddress string) {
			t.Helper()
			synctest.Wait()
			if count, address := server.Refused(); count != want || address != wantAddress {
				t.Errorf("%s: Refused returned %d and %q, want %d and %q", when, count, address, want, wantAddress)
			}
		}
		dial := func() net.Conn {
			t.Helper()
			dialed, err := connection.Dial(t.Context(), "", "")
			if err != nil {
				t.Fatal(err)
			}
			return dialed
		}
		if _, err := connection.client(t, testKey).connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		expect("a backup", 0, "")
		dial().Close()
		expect("somebody who only looks whether the port is open", 0, "")
		if _, err := connection.client(t, testKey+"!").connect(t.Context(), opendivdb.Position{}); !errors.Is(err, ErrWrongKey) {
			t.Fatalf("connect with another key returned %v", err)
		}
		expect("another key", 1, "client 3")
		plain := dial()
		fmt.Fprint(plain, "GET / HTTP/1.1\r\n\r\n")
		plain.Close()
		expect("without encryption", 2, "client 4")
		dial()
		if err := stop(); err != nil {
			t.Error(err)
		}
		expect("connected when the server ends", 2, "client 4")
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

// Whoever has the key can answer, but must not send the backup to somebody else, least of all without encryption.
func TestRedirectIsNotFollowed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		config, err := serverTLS(testKey)
		if err != nil {
			t.Fatal(err)
		}
		for _, target := range []string{"http://elsewhere.example" + connectPath, "https://elsewhere.example" + connectPath, "/elsewhere"} {
			connection := &network{}
			var requests atomic.Int64
			web := &http.Server{Handler: http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requests.Add(1)
				http.Redirect(writer, request, target, http.StatusTemporaryRedirect)
			})}
			listener := tls.NewListener(connection.Listen(), config)
			ended := make(chan error, 1)
			go func() { ended <- web.Serve(listener) }()
			_, err := connection.client(t, testKey).connect(t.Context(), opendivdb.Position{})
			if err == nil || !strings.Contains(err.Error(), "307") {
				t.Errorf("%s: connect returned %v, want the status of the answer", target, err)
			}
			if requests.Load() != 1 || connection.Dialed() != 1 {
				t.Errorf("%s: there were %d requests on %d connections, want one", target, requests.Load(), connection.Dialed())
			}
			web.Close()
			<-ended
		}
	})
}

func TestNumbersInAnswersAreExact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		_, client := connected(t, newServer(t, database))
		document := write(t, database, "Fruits", "apple", json.RawMessage(`{"n": 12345678901234567890123}`))
		answer, err := client.fetch(t.Context(), []wantedDocument{{Collection: "Fruits", ID: "apple"}})
		if err != nil || len(answer.Items) != 1 || fingerprint(answer.Items[0].document()) != fingerprint(document) {
			t.Errorf("fetch returned %+v, %v, want %+v", answer, err, document)
		}
	})
}

// waitForBackup starts to wait and returns the channel that gets the error of WaitForBackup.
func waitForBackup(ctx context.Context, server *Server) <-chan error {
	ended := make(chan error, 1)
	go func() { ended <- server.WaitForBackup(ctx) }()
	return ended
}

func expectStillWaiting(t testing.TB, ended <-chan error, when string) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-ended:
		t.Fatalf("WaitForBackup returned %v %s", err, when)
	default:
	}
}

func expectWaited(t testing.TB, ended <-chan error, when string) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("WaitForBackup returned %v %s", err, when)
		}
	default:
		t.Errorf("WaitForBackup still waits %s", when)
	}
}

func slowly(bytesPerSecond int) func(net.Conn) net.Conn {
	return func(fast net.Conn) net.Conn { return testnetwork.Slow(fast, bytesPerSecond) }
}

func TestWaitForBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.connection.ChangeConnections(slowly(20_000))
		both.start(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Fatalf("without documents, WaitForBackup returned %v", err)
		}
		for number := range 1000 {
			write(t, both.database, "Fruits", fmt.Sprint(number), number)
		}
		started := time.Now()
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Fatalf("WaitForBackup returned %v", err)
		}
		expectEqualCopies(t, both.database, both.backup)
		if time.Since(started) < 3*time.Second {
			t.Errorf("the slow connection had everything after %v", time.Since(started))
		}
		started = time.Now()
		remove(t, both.database, "Fruits", "1")
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Fatalf("after deleting, WaitForBackup returned %v", err)
		}
		expectEqualCopies(t, both.database, both.backup)
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Fatalf("without a change since, WaitForBackup returned %v", err)
		}
		// The next request, and not a pause of some length, has to end the waiting.
		if duration := time.Since(started); duration > 10*time.Second {
			t.Errorf("a single change took %v", duration)
		}
	})
}

// A backup that still compares asks for the latest changes although it does not have all documents from before.
func TestWaitForBackupThatStillCompares(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.fill(t, 500)
		both.connection.ChangeConnections(slowly(5000))
		stopServer, _ := both.start(t)
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Fatalf("during the first copy, WaitForBackup returned %v", err)
		}
		expectEqualCopies(t, both.database, both.backup)

		if err := stopServer(); err != nil {
			t.Fatal(err)
		}
		for number := range 200 {
			write(t, both.database, "Fruits", fmt.Sprint(number), "written while the server did not run")
		}
		both.connection.start(t, both.server)
		synctest.Wait()
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Fatalf("after the server started again, WaitForBackup returned %v", err)
		}
		expectEqualCopies(t, both.database, both.backup)
	})
}

// A comparison that a complete backup repeats from time to time does not make anything missing.
func TestWaitForBackupThatComparesAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		_, client := connected(t, server)
		askAfter(t, client, 0, true, true)
		if _, err := client.collections(t.Context()); err != nil {
			t.Fatal(err)
		}
		write(t, database, "Fruits", "apple", 1)
		ended := waitForBackup(t.Context(), server)
		expectStillWaiting(t, ended, "before the backup had the change")
		askAfter(t, client, 0, false, true)
		expectStillWaiting(t, ended, "before the backup said that it stored the change")
		askAfter(t, client, 1, false, true)
		expectWaited(t, ended, "after the backup said that it stored the change")
	})
}

func TestWaitWithoutBackup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		expectError := func(when, want string, wantDuration time.Duration, wait func(ctx context.Context) error) {
			t.Helper()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			started := time.Now()
			err := wait(ctx)
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s, WaitForBackup returned %v, want %q", when, err, want)
			}
			if wantDuration > 0 && !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s, WaitForBackup returned %v, want DeadlineExceeded", when, err)
			}
			if duration := time.Since(started); duration != wantDuration {
				t.Errorf("%s, WaitForBackup took %v, want %v", when, duration, wantDuration)
			}
		}
		expectError("before the start", "the server does not run", 0, server.WaitForBackup)
		connection := &network{}
		stop := connection.start(t, server)
		synctest.Wait()
		expectError("without a backup", "no backup is connected", time.Minute, server.WaitForBackup)
		write(t, database, "Fruits", "apple", 1)

		client := connection.client(t, testKey)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		askAfter(t, client, 1, false, true)
		expectError("with a backup that compares", "no connected backup is known to have compared all documents", time.Minute, server.WaitForBackup)
		askAfter(t, client, 0, true, true)
		expectError("with a backup that has not all", "no connected backup has confirmed the latest changes", time.Minute, server.WaitForBackup)

		expectError("when the backup leaves", "no backup is connected", time.Minute, func(ctx context.Context) error {
			ended := waitForBackup(ctx, server)
			expectStillWaiting(t, ended, "before the backup left")
			client.http.CloseIdleConnections()
			return <-ended
		})
		expectError("while the server ends", "the server ended", 0, func(ctx context.Context) error {
			ended := waitForBackup(ctx, server)
			expectStillWaiting(t, ended, "before the server ended")
			if err := stop(); err != nil {
				t.Error(err)
			}
			return <-ended
		})
		expectError("after the end", "the server does not run", 0, server.WaitForBackup)
	})
}

// askAfter asks for changes like a backup that has stored everything up to a number.
func askAfter(t testing.TB, client *client, after uint64, wait, wantKnown bool) changesAnswer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	answer, err := client.changes(ctx, after, wait)
	if err != nil || answer.Known != wantKnown {
		t.Fatalf("changes after %d returned %+v, %v, want known %t", after, answer, err, wantKnown)
	}
	return answer
}

func TestNumbersThatDoNotCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server, connection := newServer(t, database), &network{}
		stop := connection.start(t, server)
		client := connection.client(t, testKey)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		write(t, database, "Fruits", "apple", 1)
		synctest.Wait()
		askAfter(t, client, 1, true, true)
		if err := stop(); err != nil {
			t.Fatal(err)
		}

		connection.start(t, server)
		synctest.Wait()
		write(t, database, "Fruits", "apple", 2)
		ended := waitForBackup(t.Context(), server)
		if _, err := client.changes(t.Context(), 1, true); !errors.Is(err, errUnknownSession) {
			t.Errorf("a number of the earlier session returned %v, want errUnknownSession", err)
		}
		expectStillWaiting(t, ended, "after a number of an earlier session")
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		askAfter(t, client, 0, true, true)
		askAfter(t, client, 2, true, false)
		expectStillWaiting(t, ended, "after a number that does not exist yet")
	})
}

// A backup that missed changes goes on with the latest number at once, but compares only a minute later. Until then, it asks
// like one that has everything, also after connecting again.
func TestWaitForBackupThatMissedChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		server.limits.rememberedChanges = 2
		connection, first := connected(t, server)
		other := connection.client(t, testKey)
		if _, err := other.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		askAfter(t, first, 0, true, true)
		for number := range 4 {
			write(t, database, "Fruits", fmt.Sprint(number), number)
		}
		ended := waitForBackup(t.Context(), server)
		synctest.Wait()
		askAfter(t, first, 0, true, false)
		askAfter(t, first, 4, false, true)
		askAfter(t, first, 4, true, true)
		expectStillWaiting(t, ended, "before the backup compared")
		again := connection.client(t, testKey)
		if _, err := again.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		askAfter(t, again, 4, false, true)
		askAfter(t, again, 4, true, true)
		expectStillWaiting(t, ended, "before the backup compared, after connecting again")
		// The comparison of another backup says nothing about this one.
		if _, err := other.collections(t.Context()); err != nil {
			t.Fatal(err)
		}
		askAfter(t, again, 4, true, true)
		expectStillWaiting(t, ended, "after another backup began to compare")
		if _, err := again.collections(t.Context()); err != nil {
			t.Fatal(err)
		}
		askAfter(t, again, 4, false, true)
		expectStillWaiting(t, ended, "while the backup compared")
		askAfter(t, again, 4, true, true)
		expectWaited(t, ended, "after the backup compared")
	})
}

// The same if the number is forgotten while the request of the backup waits, because many changes arrive at once.
func TestWaitForBackupThatMissedChangesWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		server := newServer(t, openDatabase(t, opendivdb.Config{}))
		server.limits.rememberedChanges = 2
		_, client := connected(t, server)
		time.AfterFunc(time.Second, func() { server.current.Load().changeLog.add(fruits("apple", "cherry", "pear", "plum")) })
		askAfter(t, client, 0, true, false)
		ended := waitForBackup(t.Context(), server)
		askAfter(t, client, 4, true, true)
		expectStillWaiting(t, ended, "before the backup compared")
	})
}

// A real backup that missed changes.
func TestWaitForBackupAfterForgottenNumber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.rememberedChanges = 10
		both.start(t)
		both.expectEqual(t)
		both.connection.Interrupt()
		for number := range 20 {
			write(t, both.database, "Fruits", fmt.Sprint(number), number)
		}
		if err := both.server.WaitForBackup(t.Context()); err != nil {
			t.Fatal(err)
		}
		expectEqualCopies(t, both.database, both.backup)
	})
}

// A document that changes again while the backup is on its way must not be passed by.
func TestWaitForDocumentThatChangesAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		server.limits.answerDocuments = 1
		_, client := connected(t, server)
		for _, id := range []string{"apple", "pear", "plum"} {
			write(t, database, "Fruits", id, "before")
			synctest.Wait() // Changes that are noticed together have no order.
		}
		ended := waitForBackup(t.Context(), server)
		synctest.Wait()
		write(t, database, "Fruits", "apple", "again")
		remove(t, database, "Fruits", "pear")
		synctest.Wait()
		var items []item
		for number := range uint64(3) {
			items = append(items, askAfter(t, client, number, true, true).Items...)
			expectStillWaiting(t, ended, "before the backup stored everything")
		}
		askAfter(t, client, 3, true, true)
		expectWaited(t, ended, "after the backup stored everything")
		expectItems(t, items, `Fruits/apple="again"`, "Fruits/pear deleted", `Fruits/plum="before"`)
	})
}

func TestWaitWhileWritesGoOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.server.limits.answerDocuments = 10
		both.connection.ChangeConnections(slowly(2000))
		both.start(t)
		for number := range 100 {
			write(t, both.database, "Fruits", fmt.Sprint(number), "before")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		ended := waitForBackup(ctx, both.server)
		for number := 0; ; number++ {
			select {
			case err := <-ended:
				if err != nil {
					t.Errorf("WaitForBackup returned %v", err)
				}
				copied := contentsOf(t, both.backup.Database())
				for number := range 100 {
					if copied[fmt.Sprint("Fruits/", number)] == "" {
						t.Errorf("the backup does not have document %d", number)
					}
				}
				if len(copied) == number+100 {
					t.Error("the backup was not behind")
				}
				return
			case <-time.After(100 * time.Millisecond):
				write(t, both.database, "Fruits", fmt.Sprint(number%100), "again")
				write(t, both.database, "Herbs", fmt.Sprint(number), "later")
			}
		}
	})
}

// A backup that is gone may never come back, so what it has stored does not count.
func TestWaitForBackupThatLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		_, stopBackup := both.start(t)
		write(t, both.database, "Fruits", "apple", 1)
		synctest.Wait()
		expectWaited(t, waitForBackup(t.Context(), both.server), "while the backup is connected")
		if err := stopBackup(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		limited, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := both.server.WaitForBackup(limited); err == nil || !strings.Contains(err.Error(), "no backup is connected") {
			t.Errorf("after the backup left, WaitForBackup returned %v", err)
		}
		ended := waitForBackup(t.Context(), both.server)
		expectStillWaiting(t, ended, "after the backup left")
		run(t, both.backup)
		expectWaited(t, ended, "after the backup came back")
	})
}

// The program of the backup still runs, so it does not have to compare again.
func TestWaitForBackupThatConnectsAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.start(t)
		both.connection.Interrupt()
		synctest.Wait()
		write(t, both.database, "Fruits", "apple", 1)
		ended := waitForBackup(t.Context(), both.server)
		expectStillWaiting(t, ended, "while the connection is broken")
		time.Sleep(shortestPause)
		expectWaited(t, ended, "after the backup connected again")
		expectEqualCopies(t, both.database, both.backup)
	})
}

// The new backup may be the only one that is left.
func TestWaitForBackupThatReplacesAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.fill(t, 500)
		_, stopBackup := both.start(t)
		both.expectEqual(t)
		if err := stopBackup(); err != nil {
			t.Fatal(err)
		}
		both.connection.ChangeConnections(slowly(5000))
		both.backup = both.connection.backup(t, opendivdb.Config{}, testKey)
		run(t, both.backup)
		time.Sleep(10 * time.Second)
		limited, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := both.server.WaitForBackup(limited); err == nil || !strings.Contains(err.Error(), "no connected backup is known to have compared all documents") {
			t.Errorf("during the first copy, WaitForBackup returned %v", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		if err := both.server.WaitForBackup(ctx); err != nil {
			t.Errorf("WaitForBackup returned %v", err)
		}
		expectEqualCopies(t, both.database, both.backup)
	})
}

// If the network is cut without a sign, the server notices only after a while that a backup is gone.
func TestWaitForBackupThatIsSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server, connection := newServer(t, database), &network{}
		var silent *testnetwork.SilentConnection
		connection.ChangeConnections(func(ordinary net.Conn) net.Conn {
			silent = testnetwork.CanBeSilent(ordinary)
			return silent
		})
		connection.start(t, server)
		client := connection.client(t, testKey)
		if _, err := client.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		askAfter(t, client, 0, true, true)
		silent.Silence()
		time.Sleep(longestSilence + time.Second)
		expectStillWaiting(t, waitForBackup(t.Context(), server), "for a backup that is silent")
	})
}

// One backup has compared everything and the other one has the latest changes, but none has both.
func TestTwoIncompleteBackupsAreNotEnough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		database := openDatabase(t, opendivdb.Config{})
		server := newServer(t, database)
		connection, behind := connected(t, server)
		askAfter(t, behind, 0, true, true)
		write(t, database, "Fruits", "apple", 1)
		comparing := connection.client(t, testKey)
		if _, err := comparing.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		ended := waitForBackup(t.Context(), server)
		synctest.Wait()
		askAfter(t, comparing, 1, false, true)
		expectStillWaiting(t, ended, "although no backup has everything")
		askAfter(t, behind, 1, true, true)
		expectWaited(t, ended, "after one backup has everything")
	})
}

func TestOneOfSeveralBackupsIsEnough(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		both := newPair(t)
		both.start(t)
		behind := both.connection.client(t, testKey)
		if _, err := behind.connect(t.Context(), opendivdb.Position{}); err != nil {
			t.Fatal(err)
		}
		askAfter(t, behind, 0, true, true)
		write(t, both.database, "Fruits", "apple", 1)
		ended := waitForBackup(t.Context(), both.server)
		expectWaited(t, ended, "although one backup has everything")
		expectEqualCopies(t, both.database, both.backup)
	})
}
