package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

func TestServe(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	serving := main.serve()
	serving.waitFor("starting the database", "version="+testVersion)
	serving.waitFor("clients need this file", filepath.Join(main.folder, "certificate", certificateFileName))
	database := main.connect(serving)
	if _, err := database.Collection("Fruits").Write(t.Context(), "apple", testContent); err != nil {
		t.Fatal(err)
	}
	subscription, err := database.Collection("Fruits").Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if documents, err := subscription.Next(t.Context()); err != nil || len(documents) != 1 {
		t.Errorf("the subscription returned %d documents, %v, want one", len(documents), err)
	}
	serving.stop()
	serving.waitFor("stopping", "terminated")
	serving.expectNone("cut off") // A subscription ends at once, and nothing else was open.

	main.expectApple()

	again := main.serve()
	if _, err := main.connect(again).Collection("Fruits").Document(t.Context(), "apple"); err != nil {
		t.Errorf("after starting again: %v", err)
	}
	again.send(os.Interrupt)
	again.expectEnd(0)
	again.waitFor("stopping", "interrupt")
}

// use calls do with the database of the system, while no program uses the folder.
func (s *system) use(do func(database *opendivdb.Database)) {
	s.Helper()
	database, err := opendivdb.Open(opendivdb.Config{Path: s.data(), EncryptionKey: testKey})
	if err != nil {
		s.Fatal(err)
	}
	do(database)
	if err := database.Close(); err != nil {
		s.Fatal(err)
	}
}

// writeDirectly writes a document while no program uses the folder.
func (s *system) writeDirectly(collection, id string) {
	s.Helper()
	s.use(func(database *opendivdb.Database) {
		if _, err := database.Collection(collection).Write(id, testContent); err != nil {
			s.Fatal(err)
		}
	})
}

// expectApple checks the document that several tests write.
func (s *system) expectApple() {
	s.Helper()
	s.use(func(database *opendivdb.Database) {
		document, err := database.Collection("Fruits").Document("apple")
		if err != nil || string(document.Data) != `"`+testContent+`"` {
			s.Errorf("the folder has %s, %v", document.Data, err)
		}
	})
}

// saveSlowly starts to save a document and returns when the server has begun to read its value, which only ends when rest is
// written and closed.
func saveSlowly(t testing.TB, dial func(ctx context.Context, network, address string) (net.Conn, error), address, id string) (rest *io.PipeWriter, answered <-chan error) {
	t.Helper()
	reader, writer := io.Pipe()
	asked := make(chan struct{})
	body := &startedReader{Reader: reader, started: func() { close(asked) }}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, "https://"+address+"/v1/document?"+url.Values{"collection": {"Fruits"}, "id": {id}}.Encode(), body)
	if err != nil {
		t.Fatal(err)
	}
	request.SetBasicAuth("", testPassword)
	// The body is sent when the server asks for it.
	request.Header.Set("Expect", "100-continue")
	transport := &http.Transport{
		DialContext:           dial,
		TLSClientConfig:       &tls.Config{InsecureSkipVerify: true},
		ExpectContinueTimeout: time.Hour,
	}
	t.Cleanup(transport.CloseIdleConnections)
	t.Cleanup(func() { writer.Close() })
	answers := make(chan error, 1)
	go func() {
		response, err := transport.RoundTrip(request)
		if err == nil {
			response.Body.Close()
			if response.StatusCode != http.StatusOK {
				err = errors.New(response.Status)
			}
		}
		answers <- err
	}()
	select {
	case <-asked:
	case err := <-answers:
		t.Fatalf("saving ended early with %v", err)
	}
	return writer, answers
}

// startedReader calls started before it is read for the first time.
type startedReader struct {
	io.Reader
	started func()
}

func (r *startedReader) Read(buffer []byte) (int, error) {
	if r.started != nil {
		r.started()
		r.started = nil
	}
	return r.Reader.Read(buffer)
}

func TestRequestInProgressIsCompleted(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	serving := main.serve()
	rest, answered := saveSlowly(t, new(net.Dialer).DialContext, serving.address("clients can connect"), "apple")
	serving.send(syscall.SIGTERM)
	serving.waitFor("stopping")
	if _, err := io.WriteString(rest, `"`+testContent+`"`); err != nil {
		t.Fatal(err)
	}
	rest.Close()
	if err := <-answered; err != nil {
		t.Errorf("the request in progress returned %v", err)
	}
	serving.expectEnd(0)
	serving.expectNone("cut off")
	main.expectApple()
}

func TestSecondSignal(t *testing.T) {
	t.Parallel()
	for _, signals := range [][2]os.Signal{{syscall.SIGTERM, syscall.SIGTERM}, {os.Interrupt, syscall.SIGTERM}, {syscall.SIGTERM, os.Interrupt}} {
		serving := newSystem(t, testSettings).serve()
		saveSlowly(t, new(net.Dialer).DialContext, serving.address("clients can connect"), "apple")
		serving.send(signals[0])
		serving.waitFor("stopping")
		serving.send(signals[1])
		serving.expectEnd(1)
		serving.expectNone("cut off") // This line would mean that the program waited for the request.
	}
}

// The signal can come at any moment after the program has begun to listen for signals, which is before the first line.
func TestSignalWhileStarting(t *testing.T) {
	t.Parallel()
	// Looking up a name fails after the signal, which must not count as an error.
	main := newSystem(t, strings.ReplaceAll(testSettings, "127.0.0.1", "localhost"))
	main.serve().stop()
	for range 10 {
		starting := main.start("serve")
		starting.waitFor("starting the")
		starting.stop()
	}
}

func TestOccupiedPort(t *testing.T) {
	t.Parallel()
	serving := newSystem(t, strings.Replace(testSettings, "127.0.0.1:0", occupy(t), 1)).start("serve")
	serving.expectEnd(1)
	serving.waitFor("opendivdb: address", "address already in use")
	serving.expectNone("can connect")
}

// The error names the setting and never the value, whoever finds out that a secret is too short.
func TestServeWithWrongSecret(t *testing.T) {
	t.Parallel()
	const tooShort = "hunter2"
	main := newSystem(t, testSettings)
	serving := main.startWith("serve", "OPENDIVDB_PASSWORD="+tooShort)
	serving.expectEnd(1)
	serving.waitFor("opendivdb: ", "password_file", "OPENDIVDB_PASSWORD", "7 characters")
	serving.expectNone(tooShort)
	serving.expectNone("can connect")

	serving = main.serve()
	if _, err := main.connect(serving).Collection("Fruits").Write(t.Context(), "apple", testContent); err != nil {
		t.Fatal(err)
	}
	serving.expectNone("wrong")
	if err := serving.process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-serving.ended
	serving = main.startWith("serve", "OPENDIVDB_ENCRYPTION_KEY=another key, also for documents")
	serving.expectEnd(1)
	serving.waitFor("opendivdb: ", "database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "OPENDIVDB_SALT", opendivdb.ErrWrongKey.Error())
}

// startWith replaces a variable of the environment.
func (s *system) startWith(command, variable string) *program {
	s.Helper()
	printed := &output{news: make(chan struct{})}
	return startWith(s.T, printed, func(started *exec.Cmd) {
		started.Stdout, started.Stderr = printed, printed
		started.Env = append(started.Env, variable)
	}, command, "--config", s.file)
}

// Somebody can end the program that reads the log, for example with Ctrl+C in "opendivdb serve 2>&1 | tee log". The database must
// go on, and stop in the right order.
func TestNobodyReadsTheLog(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	printed := &output{news: make(chan struct{})}
	serving := startWith(t, printed, func(command *exec.Cmd) { command.Stderr = writer }, "serve", "--config", main.file)
	writer.Close()
	copied := make(chan struct{})
	go func() {
		defer close(copied)
		_, _ = io.Copy(printed, reader)
	}()
	address := serving.address("clients can connect")
	reader.Close()
	<-copied
	rest, answered := saveSlowly(t, new(net.Dialer).DialContext, address, "apple")
	serving.send(syscall.SIGTERM)
	// Nothing says when the program has received the signal. If it dies from it, the request fails, whenever that happens.
	if _, err := io.WriteString(rest, `"`+testContent+`"`); err != nil {
		t.Fatal(err)
	}
	rest.Close()
	if err := <-answered; err != nil {
		t.Errorf("the request in progress returned %v", err)
	}
	serving.expectEnd(0)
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

// Every change that a client got confirmed must be there after the next start, although clients write until the last moment.
func TestConfirmedChangesSurviveStop(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	serving := main.serve()
	database := main.connect(serving)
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
	writing.Wait()

	documents := main.connect(main.serve())
	found := make(map[string]string)
	for number := range 3 {
		all, err := documents.Collection(fmt.Sprintf("Writer %d", number)).Documents(t.Context())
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
			if !slices.Contains(values, value) {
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
	t.Logf("%d documents were confirmed", confirmed)
}

// memoryService is what serve runs, connected in memory, in a bubble.
type memoryService struct {
	testing.TB
	service
	network testnetwork.Network
	log     *output
}

func newMemoryService(t testing.TB) *memoryService {
	t.Helper()
	created := &memoryService{TB: t, log: &output{news: make(chan struct{})}}
	created.network.SendBuffer = 64 << 10
	database, err := opendivdb.Open(opendivdb.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	certificate, _ := testnetwork.Certificate(t, "db.example")
	created.database.Closer = database
	t.Cleanup(func() { database.Close() }) // Usually it is closed already.
	created.service.log = slog.New(slog.NewTextHandler(created.log, nil))
	created.clients, err = server.New(database, server.Config{Password: testPassword, Certificate: certificate, Log: created.service.log})
	if err != nil {
		t.Fatal(err)
	}
	created.clientListener = created.network.Listen()
	return created
}

// run serves until end is called, and returns how long the end took.
func (m *memoryService) run(end func(cancel context.CancelCauseFunc)) (took time.Duration, err error) {
	m.Helper()
	ctx, cancel := context.WithCancelCause(m.Context())
	defer cancel(nil)
	ended := make(chan error, 1)
	go func() { ended <- m.serve(ctx) }()
	synctest.Wait()
	end(cancel)
	started := time.Now()
	err = <-ended
	return time.Since(started), err
}

func (m *memoryService) expect(texts ...string) {
	m.Helper()
	if len(m.log.lines(texts...)) == 0 {
		m.Errorf("no line has %q. The log is:\n%s", texts, m.log)
	}
}

var errTestSignal = fmt.Errorf("%w: from the test", errSignal)

func sendSignal(cancel context.CancelCauseFunc) { cancel(errTestSignal) }

func TestTimeForStopping(t *testing.T) {
	t.Run("nothing to do", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryService(t)
			if took, err := running.run(sendSignal); took != 0 || err != nil {
				t.Errorf("stopping took %v and returned %v", took, err)
			}
			running.expect("level=INFO", "stopping", errTestSignal.Error())
		})
	})
	// The database gets what the request leaves of the time.
	t.Run("request that does not end, and a database that needs a while", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryService(t)
			isClosed := false
			defer time.Sleep(time.Hour) // The bubble must not end before the database is closed.
			// The server needs up to 5.5 seconds of stoppingTime to cut off a request that hangs.
			running.database.Closer = closer(func() error { time.Sleep(3 * time.Second); isClosed = true; return nil })
			took, err := running.run(func(cancel context.CancelCauseFunc) {
				saveSlowly(t, running.network.Dial, "db.example:7500", "apple")
				sendSignal(cancel)
			})
			if !isClosed || took > stoppingTime || err != nil {
				t.Errorf("stopping took %v and returned %v, closed %t", took, err, isClosed)
			}
			running.expect("cut off requests")
			if found := running.log.lines("takes too long, so"); len(found) > 0 {
				t.Errorf("the log says %q", found)
			}
		})
	})
	// Only a disk that does not answer can keep the server from ending. Here, it is the listener.
	t.Run("server that does not end", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryService(t)
			running.clientListener = &hangingListener{Listener: running.clientListener, open: make(chan struct{}, 1)}
			defer time.Sleep(time.Hour) // The bubble must not end before it.
			var isClosed atomic.Bool
			running.database.Closer = closer(func() error { isClosed.Store(true); return nil })
			took, err := running.run(sendSignal)
			if took != stoppingTime || err != nil {
				t.Errorf("stopping took %v and returned %v, want %v", took, err, stoppingTime)
			}
			if isClosed.Load() {
				t.Error("the database was closed while the server still used it")
			}
			running.expect("level=WARN", "closing the database takes too long")
		})
	})
	t.Run("database that does not close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryService(t)
			running.database.Closer = closer(func() error { time.Sleep(time.Hour); return nil })
			defer time.Sleep(time.Hour) // The bubble must not end before it.
			took, err := running.run(sendSignal)
			if took != stoppingTime || err != nil {
				t.Errorf("stopping took %v and returned %v, want %v", took, err, stoppingTime)
			}
			running.expect("level=WARN", "closing the database takes too long", "loses nothing that was confirmed", "the next start can take longer")
		})
	})
	t.Run("database that closes slowly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryService(t)
			running.database.Closer = closer(func() error { time.Sleep(8 * time.Second); return nil })
			if took, err := running.run(sendSignal); took != 8*time.Second || err != nil {
				t.Errorf("stopping took %v and returned %v", took, err)
			}
			if found := running.log.lines("takes too long"); len(found) > 0 {
				t.Errorf("the log says %q", found)
			}
		})
	})
}

// hangingListener needs an hour for each call of Close except the first one, which the server makes to accept no more connections.
type hangingListener struct {
	net.Listener
	open chan struct{} // full after the first call
}

func (h *hangingListener) Close() error {
	select {
	case h.open <- struct{}{}:
	default:
		time.Sleep(time.Hour)
	}
	return h.Listener.Close()
}

// closer closes a database in the way of a test.
type closer func() error

func (c closer) Close() error { return c() }

func TestClosingFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newMemoryService(t)
		isServing := true
		running.database.Closer = closer(func() error {
			if _, err := running.network.Dial(t.Context(), "", ""); err != nil {
				isServing = false
			}
			return &fs.PathError{Op: "sync", Path: "/secret/path", Err: syscall.EIO}
		})
		_, err := running.run(sendSignal)
		checkError(t, err, "closing the database", syscall.EIO.Error())
		checkNotShown(t, err, "/secret/path")
		running.expect("level=ERROR", "closing the database failed", syscall.EIO.Error())
		if found := running.log.lines("/secret/path"); len(found) > 0 {
			t.Errorf("the log shows the path: %q", found)
		}
		if isServing {
			t.Error("the database was closed while the server still used it")
		}
	})
}

func TestServerFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newMemoryService(t)
		took, err := running.run(func(context.CancelCauseFunc) { running.clientListener.Close() })
		checkError(t, err, "the server for clients")
		if took != 0 {
			t.Errorf("the end took %v", took)
		}
		running.expect("level=ERROR", "stopping", "the server for clients")
	})
}

func TestServeWithWrongFolder(t *testing.T) {
	t.Parallel()
	isFile := newSystem(t, testSettings)
	writeFile(t, testContent, isFile.data())
	serving := isFile.start("serve")
	serving.expectEnd(1)
	serving.waitFor("opendivdb: ", "database.path", "not a directory")
	serving.expectNone(isFile.data())
}

// Two programs in one folder would overwrite the changes of each other.
func TestFolderInUse(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	serving := main.serve()
	main.write(main.connect(serving), "Fruits", "apple")
	for _, second := range []*program{main.start("serve"), main.start("rebuild-list")} {
		second.expectEnd(1)
		second.waitFor("opendivdb: ", "database.path", "Stop that first", opendivdb.ErrInUse.Error())
		second.expectNone(main.data())
	}
	// The first one goes on.
	main.write(main.connect(serving), "Fruits", "pear")
	serving.stop()
	main.expectApple()
}

// The error of a wrong key can name a collection and where its folder is.
func TestWrongKeyShowsNoPath(t *testing.T) {
	main := newSystem(t, testSettings)
	main.writeDirectly("Fruits", "apple")
	_, err := opendivdb.Open(opendivdb.Config{Path: main.data()})
	if !errors.Is(err, opendivdb.ErrWrongKey) {
		t.Fatalf("Open returned %v, which is not what this test is for", err)
	}
	shown := folderProblem(err)
	if !errors.Is(shown, opendivdb.ErrWrongKey) {
		t.Errorf("the error is not ErrWrongKey any more: %v", shown)
	}
	checkNotShown(t, shown, main.data(), testKey)
}

func TestWrongPasswordOfClient(t *testing.T) {
	t.Parallel()
	main := newSystem(t, testSettings)
	serving := main.serve()
	const wrong = "this is not the password"
	_, err := client.Connect(t.Context(), client.Config{
		Address: serving.address("clients can connect"), Password: wrong, CAFile: filepath.Join(main.folder, "certificate", certificateFileName),
	})
	if !errors.Is(err, client.ErrWrongPassword) {
		t.Errorf("Connect returned %v, want ErrWrongPassword", err)
	}
	serving.stop()
	serving.waitFor("level=WARN", "without the right password")
	serving.expectNone(wrong)
}
