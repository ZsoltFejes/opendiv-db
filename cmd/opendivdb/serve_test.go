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
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

func TestServe(t *testing.T) {
	t.Parallel()
	main := newSystem(t, withoutBackup)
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
	serving.expectNone("backup")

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
	main := newSystem(t, withoutBackup)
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
		serving := newSystem(t, withoutBackup).serve()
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
	first := newSystem(t, strings.ReplaceAll(mainSettings, "127.0.0.1", "localhost"))
	first.serve().stop()
	backup := newSystem(t, mainSettings+"  main: \"127.0.0.1:1\"\n")
	for range 10 {
		for _, starting := range []*program{first.start("serve"), backup.start("backup")} {
			starting.waitFor("starting the")
			starting.stop()
		}
	}
}

func TestOccupiedPort(t *testing.T) {
	t.Parallel()
	occupied := occupy(t)
	for setting, name := range map[string]string{"address": "address", "listen": "backup.listen"} {
		serving := newSystem(t, strings.Replace(mainSettings, setting+`: "127.0.0.1:0"`, setting+`: "`+occupied+`"`, 1)).start("serve")
		serving.expectEnd(1)
		serving.waitFor("opendivdb: "+name, "address already in use")
		serving.expectNone("can connect")
	}
}

// The error names the setting and never the value, whoever finds out that a secret is too short.
func TestServeWithWrongSecret(t *testing.T) {
	t.Parallel()
	const tooShort = "hunter2"
	main := newSystem(t, mainSettings)
	for variable, setting := range map[string]string{
		"OPENDIVDB_PASSWORD":   "password_file",
		"OPENDIVDB_BACKUP_KEY": "backup.key_file",
	} {
		serving := main.startWith("serve", variable+"="+tooShort)
		serving.expectEnd(1)
		serving.waitFor("opendivdb: ", setting, variable, "7 characters")
		serving.expectNone(tooShort)
		serving.expectNone("can connect")
	}

	serving := main.serve()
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
	main := newSystem(t, withoutBackup)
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

// memoryServers is what serve runs, connected in memory, in a bubble.
type memoryServers struct {
	testing.TB
	servers
	network, backupNetwork testnetwork.Network
	log                    *output
}

func newMemoryServers(t testing.TB) *memoryServers {
	t.Helper()
	created := &memoryServers{TB: t, log: &output{news: make(chan struct{})}}
	created.network.SendBuffer, created.backupNetwork.SendBuffer = 64<<10, 64<<10
	database, err := opendivdb.Open(opendivdb.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	certificate, _ := testnetwork.Certificate(t, "db.example")
	created.database.Closer = database
	t.Cleanup(func() { database.Close() }) // Usually it is closed already.
	created.servers.log = slog.New(slog.NewTextHandler(created.log, nil))
	created.clients, err = server.New(database, server.Config{Password: testPassword, Certificate: certificate, Log: created.servers.log})
	if err != nil {
		t.Fatal(err)
	}
	created.backups, err = replication.NewServer(database, testBackupKey)
	if err != nil {
		t.Fatal(err)
	}
	created.clientListener, created.backupListener = created.network.Listen(), created.backupNetwork.Listen()
	return created
}

// run serves until end is called, and returns how long the end took.
func (m *memoryServers) run(end func(cancel context.CancelCauseFunc)) (took time.Duration, err error) {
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

func (m *memoryServers) expect(texts ...string) {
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
			running := newMemoryServers(t)
			took, err := running.run(sendSignal)
			if took != longestBackupWait || err != nil {
				t.Errorf("stopping took %v and returned %v, want %v", took, err, longestBackupWait)
			}
			running.expect("level=INFO", "stopping", errTestSignal.Error())
			running.expect("level=WARN", "could not confirm that a backup has every change", "waited=4s", "no backup is connected")
		})
	})
	t.Run("request that does not end", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			took, err := running.run(func(cancel context.CancelCauseFunc) {
				saveSlowly(t, running.network.Dial, "db.example:7500", "apple")
				sendSignal(cancel)
			})
			// The rest is for closing the database, which needs no time here.
			if want := stoppingTime - shortestClose; took != want || err != nil {
				t.Errorf("stopping took %v and returned %v, want %v", took, err, want)
			}
			running.expect("cut off requests")
			running.expectLast("could not confirm that a backup has every change", "waited=3s", "no backup is connected")
		})
	})
	t.Run("request that does not end, and a database that needs a moment", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			isClosed := false
			defer time.Sleep(time.Second) // The bubble must not end before the database is closed.
			running.database.Closer = closer(func() error { time.Sleep(400 * time.Millisecond); isClosed = true; return nil })
			took, err := running.run(func(cancel context.CancelCauseFunc) {
				saveSlowly(t, running.network.Dial, "db.example:7500", "apple")
				sendSignal(cancel)
			})
			if !isClosed || took > stoppingTime || err != nil {
				t.Errorf("stopping took %v and returned %v, closed %t", took, err, isClosed)
			}
			if found := running.log.lines("takes too long, so"); len(found) > 0 {
				t.Errorf("the log says %q", found)
			}
		})
	})
	// Only a disk that does not answer can keep a server from ending. Here, it is the listener.
	hang := func(t *testing.T, listener *net.Listener) {
		*listener = &hangingListener{Listener: *listener, open: make(chan struct{}, 1)}
	}
	for name, test := range map[string]struct {
		choose func(running *memoryServers) *net.Listener
		took   time.Duration
		last   []string
	}{
		"server for backups that does not end": {
			func(running *memoryServers) *net.Listener { return &running.backupListener }, stoppingTime, []string{"no backup is connected", "waited=4s"},
		},
		"server for clients that does not end": {
			func(running *memoryServers) *net.Listener { return &running.clientListener }, stoppingTime, []string{"no backup is connected", "waited=2.5s"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := newMemoryServers(t)
				hang(t, test.choose(running))
				defer time.Sleep(time.Hour)
				var isClosed atomic.Bool
				running.database.Closer = closer(func() error { isClosed.Store(true); return nil })
				took, err := running.run(sendSignal)
				if took != test.took || err != nil {
					t.Errorf("stopping took %v and returned %v, want %v", took, err, test.took)
				}
				if isClosed.Load() {
					t.Error("the database was closed while a server still used it")
				}
				running.expect("level=WARN", "closing the database takes too long")
				running.expectLast(append(test.last, "level=WARN", "could not confirm that a backup has every change")...)
			})
		})
	}
	t.Run("database that does not close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			running.database.Closer = closer(func() error { time.Sleep(time.Hour); return nil })
			defer time.Sleep(time.Hour) // The bubble must not end before it.
			took, err := running.run(sendSignal)
			if took != stoppingTime || err != nil {
				t.Errorf("stopping took %v and returned %v, want %v", took, err, stoppingTime)
			}
			running.expect("level=WARN", "closing the database takes too long", "loses nothing that was confirmed", "the next start can take longer")
			running.expectLast("level=WARN", "could not confirm that a backup has every change", "waited=4s")
		})
	})
	t.Run("database that closes slowly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			running.backups, running.backupListener = nil, nil
			running.database.Closer = closer(func() error { time.Sleep(8 * time.Second); return nil })
			if took, err := running.run(sendSignal); took != 8*time.Second || err != nil {
				t.Errorf("stopping took %v and returned %v", took, err)
			}
			running.expectLast("stopping", errTestSignal.Error())
		})
	})
	t.Run("without backups", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			running.backups, running.backupListener = nil, nil
			if took, err := running.run(sendSignal); took != 0 || err != nil {
				t.Errorf("stopping took %v and returned %v", took, err)
			}
			if found := running.log.lines("backup"); len(found) > 0 {
				t.Errorf("the log talks about backups: %q", found)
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

// People look for the line about the backup at the end of the log, whatever else goes wrong.
func (m *memoryServers) expectLast(texts ...string) {
	m.Helper()
	lines := m.log.lines()
	if last := lines[len(lines)-1]; slices.ContainsFunc(texts, func(text string) bool { return !strings.Contains(last, text) }) {
		m.Errorf("the last line is %q, want one with %q", last, texts)
	}
}

func TestClosingFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newMemoryServers(t)
		isServing := true
		running.database.Closer = closer(func() error {
			if _, err := running.backupNetwork.Dial(t.Context(), "", ""); err != nil {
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
		running.expectLast("could not confirm that a backup has every change")
		if isServing {
			t.Error("the database was closed while the server for backups still used it")
		}
	})
}

// If one of the two servers fails, the other one must end too.
func TestServerFails(t *testing.T) {
	t.Run("for clients", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			took, err := running.run(func(context.CancelCauseFunc) { running.clientListener.Close() })
			checkError(t, err, "the server for clients")
			// A backup can still get the last changes, because the program ends in any case.
			if took != longestBackupWait {
				t.Errorf("the end took %v, want %v", took, longestBackupWait)
			}
			running.expect("level=ERROR", "stopping", "the server for clients")
			running.expect("could not confirm that a backup has every change")
		})
	})
	t.Run("for backups", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			running := newMemoryServers(t)
			took, err := running.run(func(context.CancelCauseFunc) { running.backupListener.Close() })
			checkError(t, err, "the server for backups")
			if took != 0 {
				t.Errorf("the end took %v", took)
			}
			running.expect("level=ERROR", "stopping", "the server for backups")
			running.expect("could not confirm that a backup has every change", "the server does not run")
		})
	})
}

// Strangers decide how often they come, so they get at most one line a minute. The last line of the log is about the backup.
func TestRefusedConnectionsAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newMemoryServers(t)
		const message = "closed connections to the server for backups"
		expectLines := func(when string, want int, texts ...string) {
			t.Helper()
			synctest.Wait()
			if found := running.log.lines(message); len(found) != want {
				t.Errorf("%s, there are %d lines, want %d: %q", when, len(found), want, found)
			}
			if len(texts) > 0 {
				running.expect(append(texts, "level=WARN", message)...)
			}
		}
		connect := func(count int) {
			for range count {
				stranger, err := running.backupNetwork.Dial(t.Context(), "", "")
				if err != nil {
					t.Fatal(err)
				}
				fmt.Fprint(stranger, "hello")
				stranger.Close()
				synctest.Wait() // The server sees those that leave together in any order.
			}
		}
		_, err := running.run(func(cancel context.CancelCauseFunc) {
			time.Sleep(10 * time.Minute)
			expectLines("without strangers", 0)
			connect(3)
			time.Sleep(time.Minute)
			expectLines("after a minute", 1, "count=3", `latest_address="client 3"`)
			for range 10 {
				connect(1)
				time.Sleep(6 * time.Second)
			}
			expectLines("after another minute", 2, "count=10", `latest_address="client 13"`)
			time.Sleep(time.Hour)
			expectLines("an hour later", 2)
			connect(1)
			synctest.Wait()
			sendSignal(cancel)
		})
		if err != nil {
			t.Error(err)
		}
		expectLines("at the end", 3, "count=1 ", `latest_address="client 14"`)
		running.expectLast("could not confirm that a backup has every change")
	})
}

// The folder can belong to a backup, or not be usable at all.
func TestServeWithWrongFolder(t *testing.T) {
	t.Parallel()
	ofBackup := newSystem(t, mainSettings)
	replica, err := opendivdb.OpenReplica(opendivdb.Config{Path: ofBackup.data(), EncryptionKey: testKey})
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.Close(); err != nil {
		t.Fatal(err)
	}
	serving := ofBackup.start("serve")
	serving.expectEnd(1)
	serving.waitFor("opendivdb: ", "database.path", "opendivdb promote")

	isFile := newSystem(t, mainSettings)
	writeFile(t, testContent, isFile.data())
	serving = isFile.start("serve")
	serving.expectEnd(1)
	serving.waitFor("opendivdb: ", "database.path", "not a directory")
	serving.expectNone(isFile.data())
}

// Two programs in one folder would overwrite the changes of each other.
func TestFolderInUse(t *testing.T) {
	t.Parallel()
	main := newSystem(t, mainSettings)
	serving := main.serve()
	main.write(main.connect(serving), "Fruits", "apple")
	other := followed(t, serving)
	copying := other.start("backup")
	copying.waitFor("up to date for the first time")
	for _, second := range []*program{main.start("serve"), main.start("rebuild-list"), other.start("backup"), other.start("promote"), other.start("rebuild-list")} {
		second.expectEnd(1)
		second.waitFor("opendivdb: ", "database.path", "Stop that first", opendivdb.ErrInUse.Error())
		second.expectNone("backup.key_file")
		second.expectNone(main.data())
		second.expectNone(other.data())
	}
	// Both go on.
	main.write(main.connect(serving), "Fruits", "pear")
	serving.stop()
	serving.waitFor("a connected backup has every change")
	copying.stop()
	other.start("promote").expectEnd(0)
	other.expectApple()
}

// The error of a wrong key can name a collection and where its folder is.
func TestWrongKeyShowsNoPath(t *testing.T) {
	main := newSystem(t, mainSettings)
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
	main := newSystem(t, withoutBackup)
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
