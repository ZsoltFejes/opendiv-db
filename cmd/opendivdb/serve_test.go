package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/client"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v3/replication"
	"github.com/ZsoltFejes/opendiv-db/v3/server"
)

func TestServe(t *testing.T) {
	needSignals(t)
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
	started := time.Now()
	serving.stop()
	if took := time.Since(started); took > 4*time.Second {
		t.Errorf("stopping took %v, although only a subscription was open", took)
	}
	serving.waitFor("stopping", "terminated")
	serving.expectNone("backup")

	document, err := main.open().Collection("Fruits").Document("apple")
	if err != nil || string(document.Data) != `"`+testContent+`"` {
		t.Errorf("the folder has %s, %v", document.Data, err)
	}

	again := main.serve()
	if _, err := main.connect(again).Collection("Fruits").Document(t.Context(), "apple"); err != nil {
		t.Errorf("after starting again: %v", err)
	}
	again.send(os.Interrupt)
	again.expectEnd(0)
	again.waitFor("stopping", "interrupt")
}

// open returns the database of the system for reading its files directly.
func (s *system) open() *opendivdb.Database {
	s.Helper()
	database, err := opendivdb.Open(opendivdb.Config{Path: s.data(), EncryptionKey: testKey})
	if err != nil {
		s.Fatal(err)
	}
	return database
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
	needSignals(t)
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
	if document, err := main.open().Collection("Fruits").Document("apple"); err != nil || string(document.Data) != `"`+testContent+`"` {
		t.Errorf("the folder has %s, %v", document.Data, err)
	}
}

func TestSecondSignal(t *testing.T) {
	needSignals(t)
	t.Parallel()
	for _, signals := range [][2]os.Signal{{syscall.SIGTERM, syscall.SIGTERM}, {os.Interrupt, syscall.SIGTERM}, {syscall.SIGTERM, os.Interrupt}} {
		serving := newSystem(t, withoutBackup).serve()
		saveSlowly(t, new(net.Dialer).DialContext, serving.address("clients can connect"), "apple")
		serving.send(signals[0])
		serving.waitFor("stopping")
		started := time.Now()
		serving.send(signals[1])
		serving.expectEnd(1)
		if took := time.Since(started); took > 3*time.Second {
			t.Errorf("after the second signal, the program needed %v", took)
		}
	}
}

// The signal can come at any moment after the program has begun to listen for signals, which is before the first line.
func TestSignalWhileStarting(t *testing.T) {
	needSignals(t)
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

// What only the packages check must name the setting too, and never the value.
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
	serving = main.startWith("serve", "OPENDIVDB_ENCRYPTION_KEY=another key for the documents")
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
	needSignals(t)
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
			if took != stoppingTime || err != nil {
				t.Errorf("stopping took %v and returned %v, want %v", took, err, stoppingTime)
			}
			running.expect("cut off requests")
			running.expect("could not confirm that a backup has every change")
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
		lines := running.log.lines("")
		if last := lines[len(lines)-1]; !strings.Contains(last, "could not confirm that a backup has every change") {
			t.Errorf("the last line is %q", last)
		}
	})
}

// The folder can belong to a backup, or not be usable at all.
func TestServeWithWrongFolder(t *testing.T) {
	t.Parallel()
	ofBackup := newSystem(t, mainSettings)
	if _, err := opendivdb.OpenReplica(opendivdb.Config{Path: ofBackup.data(), EncryptionKey: testKey}); err != nil {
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

// Without encryption, the error of the first document can have a part of its content in it.
func TestWrongKeyShowsNoContent(t *testing.T) {
	folder := t.TempDir()
	writeFile(t, testContent, folder, "Fruits", "apple")
	_, err := opendivdb.Open(opendivdb.Config{Path: folder})
	if !errors.Is(err, opendivdb.ErrWrongKey) || !strings.Contains(err.Error(), "invalid character") {
		t.Fatalf("Open returned %v, which is not what this test is for", err)
	}
	shown := folderProblem(err)
	if !errors.Is(shown, opendivdb.ErrWrongKey) {
		t.Errorf("the error is not ErrWrongKey any more: %v", shown)
	}
	checkNotShown(t, shown, "invalid character", folder)
}

func TestWrongPasswordOfClient(t *testing.T) {
	needSignals(t)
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
