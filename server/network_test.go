package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testdamage"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
)

const (
	testPassword = "correct horse battery staple"
	testAddress  = "https://db.example:7500"
	// secret is in documents and in panics. It must never be in the log.
	secret = "content-of-a-document"
)

// lockedBuffer is for a log that several goroutines write to.
type lockedBuffer struct {
	mutex   sync.Mutex
	content bytes.Buffer
}

func (b *lockedBuffer) Write(content []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.content.Write(content)
}

func (b *lockedBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.content.String()
}

// setup is a server with its database, network and log.
type setup struct {
	testnetwork.Network
	folder      string
	database    *opendivdb.Database
	server      *Server
	authorities *x509.CertPool
	log         lockedBuffer
	// stop ends the server and returns its error.
	stop func() error
}

// prepare returns a server that does not run yet. change can be nil.
func prepare(t testing.TB, change func(config *Config)) *setup {
	t.Helper()
	return prepareIn(t, t.TempDir(), change)
}

// prepareIn does the same with the database in folder.
func prepareIn(t testing.TB, folder string, change func(config *Config)) *setup {
	t.Helper()
	prepared := &setup{folder: folder}
	prepared.SendBuffer = 64 << 10
	var err error
	prepared.database, err = opendivdb.Open(opendivdb.Config{Path: prepared.folder})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := prepared.database.Close(); err != nil {
			t.Errorf("closing the database: %v", err)
		}
	})
	config := Config{Password: testPassword, Log: slog.New(slog.NewJSONHandler(&prepared.log, nil))}
	config.Certificate, prepared.authorities = testnetwork.Certificate(t, "db.example")
	if change != nil {
		change(&config)
	}
	prepared.server, err = New(prepared.database, config)
	if err != nil {
		t.Fatal(err)
	}
	return prepared
}

// start serves until stop is called or the test ends.
func (s *setup) start(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	listener, ended := s.Listen(), make(chan error, 1)
	go func() { ended <- s.server.Serve(ctx, listener) }()
	s.stop = sync.OnceValue(func() error {
		cancel()
		err := <-ended
		if running := serverGoroutines(); running != "" {
			t.Errorf("Serve returned, but this is still running:\n%s", running)
		}
		return err
	})
	t.Cleanup(func() {
		if err := s.stop(); err != nil {
			t.Errorf("the server ended with %v", err)
		}
		for _, forbidden := range []string{testPassword, secret} {
			if strings.Contains(s.log.String(), forbidden) {
				t.Errorf("%q is in the log:\n%s", forbidden, s.log.String())
			}
		}
	})
}

func started(t testing.TB, change func(config *Config)) *setup {
	t.Helper()
	running := prepare(t, change)
	running.start(t)
	return running
}

// serverGoroutines returns the stacks of the goroutines of servers that have not ended.
func serverGoroutines() string {
	synctest.Wait() // Those that have nothing to do any more can take a moment to end.
	stacks := make([]byte, 1<<20)
	stacks = stacks[:runtime.Stack(stacks, true)]
	var running []string
	for _, stack := range strings.Split(string(stacks), "\n\n") {
		for _, name := range []string{"/server/session.go:", "/server/connection.go:", "/server/summary.go:", "/server/exchange.go:", "/server/subscribe.go:", "http.(*conn)", "http.(*Server)", "http2.(*serverConn)", "http.(*http2serverConn)"} {
			if strings.Contains(stack, name) {
				running = append(running, stack)
				break
			}
		}
	}
	return strings.Join(running, "\n\n")
}

// logged returns the lines of the log that have a text in their message.
func (s *setup) logged(t testing.TB, message string) []map[string]any {
	t.Helper()
	var found []map[string]any
	lines := json.NewDecoder(strings.NewReader(s.log.String()))
	for {
		var line map[string]any
		err := lines.Decode(&line)
		if err == io.EOF {
			return found
		}
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(line["msg"].(string), message) {
			found = append(found, line)
		}
	}
}

const (
	http1 = "HTTP/1.1"
	http2 = "HTTP/2.0"
)

// client is a program that uses the server, but not through the SDK.
type client struct {
	http     *http.Client
	password string
}

// client returns one with a connection of its own, over one version of HTTP.
func (s *setup) client(t testing.TB, version string) *client {
	t.Helper()
	protocols := new(http.Protocols)
	protocols.SetHTTP1(version == http1)
	protocols.SetHTTP2(version == http2)
	transport := &http.Transport{
		TLSClientConfig:    &tls.Config{RootCAs: s.authorities},
		DialContext:        s.Dial,
		Protocols:          protocols,
		DisableCompression: true,
	}
	t.Cleanup(transport.CloseIdleConnections)
	return &client{http: &http.Client{Transport: transport}, password: testPassword}
}

// answer is what the server sent, without the date.
type answer struct {
	status  int
	header  http.Header
	content string
}

func (a answer) problem(t testing.TB) error {
	t.Helper()
	var failure protocol.Failure
	if err := protocol.Decode(strings.NewReader(a.content), &failure); err != nil || failure.Problem.Code == "" || failure.Problem.Message == "" {
		t.Errorf("the answer %d %q does not say what the problem is: %v", a.status, a.content, err)
		return nil
	}
	return failure.Problem.Err()
}

func (a answer) document(t testing.TB) opendivdb.Document {
	t.Helper()
	var received protocol.Document
	if err := protocol.Decode(strings.NewReader(a.content), &received); err != nil || a.status != http.StatusOK {
		t.Fatalf("the answer is %d %.300q, want a document (%v)", a.status, a.content, err)
	}
	document := received.Restore()
	if tag := a.header.Get("ETag"); tag != protocol.TagOf(document) {
		t.Errorf("the tag of %s is %s, want %s", document.ID, tag, protocol.TagOf(document))
	}
	return document
}

func (a answer) documents(t testing.TB) []string {
	t.Helper()
	var received protocol.DocumentsAnswer
	if err := protocol.Decode(strings.NewReader(a.content), &received); err != nil || a.status != http.StatusOK || received.Documents == nil {
		t.Fatalf("the answer is %d %.300q, want documents (%v)", a.status, a.content, err)
	}
	ids := []string{}
	for _, document := range received.Documents {
		ids = append(ids, document.ID)
	}
	return ids
}

func newRequest(t testing.TB, method, target string, body io.Reader, headers ...string) *http.Request {
	t.Helper()
	request, err := http.NewRequest(method, testAddress+target, body)
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < len(headers); index += 2 {
		request.Header.Add(headers[index], headers[index+1])
	}
	return request
}

func (c *client) send(request *http.Request) (answer, error) {
	if c.password != "" {
		request.SetBasicAuth("", c.password)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return answer{}, err
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	response.Header.Del("Date")
	return answer{status: response.StatusCode, header: response.Header, content: string(content)}, err
}

// ask sends a request with pairs of names and values as headers.
func (c *client) ask(t testing.TB, method, target, body string, headers ...string) answer {
	t.Helper()
	received, err := c.send(newRequest(t, method, target, strings.NewReader(body), headers...))
	if err != nil {
		t.Errorf("%s %s: %v", method, target, err)
	}
	return received
}

func documentTarget(collection, id string) string {
	return protocol.DocumentPath + "?" + url.Values{protocol.CollectionParameter: {collection}, protocol.IDParameter: {id}}.Encode()
}

func queryTarget(collection string) string {
	return protocol.QueryPath + "?" + url.Values{protocol.CollectionParameter: {collection}}.Encode()
}

func (s *setup) write(t testing.TB, collection, id string, value any) opendivdb.Document {
	t.Helper()
	document, err := s.database.Collection(collection).Write(id, value)
	if err != nil {
		t.Fatal(err)
	}
	return document
}

// damage writes a document whose content cannot be read then.
func (s *setup) damage(t testing.TB, collection, id string, value any) {
	t.Helper()
	s.write(t, collection, id, value)
	testdamage.Collection{Folder: filepath.Join(s.folder, collection)}.Document(t, id)
}

// expectData checks what is in a document of the database.
func (s *setup) expectData(t testing.TB, collection, id, want string) {
	t.Helper()
	document, err := s.database.Collection(collection).Document(id)
	if err != nil || string(document.Data) != want {
		t.Errorf("%s/%s has %.100s, %v, want %s", collection, id, document.Data, err, want)
	}
}

func expectProblem(t testing.TB, name string, received answer, status int, want error) {
	t.Helper()
	if err := received.problem(t); received.status != status || !errors.Is(err, want) {
		t.Errorf("%s: the answer is %d %v, want %d %v", name, received.status, err, status, want)
	}
}

// eachVersion runs a test in a bubble for each version of HTTP.
func eachVersion(t *testing.T, test func(t *testing.T, version string)) {
	t.Helper()
	for _, version := range []string{http1, http2} {
		t.Run(version, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { test(t, version) })
		})
	}
}

// dialEncrypted returns an encrypted connection over which nothing was sent yet, and the plain one below it.
func (s *setup) dialEncrypted(t testing.TB, nextProtocol string) (encrypted *tls.Conn, plain net.Conn) {
	t.Helper()
	plain, err := s.Dial(t.Context(), "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { plain.Close() })
	encrypted = encrypt(plain, s.authorities, nextProtocol)
	if err := encrypted.HandshakeContext(t.Context()); err != nil {
		t.Fatal(err)
	}
	return encrypted, plain
}

func encrypt(plain net.Conn, authorities *x509.CertPool, nextProtocol string) *tls.Conn {
	return tls.Client(plain, &tls.Config{RootCAs: authorities, ServerName: "db.example", NextProtos: []string{nextProtocol}})
}

// expectEnd reads what the server sends until it closes the connection, and checks how long that takes.
func expectEnd(t testing.TB, name string, connection io.Reader, shortest, longest time.Duration) (received string) {
	t.Helper()
	started := time.Now()
	content, _ := io.ReadAll(connection)
	if took := time.Since(started); took < shortest || took > longest {
		t.Errorf("%s: the connection was closed after %v, want %v to %v", name, took, shortest, longest)
	}
	return string(content)
}
