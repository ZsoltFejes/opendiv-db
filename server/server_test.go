package server

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/testnetwork"
)

func TestNewRefuses(t *testing.T) {
	certificate, _ := testnetwork.Certificate(t, "db.example")
	valid := Config{Password: strings.Repeat("ä", 16), Certificate: certificate}
	for name, test := range map[string]struct {
		change  func(config *Config)
		accepts bool
	}{
		"nothing changed":           {func(*Config) {}, true},
		"no password":               {func(config *Config) { config.Password = "" }, false},
		"15 characters":             {func(config *Config) { config.Password = strings.Repeat("x", 15) }, false},
		"15 characters in 30 bytes": {func(config *Config) { config.Password = strings.Repeat("ä", 15) }, false},
		"1,024 bytes":               {func(config *Config) { config.Password = strings.Repeat("ä", 512) }, true},
		"1,025 bytes":               {func(config *Config) { config.Password = strings.Repeat("ä", 512) + "x" }, false},
		"no certificate":            {func(config *Config) { config.Certificate = tls.Certificate{} }, false},
		"no key":                    {func(config *Config) { config.Certificate.PrivateKey = nil }, false},
		"negative size":             {func(config *Config) { config.MaxDocumentSize = -1 }, false},
		"negative connections":      {func(config *Config) { config.MaxConnections = -1 }, false},
		"negative subscriptions":    {func(config *Config) { config.MaxSubscriptions = -1 }, false},
	} {
		config := valid
		test.change(&config)
		server, err := New(nil, config)
		if server != nil && strings.Contains(fmt.Sprintf("%+v", server), config.Password) {
			t.Errorf("%s: the server keeps the password", name)
		}
		if (err == nil) != test.accepts || (server != nil) != test.accepts {
			t.Errorf("%s: New returned %v", name, err)
		}
		if err != nil && config.Password != "" && strings.Contains(err.Error(), config.Password) {
			t.Errorf("%s: the password is in the error %q", name, err)
		}
	}
}

func TestSecretsAreNotPrinted(t *testing.T) {
	certificate, _ := testnetwork.Certificate(t, "db.example")
	_, key, err := ed25519.GenerateKey(rand.Reader) // Its bytes are printed, unlike those of the other kinds of keys.
	if err != nil {
		t.Fatal(err)
	}
	certificate.PrivateKey = key
	config := Config{Password: testPassword, Certificate: certificate, MaxConnections: 77}
	server, err := New(nil, config)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte(testPassword))
	secrets := map[string][]byte{"password": []byte(testPassword), "key": key, "hash of the password": hash[:]}
	for name, value := range map[string]any{
		"config": config, "pointer to config": &config, "server": server,
		"config in a struct": struct{ Config Config }{config},
	} {
		for _, flags := range []string{"", "+", "#", " ", "0", "-300"} {
			for _, verb := range "vtbcoOdqxXUeEfFgGs" { // The comment of Config names the two others.
				format := "%" + flags + string(verb)
				text := strings.ToLower(fmt.Sprintf(format, value))
				for secretName, secret := range secrets {
					for _, written := range []string{string(secret), fmt.Sprintf("%x", secret), fmt.Sprintf("% x", secret), strings.Trim(fmt.Sprint(secret), "[]"), strings.Trim(fmt.Sprintf("%#v", secret), "[]byte{}")} {
						if strings.Contains(text, written) {
							t.Errorf("%s with %s has the %s", name, format, secretName)
						}
					}
				}
				if !strings.Contains(text, "maxconnections:77") {
					t.Errorf("%s with %s is only %s", name, format, text)
				}
			}
		}
	}
}

func TestPortInUse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	defer listener.Close()
	if err := prepare(t, nil).server.ListenAndServe(t.Context(), listener.Addr().String()); err == nil {
		t.Error("ListenAndServe returned nil although the port is in use")
	}
}

func TestListenAfterTheEnd(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	server := prepare(t, nil).server
	for _, address := range []string{"127.0.0.1:0", "localhost:0"} {
		if err := server.ListenAndServe(ctx, address); err != nil {
			t.Errorf("ListenAndServe(%q) returned %v, want nil", address, err)
		}
	}
}

func TestListenerThatFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		prepared := prepare(t, nil)
		listener, ended := prepared.Listen(), make(chan error)
		go func() { ended <- prepared.server.Serve(t.Context(), listener) }()
		synctest.Wait()
		listener.Close()
		if err := <-ended; !errors.Is(err, net.ErrClosed) {
			t.Errorf("Serve returned %v, want the error of the listener", err)
		}
	})
}

// This uses a real port, and there is no log.
func TestStrangerPrintsNothing(t *testing.T) {
	var printed lockedBuffer
	log.SetOutput(&printed)
	defer log.SetOutput(os.Stderr)
	defaultLog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&printed, nil)))
	defer slog.SetDefault(defaultLog)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	prepared := prepare(t, func(config *Config) { config.Log = nil })
	prepared.server.routes["/panic"] = map[string]route{http.MethodGet: {answer: func(*exchange, names) error { panic("intended") }}}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- prepared.server.Serve(ctx, listener) }()

	plain, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(plain, "GET / HTTP/1.1\r\nHost: stranger\r\n\r\n")
	io.Copy(io.Discard, plain) // Until the server closes the connection.
	plain.Close()
	client := prepared.client(t, http2)
	client.http.Transport.(*http.Transport).DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "tcp", listener.Addr().String())
	}
	client.password = "wrong"
	expectProblem(t, "wrong password", client.ask(t, http.MethodGet, "/", ""), http.StatusUnauthorized, protocol.ErrWrongPassword)
	client.password = testPassword
	client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), "1").document(t)
	if received, err := client.send(newRequest(t, http.MethodGet, "/panic", nil)); err == nil {
		t.Errorf("a panic returned %+v", received)
	}
	client.http.CloseIdleConnections()
	cancel()
	if err := <-ended; err != nil {
		t.Errorf("the server ended with %v", err)
	}
	if printed.String() != "" {
		t.Errorf("the library printed %s", printed.String())
	}
}

func TestServeTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		client := running.client(t, http2)
		client.ask(t, http.MethodGet, protocol.PingPath, "")
		another := new(testnetwork.Network).Listen()
		if err := running.server.Serve(t.Context(), another); err == nil {
			t.Error("a second Serve at the same time returned nil")
		}
		if _, err := another.Accept(); !errors.Is(err, net.ErrClosed) {
			t.Errorf("the second listener is still open: %v", err)
		}
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("after that, ping returned %+v", received)
		}
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		running.start(t) // It can start again.
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("after starting again, ping returned %+v", received)
		}
	})
}

// unfinishedBody returns a body that arrives completely after a time.
func unfinishedBody(content string, rest time.Duration) io.Reader {
	reader, writer := io.Pipe()
	go func() {
		io.WriteString(writer, content[:1])
		time.Sleep(rest)
		io.WriteString(writer, content[1:])
		writer.Close()
	}()
	return reader
}

func TestStoppingCompletesRequests(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		idle := running.client(t, version)
		idle.ask(t, http.MethodGet, protocol.PingPath, "")
		answered := make(chan answer)
		go func() {
			received, err := client.send(newRequest(t, http.MethodPut, documentTarget("Fruits", "apple"), unfinishedBody(`"complete"`, 4900*time.Millisecond)))
			if err != nil {
				t.Errorf("the request in progress: %v", err)
			}
			answered <- received
		}()
		synctest.Wait()
		started, ended := time.Now(), make(chan error)
		go func() { ended <- running.stop() }()
		time.Sleep(time.Second)
		if received, err := idle.send(newRequest(t, http.MethodGet, protocol.PingPath, nil)); err == nil {
			t.Errorf("a new request while stopping returned %+v", received)
		}
		(<-answered).document(t)
		if err := <-ended; err != nil {
			t.Error(err)
		}
		// HTTP/2 says goodbye and waits a second for the client to close the connection.
		if took := time.Since(started); took < 4900*time.Millisecond || took > 5*time.Second {
			t.Errorf("stopping took %v", took)
		}
		running.expectData(t, "Fruits", "apple", `"complete"`)
		if lines := running.logged(t, "cut off"); len(lines) != 0 {
			t.Errorf("the log says %v", lines)
		}
	})
}

func TestStoppingCutsSlowRequests(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", "before")
		client, failed := running.client(t, version), make(chan error)
		go func() {
			_, err := client.send(newRequest(t, http.MethodPut, documentTarget("Fruits", "apple"), unfinishedBody(`"after"`, 5100*time.Millisecond)))
			failed <- err
		}()
		synctest.Wait()
		started := time.Now()
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		// With HTTP/1.1, net/http waits for half a second after closing a connection in the middle of a body.
		if took := time.Since(started); took < 5*time.Second || took > 5500*time.Millisecond {
			t.Errorf("stopping took %v", took)
		}
		if err := <-failed; err == nil {
			t.Error("the slow request got an answer")
		}
		time.Sleep(time.Second)
		running.expectData(t, "Fruits", "apple", `"before"`)
		if lines := running.logged(t, "cut off"); len(lines) != 1 || lines[0]["count"] != 1.0 {
			t.Errorf("the log says %v, want one request", lines)
		}
	})
}

// A request can go on after its connection was closed. Serve must wait for it, because the program may close the database.
func TestStoppingWaitsForRequests(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		running.server.routes["/slow"] = map[string]route{http.MethodGet: {answer: func(*exchange, names) error {
			time.Sleep(20 * time.Second)
			return nil
		}}}
		running.start(t)
		client := running.client(t, version)
		go client.send(newRequest(t, http.MethodGet, "/slow", nil))
		synctest.Wait()
		started := time.Now()
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if took := time.Since(started); took != 20*time.Second {
			t.Errorf("stopping took %v, want to the end of the request", took)
		}
	})
}

func TestStoppingWithoutRequests(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.client(t, version).ask(t, http.MethodGet, protocol.PingPath, "")
		started := time.Now()
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if took := time.Since(started); took > 1100*time.Millisecond {
			t.Errorf("stopping took %v", took)
		}
	})
}

// Saying goodbye to those who do not read must not add up.
func TestStoppingAlthoughNobodyListens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := prepare(t, nil)
		running.SendBuffer = 0
		running.start(t)
		for range 10 {
			running.dialEncrypted(t, "http/1.1")
			silent, _ := running.dialEncrypted(t, "h2")
			fmt.Fprint(silent, "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
		}
		started := time.Now()
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if took := time.Since(started); took > 5*time.Second {
			t.Errorf("stopping took %v", took)
		}
	})
}

// With HTTP/2, a request that has just arrived can start after everything was closed.
func TestRequestAfterTheEnd(t *testing.T) {
	var requests requestCounter
	if !requests.begin() {
		t.Error("the first request was refused")
	}
	requests.end()
	requests.endAll()
	if requests.begin() {
		t.Error("a request after the end was accepted")
	}
}

func TestLimitOfConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, func(config *Config) { config.MaxConnections = 2 })
		clients := []*client{running.client(t, http1), running.client(t, http2), running.client(t, http1), running.client(t, http2)}
		for number, client := range clients {
			_, err := client.send(newRequest(t, http.MethodGet, protocol.PingPath, nil))
			if accepted := number < 2; (err == nil) != accepted {
				t.Errorf("connection %d: %v", number+1, err)
			}
		}
		clients[1].http.CloseIdleConnections()
		synctest.Wait()
		if received := clients[2].ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("after one of the others left, ping returned %+v", received)
		}
		clients[0].ask(t, http.MethodGet, protocol.PingPath, "")
		time.Sleep(time.Minute)
		synctest.Wait()
		if lines := running.logged(t, "too many"); len(lines) != 1 || lines[0]["count"] != 2.0 {
			t.Errorf("the log says %v, want 2 connections", lines)
		}
	})
}

func TestIdleConnectionsEnd(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client := running.client(t, version)
		client.ask(t, http.MethodGet, protocol.PingPath, "")
		time.Sleep(longestIdle - time.Second)
		synctest.Wait()
		client.ask(t, http.MethodGet, protocol.PingPath, "")
		if running.Dialed() != 1 || !running.IsConnected() {
			t.Error("the connection was closed too early")
		}
		time.Sleep(longestIdle + 2*time.Second)
		synctest.Wait()
		if running.IsConnected() {
			t.Error("the idle connection is still open")
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if lines := running.logged(t, "closed"); len(lines) != 0 {
			t.Errorf("the log says %v about a client with the password", lines)
		}
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("after that, ping returned %+v", received)
		}
	})
}

// steadyBody sends a part, waits, sends the next part, and so on.
type steadyBody struct {
	content string
	part    int
	pause   time.Duration
}

func (b *steadyBody) Read(buffer []byte) (int, error) {
	if b.content == "" {
		return 0, io.EOF
	}
	time.Sleep(b.pause)
	count := copy(buffer[:min(len(buffer), b.part)], b.content)
	b.content = b.content[count:]
	return count, nil
}

func TestSlowBody(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		client, value := running.client(t, version), `"`+strings.Repeat("x", 100_000)+`"`
		started := time.Now()
		received, err := client.send(newRequest(t, http.MethodPut, documentTarget("Fruits", "apple"), &steadyBody{value, 1000, 20 * time.Second}))
		if err != nil {
			t.Fatal(err)
		}
		received.document(t)
		if took := time.Since(started); took < 30*time.Minute {
			t.Errorf("the body took only %v", took)
		}
		running.expectData(t, "Fruits", "apple", value)
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent || running.Dialed() != 1 {
			t.Errorf("after that, ping returned %+v, with %d connections", received, running.Dialed())
		}
	})
}

func TestBodyThatStops(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		for target, test := range map[string]struct {
			limit  time.Duration
			status int
			want   error
		}{
			documentTarget("Fruits", "apple"): {longestPause, http.StatusRequestTimeout, protocol.ErrIncompleteMessage},
			// The parameters are missing, so the body does not matter.
			protocol.DocumentPath: {0, http.StatusBadRequest, protocol.ErrInvalidMessage},
		} {
			started := time.Now()
			client := running.client(t, version)
			received, err := client.send(newRequest(t, http.MethodPut, target, unfinishedBody("22", time.Hour)))
			if took := time.Since(started); took != test.limit || err != nil {
				t.Errorf("%s: the answer came after %v, want %v (%v)", target, took, test.limit, err)
			}
			expectProblem(t, target, received, test.status, test.want)
		}
		running.expectData(t, "Fruits", "apple", "1")

		// This answer is too long for net/http to keep it back until the request has ended.
		running.write(t, "Fruits", "large", strings.Repeat("x", 100_000))
		started := time.Now()
		received, err := running.client(t, version).send(newRequest(t, http.MethodGet, documentTarget("Fruits", "large"), unfinishedBody("22", time.Hour)))
		if took := time.Since(started); took != 0 || err != nil {
			t.Fatalf("the document came after %v (%v)", took, err)
		}
		received.document(t)
		time.Sleep(time.Hour) // The bodies end too.
	})
}

func TestSlowReader(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		running.SendBuffer = 4 << 10 // What is in it takes 8 seconds and not longer than a connection can be idle.
		running.start(t)
		running.write(t, "Fruits", "apple", strings.Repeat("x", 300_000))
		running.ChangeConnections(func(fast net.Conn) net.Conn { return testnetwork.Slow(fast, 500) })
		started := time.Now()
		client := running.client(t, version)
		client.ask(t, http.MethodGet, documentTarget("Fruits", "apple"), "").document(t)
		if took := time.Since(started); took < 9*time.Minute {
			t.Errorf("the answer took only %v", took)
		}
		// Nothing of the time limits is left for the next request.
		time.Sleep(time.Minute)
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent || running.Dialed() != 1 {
			t.Errorf("after that, ping returned %+v, with %d connections", received, running.Dialed())
		}
	})
}

// A system with a large send buffer wakes the server only when much of it was read, so a slow client looks like one that stopped.
func TestReaderThatStops(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		for pause, accepted := range map[time.Duration]bool{longestStandstill - time.Second: true, longestStandstill + time.Second: false} {
			running := started(t, nil)
			value := strings.Repeat("x", 10_000_000) // More than a client takes without being read.
			running.write(t, "Fruits", "apple", value)
			client := running.client(t, version)
			request := newRequest(t, http.MethodGet, documentTarget("Fruits", "apple"), nil)
			request.SetBasicAuth("", testPassword)
			response, err := client.http.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(pause)
			if count, err := io.Copy(io.Discard, response.Body); (err == nil) != accepted || accepted && count < int64(len(value)) {
				t.Errorf("after a pause of %v, there were %d bytes, %v", pause, count, err)
			}
			response.Body.Close()
			if err := running.stop(); err != nil {
				t.Error(err)
			}
		}
	})
}

// pausedConnection does not receive anything while it is paused.
type pausedConnection struct {
	net.Conn
	paused atomic.Pointer[chan struct{}]
}

func (c *pausedConnection) Read(buffer []byte) (int, error) {
	if resumed := c.paused.Load(); resumed != nil {
		<-*resumed
	}
	return c.Conn.Read(buffer)
}

// With HTTP/2, a slow connection can stand still for all requests together, while the server still hears from the client.
func TestConnectionThatStandsStill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		value := strings.Repeat("x", 1_000_000)
		running.write(t, "Fruits", "apple", value)
		var connection *pausedConnection
		running.ChangeConnections(func(ordinary net.Conn) net.Conn {
			connection = &pausedConnection{Conn: ordinary}
			return connection
		})
		client := running.client(t, http2)
		client.ask(t, http.MethodGet, protocol.PingPath, "")
		resumed := make(chan struct{})
		connection.paused.Store(&resumed)
		var all sync.WaitGroup
		all.Go(func() {
			client.ask(t, http.MethodGet, documentTarget("Fruits", "apple"), "").document(t)
		})
		for started := time.Now(); time.Since(started) < longestStandstill-10*time.Second; time.Sleep(10 * time.Second) {
			all.Go(func() { client.ask(t, http.MethodGet, protocol.PingPath, "") })
		}
		connection.paused.Store(nil)
		close(resumed)
		all.Wait()
		if running.Dialed() != 1 {
			t.Errorf("there were %d connections", running.Dialed())
		}
	})
}

// A request without an answer yet is no reason to close anything, for as long as the other side is there.
func TestLongRequest(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		running.server.routes["/long"] = map[string]route{http.MethodPost: {answer: func(exchange *exchange, _ names) error {
			if _, err := io.ReadAll(exchange.body(100)); err != nil {
				return err
			}
			select {
			case <-time.After(5 * time.Hour):
				exchange.sendNothing()
			case <-exchange.request.Context().Done():
			}
			return nil
		}}}
		running.start(t)
		if received := running.client(t, version).ask(t, http.MethodPost, "/long", "body"); received.status != http.StatusNoContent {
			t.Errorf("the answer is %+v", received)
		}
	})
}

func TestSilentClientIsNoticed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := prepare(t, nil)
		ended := make(chan time.Time, 1)
		running.server.routes["/wait"] = map[string]route{http.MethodGet: {answer: func(exchange *exchange, _ names) error {
			<-exchange.request.Context().Done()
			ended <- time.Now()
			return nil
		}}}
		running.start(t)
		var connection *testnetwork.SilentConnection
		running.ChangeConnections(func(ordinary net.Conn) net.Conn {
			connection = testnetwork.CanBeSilent(ordinary)
			return connection
		})
		client := running.client(t, http2)
		request := newRequest(t, http.MethodGet, "/wait", nil).WithContext(t.Context())
		go client.send(request)
		time.Sleep(time.Hour)
		synctest.Wait()
		if len(ended) > 0 {
			t.Fatal("the quiet request was ended")
		}
		connection.Silence()
		silent := time.Now()
		if took := (<-ended).Sub(silent); took < 15*time.Second || took > 45*time.Second {
			t.Errorf("the server noticed after %v", took)
		}
		connection.Close()
	})
}

func TestPanicIsLogged(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		for path, reason := range map[string]any{"/text": secret, "/error": errors.New(secret), "/abort": http.ErrAbortHandler} {
			running.server.routes[path] = map[string]route{http.MethodGet: {answer: func(*exchange, names) error { panic(reason) }}}
		}
		running.server.routes["/late"] = map[string]route{http.MethodGet: {answer: func(exchange *exchange, _ names) error {
			if err := exchange.send(protocol.DocumentsAnswer{}); err != nil {
				return err
			}
			panic(secret)
		}}}
		running.start(t)
		client := running.client(t, version)
		if received, err := client.send(newRequest(t, http.MethodGet, "/abort", nil)); err == nil || len(running.logged(t, "panic")) != 0 {
			t.Errorf("an intended end returned %+v, and the log has %v", received, running.logged(t, "panic"))
		}
		for number, path := range []string{"/text", "/error", "/late"} {
			if received, err := client.send(newRequest(t, http.MethodGet, path, nil, "Secret", secret)); err == nil {
				t.Errorf("%s returned %+v", path, received)
			}
			lines := running.logged(t, "panic")
			if len(lines) != number+1 {
				t.Fatalf("after %s, the log has %v", path, lines)
			}
			line := lines[number]
			if line["level"] != "ERROR" || line["path"] != path || !strings.Contains(line["stack"].(string), "TestPanicIsLogged") {
				t.Errorf("after %s, the log has %v", path, line)
			}
		}
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("after a panic, ping returned %+v", received)
		}
	})
}

// After a panic, net/http would read the rest of the body, however long that takes.
func TestPanicDoesNotWaitForBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := prepare(t, nil)
		running.server.routes["/panic"] = map[string]route{http.MethodPut: {answer: func(*exchange, names) error { panic(secret) }}}
		running.start(t)
		connection, _ := running.dialEncrypted(t, "http/1.1")
		request := newRequest(t, http.MethodPut, "/panic", nil)
		request.SetBasicAuth("", testPassword)
		fmt.Fprintf(connection, "PUT /panic HTTP/1.1\r\nHost: db.example\r\nContent-Length: 10\r\nAuthorization: %s\r\n\r\n",
			request.Header.Get("Authorization"))
		expectEnd(t, "panic", connection, 0, time.Second)
	})
}

func TestLogOfOrdinaryUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		client := running.client(t, http2)
		client.ask(t, http.MethodPut, documentTarget("Fruits", secret), `"`+secret+`"`)
		client.ask(t, http.MethodPut, documentTarget("Fruits", "apple"), secret)
		client.ask(t, http.MethodGet, documentTarget("Fruits", "missing"), "")
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if lines := strings.Count(running.log.String(), "\n"); lines != 1 {
			t.Errorf("the log has %d lines, want only the start:\n%s", lines, running.log.String())
		}
		if !bytes.Contains([]byte(running.log.String()), []byte(`"address":"server"`)) {
			t.Errorf("the log does not say where the server is:\n%s", running.log.String())
		}
	})
}
