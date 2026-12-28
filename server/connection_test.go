package server

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
	"github.com/ZsoltFejes/opendiv-db/v3/internal/testnetwork"
)

const (
	http2Preface = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	// http2Request is GET https://x/ in the short forms that the standard has for the names and values.
	http2Request = "\x82\x87\x84\x01\x01x"
	// forbiddenHeader is not allowed in HTTP/2, so net/http refuses the request itself.
	forbiddenHeader = "\x00\x02te\x01x"
)

// http2Frame returns one frame as the server reads it.
func http2Frame(kind, flags byte, stream uint32, content string) string {
	frame := []byte{byte(len(content) >> 16), byte(len(content) >> 8), byte(len(content)), kind, flags}
	return string(binary.BigEndian.AppendUint32(frame, stream)) + content
}

var (
	http2Settings = http2Frame(4, 0, 0, "")
	// http2NoWindow are settings with which the server may not send the content of any answer.
	http2NoWindow = http2Frame(4, 0, 0, "\x00\x04\x00\x00\x00\x00")
)

// http2Headers returns a request that is complete.
func http2Headers(number int, header string) string {
	return http2Frame(1, 0x4|0x1, uint32(2*number+1), header)
}

// Strangers can hold a connection only for a limited time, whatever they do.
func TestStrangersHaveLittleTime(t *testing.T) {
	const enough = 40 // rounds, which take more than an hour
	for name, test := range map[string]struct {
		nextProtocol string // empty means that there is no encryption
		sent         string
		again        func(round int) string // what is sent after 5 seconds, and then every 100; it can be nil
		neverReads   bool
	}{
		"nothing":              {},
		"start of a handshake": {sent: "\x16\x03\x01\x02\x00\x01"},
		"only a handshake":     {nextProtocol: "http/1.1"},
		"half a header":        {nextProtocol: "http/1.1", sent: "GET /v1/ping HTTP/1.1\r\nHost: db.exam"},
		"only a handshake, h2": {nextProtocol: "h2"},
		"no settings, h2":      {nextProtocol: "h2", sent: http2Preface},
		"no request, h2":       {nextProtocol: "h2", sent: http2Preface + http2Settings},
		"half a header, h2":    {nextProtocol: "h2", sent: http2Preface + http2Settings + http2Frame(1, 0x1, 1, "\x82")},
		"half a frame, h2":     {nextProtocol: "h2", sent: http2Preface + http2Settings + "\x00\x00\x09\x01"},
		"takes no refusal":     {nextProtocol: "h2", sent: http2Preface + http2NoWindow + http2Headers(0, http2Request)},
		"takes no refusal by net/http": {nextProtocol: "h2", sent: http2Preface + http2NoWindow,
			again: func(round int) string { return http2Headers(round, http2Request+forbiddenHeader) }},
		"requests with a forbidden header": {nextProtocol: "h2", sent: http2Preface + http2Settings,
			again: func(round int) string { return http2Headers(round, http2Request+forbiddenHeader) }},
		"requests without a path": {nextProtocol: "h2", sent: http2Preface + http2Settings,
			again: func(round int) string { return http2Headers(round, "\x82\x87") }},
		"never reads, h2": {nextProtocol: "h2", sent: http2Preface + http2Settings, neverReads: true,
			again: func(int) string { return http2Frame(8, 0, 0, "\x00\x00\x00\x01") }},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := prepare(t, nil)
				if test.neverReads {
					running.SendBuffer = 0
				}
				running.start(t)
				started := time.Now()
				var connection net.Conn
				if test.nextProtocol == "" {
					var err error
					if connection, err = running.Dial(t.Context(), "", ""); err != nil {
						t.Fatal(err)
					}
				} else {
					connection, _ = running.dialEncrypted(t, test.nextProtocol)
				}
				closed := make(chan struct{})
				if !test.neverReads {
					go func() {
						defer close(closed)
						answerPings(connection)
					}()
				}
				_, err := io.WriteString(connection, test.sent)
				pause := 5 * time.Second
				for round := 0; test.again != nil && err == nil && round < enough; round++ {
					select {
					case <-closed:
						err = net.ErrClosed
					case <-time.After(pause):
						_, err = io.WriteString(connection, test.again(round))
					}
					pause = 100 * time.Second
				}
				if !test.neverReads {
					<-closed
				}
				took, longest := time.Since(started), longestGreeting
				if test.neverReads {
					longest = 105 * time.Second // It notices the end only when it sends the next time.
				}
				if took > longest {
					t.Errorf("the connection was closed after %v", took)
				}
				connection.Close()
			})
		})
	}
}

// answerPings reads until the server closes the connection, or for two hours, and answers the pings of HTTP/2.
func answerPings(connection net.Conn) {
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Hour))
	for {
		header := make([]byte, 9)
		if _, err := io.ReadFull(connection, header); err != nil {
			return
		}
		content := make([]byte, int(header[0])<<16|int(header[1])<<8|int(header[2]))
		if _, err := io.ReadFull(connection, content); err != nil {
			return
		}
		if kind, flags := header[3], header[4]; kind == 6 && flags == 0 {
			io.WriteString(connection, http2Frame(6, 0x1, 0, string(content)))
		}
	}
}

func TestSlowStrangersAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		for range 3 {
			running.dialEncrypted(t, "h2")
		}
		gone, _ := running.dialEncrypted(t, "h2")
		gone.Close() // Somebody who leaves is no problem.
		running.client(t, http1).ask(t, http.MethodGet, protocol.PingPath, "")
		time.Sleep(longestGreeting + time.Minute)
		synctest.Wait()
		lines := running.logged(t, "in time")
		if len(lines) != 1 || lines[0]["count"] != 3.0 || !strings.HasPrefix(lines[0]["latest_address"].(string), "client ") {
			t.Errorf("the log says %v, want 3 connections", lines)
		}
	})
}

// Strangers who have all places cannot keep clients out for longer than their own time.
func TestClientsWaitForStrangers(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		early := running.client(t, version)
		early.ask(t, http.MethodGet, protocol.PingPath, "")
		for range strangersAtOnce {
			running.dialEncrypted(t, "h2")
		}
		time.Sleep(longestGreeting / 2)
		started := time.Now()
		early.ask(t, http.MethodGet, protocol.PingPath, "")
		if took := time.Since(started); took != 0 || running.Dialed() != 1+strangersAtOnce {
			t.Errorf("a client that was connected before waited for %v", took)
		}
		late := running.client(t, version)
		if received := late.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("ping returned %+v", received)
		}
		if took := time.Since(started); took != longestGreeting/2 {
			t.Errorf("a client got in after %v, want %v", took, longestGreeting/2)
		}
	})
}

// After the server has started again, all clients come at once.
func TestManyClientsAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		started := time.Now()
		var all sync.WaitGroup
		for range 5 * strangersAtOnce {
			client := running.client(t, http2)
			all.Go(func() {
				if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
					t.Errorf("ping returned %+v", received)
				}
			})
		}
		all.Wait()
		if took := time.Since(started); took > time.Second {
			t.Errorf("it took %v until all clients were connected", took)
		}
	})
}

// newGuardedListener has one place for strangers.
func newGuardedListener(ctx context.Context, network *testnetwork.Network) guardedListener {
	return guardedListener{
		Listener: network.Listen(),
		ctx:      ctx,
		places:   make(chan struct{}, 1),
		report:   func(kind, string) {},
		watching: new(sync.WaitGroup),
	}
}

// guardedPair returns a connection that a listener has accepted, and the client's end of it.
func guardedPair(t testing.TB, network *testnetwork.Network, listener net.Listener) (accepted, client net.Conn) {
	t.Helper()
	dialed := make(chan net.Conn, 1)
	go func() {
		connection, _ := network.Dial(t.Context(), "", "")
		dialed <- connection
	}()
	accepted, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	return accepted, <-dialed
}

func TestPlaces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := testnetwork.Network{SendBuffer: 100}
		listener := newGuardedListener(t.Context(), &network)

		// Nobody waits for a place beyond the own time.
		waiting, _ := guardedPair(t, &network, listener)
		time.Sleep(longestGreeting / 2)
		listenedTo, client := guardedPair(t, &network, listener)
		io.WriteString(client, "x")
		if _, err := listenedTo.Read(make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if _, err := waiting.Read(make([]byte, 1)); err == nil || time.Since(started) != longestGreeting/2 {
			t.Errorf("without a place, reading ended after %v with %v", time.Since(started), err)
		}
		listenedTo.Close()

		// Whoever reads after closing does not keep a place.
		for range 50 {
			closed, _ := guardedPair(t, &network, listener)
			closed.Close()
			if _, err := closed.Read(make([]byte, 1)); err == nil {
				t.Error("reading from a closed connection returned nil")
			}
		}
		if len(listener.places) != 0 {
			t.Error("a closed connection has a place")
		}
	})
}

// Strangers can open and close connections very quickly, so nothing of them may stay in memory for long.
func TestClosedConnectionsAreForgotten(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := prepare(t, nil)
		connections := make(chan weak.Pointer[guardedConnection], 1)
		running.server.routes["/wait"] = map[string]route{http.MethodGet: {answer: func(exchange *exchange, _ names) error {
			connections <- weak.Make(connectionOf(exchange.request))
			<-exchange.request.Context().Done()
			return nil
		}}}
		running.start(t)
		go running.client(t, version).send(newRequest(t, http.MethodGet, "/wait", nil))
		connection := <-connections
		running.Interrupt()
		time.Sleep(longestGreeting + time.Second) // Go can keep a timer that was stopped until its time is over.
		synctest.Wait()
		runtime.GC()
		runtime.GC() // What is in a sync.Pool goes only now.
		if connection.Value() != nil {
			t.Error("a closed connection is still in memory")
		}
	})
}

// A request can come in the same moment in which the time is over. Then the connection is either closed or not, but it must
// not be closed after the request was noticed.
func TestLimitsAtTheLastMoment(t *testing.T) {
	for name, test := range map[string]struct {
		wait   time.Duration
		notice func(connection *guardedConnection)
		// longest is how long the connection stays open after that.
		longest time.Duration
	}{
		"password": {longestGreeting, func(connection *guardedConnection) { connection.trust() }, 24 * time.Hour},
		"request": {longestIdle, func(connection *guardedConnection) {
			connection.setIdle(false)
		}, 24 * time.Hour},
		"short request": {longestIdle, func(connection *guardedConnection) {
			connection.setIdle(false)
			connection.setIdle(true)
		}, longestIdle},
		// With HTTP/2, a request can be over before the server looks at its password.
		"password of a cancelled request": {longestGreeting, func(connection *guardedConnection) {
			connection.setIdle(true)
			connection.trust()
		}, longestIdle},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				network := testnetwork.Network{SendBuffer: 100}
				listener := newGuardedListener(ctx, &network)
				open := 0
				for range 500 {
					accepted, _ := guardedPair(t, &network, listener)
					connection := accepted.(*guardedConnection)
					if test.wait == longestIdle {
						connection.trust()
						connection.setIdle(true)
					}
					time.Sleep(test.wait)
					test.notice(connection)
					if connection.ctx.Err() != nil {
						continue
					}
					open++
					time.Sleep(test.longest - time.Second)
					if connection.ctx.Err() != nil {
						t.Fatal("the connection was closed too early")
					}
					time.Sleep(2 * time.Second)
					if closed := connection.ctx.Err() != nil; closed != (test.longest == longestIdle) {
						t.Fatalf("the connection is closed: %t", closed)
					}
					connection.Close()
				}
				t.Logf("%d of 500 connections stayed open", open)
			})
		})
	}
}

func TestStrangersWhoLeaveAtTheLastMoment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := testnetwork.Network{SendBuffer: 100}
		listener := newGuardedListener(t.Context(), &network)
		var reports atomic.Int64
		listener.report = func(kind kind, _ string) {
			if kind == slowStranger {
				reports.Add(1)
			}
		}
		const strangers = 500
		for range strangers {
			connection, client := guardedPair(t, &network, listener)
			io.WriteString(client, "x")
			if _, err := connection.Read(make([]byte, 1)); err != nil {
				t.Fatal(err)
			}
			time.Sleep(longestGreeting)
			connection.Close()
		}
		synctest.Wait()
		if count := reports.Load(); count != strangers {
			t.Errorf("%d strangers were reported %d times", strangers, count)
		}
	})
}

func TestStrangersWhoLeaveAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		for range 3 { // A health check that only connects
			connection, err := running.Dial(t.Context(), "", "")
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			connection.Close()
		}
		running.client(t, http1).ask(t, http.MethodGet, protocol.PingPath, "")
		guessing := running.client(t, http1)
		guessing.password = "wrong"
		guessing.ask(t, http.MethodGet, protocol.PingPath, "")
		for range 2 {
			stranger, plain := running.dialEncrypted(t, "h2")
			io.WriteString(stranger, http2Preface+http2NoWindow+http2Headers(0, http2Request+forbiddenHeader))
			synctest.Wait()
			plain.Close()
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if lines := running.logged(t, "before"); len(lines) != 1 || lines[0]["count"] != 2.0 || lines[0]["latest_address"] != "client 7" {
			t.Errorf("the log says %v, want 2 connections", lines)
		}
		if lines := running.logged(t, "in time"); len(lines) != 0 {
			t.Errorf("the log says %v about strangers who left early", lines)
		}

		running.dialEncrypted(t, "h2")
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if lines := running.logged(t, "before"); len(lines) != 1 {
			t.Errorf("the log says %v, but the server has closed the last connection", lines)
		}
	})
}

// slowlyClosed is closed at once, but the first call of Close returns only after Serve, or after a while.
type slowlyClosed struct {
	net.Conn
	called   atomic.Bool
	listener *slowlyClosing
}

func (c *slowlyClosed) Close() error {
	c.listener.closing.Add(1)
	defer c.listener.closing.Add(-1)
	err := c.Conn.Close()
	if !c.called.Swap(true) {
		// net/http can hold a mutex meanwhile, and time does not go on in a bubble when somebody waits for a mutex.
		for step := 0; step < 200_000 && !c.listener.served.Load(); step++ {
			runtime.Gosched()
		}
	}
	return err
}

type slowlyClosing struct {
	net.Listener
	closing atomic.Int64
	served  atomic.Bool
}

func (l *slowlyClosing) Accept() (net.Conn, error) {
	connection, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &slowlyClosed{Conn: connection, listener: l}, nil
}

func TestStoppingWaitsForClosing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := prepare(t, nil)
		ctx, cancel := context.WithCancel(t.Context())
		listener, ended := &slowlyClosing{Listener: running.Listen()}, make(chan error, 1)
		go func() { ended <- running.server.Serve(ctx, listener) }()
		for range 3 {
			running.dialEncrypted(t, "h2")
		}
		cancel()
		err := <-ended
		count := listener.closing.Load()
		listener.served.Store(true)
		if err != nil {
			t.Error(err)
		}
		if count != 0 {
			t.Errorf("Serve returned while %d connections were being closed", count)
		}
	})
}

// The server would reserve memory for the whole frame before the rest of it arrives.
func TestLargeFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stranger, _ := started(t, nil).dialEncrypted(t, "h2")
		go io.WriteString(stranger, http2Preface+http2Settings+"\x00\x40\x01\x20\x00\x00\x00\x00\x00")
		expectEnd(t, "a frame above 16 KB", stranger, 0, 2*time.Second)
	})
}

// This client has the password and answers each ping, but does not let the server send what net/http answers itself.
func TestClientWhoTakesNoAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, _ := started(t, nil).dialEncrypted(t, "h2")
		request := newRequest(t, http.MethodGet, "/", nil)
		request.SetBasicAuth("", testPassword)
		credentials := request.Header.Get("Authorization")
		withPassword := http2Request + "\x0f\x08" + string([]byte{byte(len(credentials))}) + credentials
		started := time.Now()
		// GET / is answered with an error, which this client does not take either.
		go io.WriteString(client, http2Preface+http2NoWindow+http2Headers(0, withPassword)+http2Frame(3, 0, 1, "\x00\x00\x00\x08")+
			http2Headers(1, withPassword+forbiddenHeader))
		answerPings(client)
		if took := time.Since(started); took < longestIdle || took > longestGreeting+longestIdle+2*time.Second {
			t.Errorf("the connection was closed after %v", took)
		}
	})
}

func TestStoppingWithWaitingConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		for range strangersAtOnce {
			running.dialEncrypted(t, "h2")
		}
		for range 10 {
			waiting, err := running.Dial(t.Context(), "", "")
			if err != nil {
				t.Fatal(err)
			}
			defer waiting.Close()
		}
		synctest.Wait()
		started := time.Now()
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		if took := time.Since(started); took > stoppingTime {
			t.Errorf("stopping took %v", took)
		}
	})
}

// The strangers in this test do not let the server send its answers, so it has to keep all of their requests.
func TestMemoryOfStrangers(t *testing.T) {
	// Each field takes one byte, because the first request has put it into the table of the connection.
	var definitions, references strings.Builder
	for number := range 110 {
		fmt.Fprintf(&definitions, "\x40\x02%c%c\x00", 'a'+number/26, 'a'+number%26)
	}
	for number := range 240 {
		if place := 62 + number%110; place < 127 {
			references.WriteByte(byte(0x80 | place))
		} else {
			references.WriteString("\xff" + string([]byte{byte(place - 127)}))
		}
	}
	longCookie := "\x60\x7f" + string(binary.AppendUvarint(nil, 4000-127)) + strings.Repeat("a", 4000)
	var bodies strings.Builder
	for number := range 60 {
		bodies.WriteString(http2Frame(0, 0, uint32(2*number+1), strings.Repeat("x", 16_000)))
	}
	for name, test := range map[string]struct{ first, others, end string }{
		"many small fields": {definitions.String(), references.String(), ""},
		"long cookies":      {longCookie, "\xbe\xbe", ""},
		"too long cookies":  {longCookie, strings.Repeat("\xbe", 14), ""},
		"bodies":            {longCookie, "\xbe\xbe", bodies.String()},
	} {
		sent := http2Preface + http2NoWindow
		for number := range requestsPerConnection {
			fields := test.others
			if number == 0 {
				fields = test.first
			}
			// Without the flag for the end, there is a body.
			sent += http2Frame(1, 0x4, uint32(2*number+1), http2Request+forbiddenHeader+fields)
		}
		content := []byte(sent + test.end)
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := started(t, nil)
				before := memoryInUse()
				const more = 5
				for range strangersAtOnce + more {
					plain, err := running.Dial(t.Context(), "", "")
					if err != nil {
						t.Fatal(err)
					}
					defer plain.Close()
					go func() {
						stranger := encrypt(plain, running.authorities, "h2")
						if err := stranger.Handshake(); err == nil {
							go stranger.Write(content)
							answerPings(stranger)
						}
					}()
				}
				synctest.Wait()
				used, requests := memoryInUse()-before, runningHandlers()
				t.Logf("%d requests use %d MB", requests, used>>20)
				if requests < strangersAtOnce*requestsPerConnection/2 || requests > strangersAtOnce*requestsPerConnection {
					t.Errorf("the server has %d requests at the same time", requests)
				}
				if used > 200<<20 {
					t.Errorf("strangers use %d MB", used>>20)
				}
				time.Sleep(longestGreeting)
				synctest.Wait()
				if left := memoryInUse() - before; left > 20<<20 {
					t.Errorf("%d MB are still in use after the strangers had to leave", left>>20)
				}
			})
		})
	}
}

// runningHandlers returns how many requests of HTTP/2 are not answered yet.
func runningHandlers() int {
	stacks := make([]byte, 64<<20)
	return strings.Count(string(stacks[:runtime.Stack(stacks, true)]), "http2.(*serverConn).runHandler(")
}

func memoryInUse() int64 {
	runtime.GC()
	runtime.GC() // What is in a sync.Pool goes only now.
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	return int64(memory.HeapAlloc + memory.StackInuse)
}
