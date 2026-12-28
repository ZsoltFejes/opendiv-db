package server

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ZsoltFejes/opendiv-db/v3/internal/protocol"
)

func TestPasswordIsNeeded(t *testing.T) {
	eachVersion(t, func(t *testing.T, version string) {
		running := started(t, nil)
		running.write(t, "Fruits", "apple", 1)
		client := running.client(t, version)
		client.password = ""
		var refusals []answer
		ask := func(request *http.Request) {
			t.Helper()
			received, err := client.send(request)
			if err != nil {
				t.Fatalf("%s %s: %v", request.Method, request.URL, err)
			}
			refusals = append(refusals, received)
		}
		for _, credentials := range []func(request *http.Request){
			func(*http.Request) {},
			func(request *http.Request) { request.SetBasicAuth("", "") },
			func(request *http.Request) { request.SetBasicAuth("", testPassword+"!") },
			func(request *http.Request) { request.SetBasicAuth("", testPassword[1:]) },
			func(request *http.Request) { request.SetBasicAuth(testPassword, "") },
			func(request *http.Request) { request.SetBasicAuth("admin", testPassword) },
			func(request *http.Request) { request.Header.Set("Authorization", "Bearer "+testPassword) },
			func(request *http.Request) { request.Header.Set("Authorization", testPassword) },
		} {
			request := newRequest(t, http.MethodPut, documentTarget("Fruits", "apple"), strings.NewReader("2"))
			credentials(request)
			ask(request)
		}
		for _, target := range []string{
			protocol.PingPath, protocol.CollectionsPath, documentTarget("Fruits", "apple"), documentTarget("", "\xff"),
			queryTarget("Fruits"), protocol.SubscribePath, "/", "/v1", "/v2/ping", "//v1/ping", protocol.PingPath + "?%zz",
		} {
			for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodPost, http.MethodDelete, http.MethodOptions, "UNKNOWN"} {
				ask(newRequest(t, method, target, strings.NewReader("2")))
			}
		}
		everything := newRequest(t, http.MethodOptions, "", nil)
		everything.URL.Opaque = "*"
		ask(everything)

		expectProblem(t, "no password", refusals[0], http.StatusUnauthorized, protocol.ErrWrongPassword)
		if scheme := refusals[0].header.Get("WWW-Authenticate"); !strings.HasPrefix(scheme, "Basic ") {
			t.Errorf("WWW-Authenticate is %q", scheme)
		}
		for number, refusal := range refusals {
			if !reflect.DeepEqual(refusal, refusals[0]) {
				t.Fatalf("refusal %d is %+v, and the first one is %+v", number, refusal, refusals[0])
			}
		}
		running.expectData(t, "Fruits", "apple", "1")

		client.password = testPassword
		if received := client.ask(t, http.MethodGet, protocol.PingPath, ""); received.status != http.StatusNoContent {
			t.Errorf("with the password, ping returned %+v", received)
		}
	})
}

// A stranger gets the answer without sending the body that was announced, and cannot use the connection for anything else.
func TestRefusalDoesNotWaitForBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		for name, request := range map[string]string{
			"length":   "PUT /v1/document HTTP/1.1\r\nHost: db.example\r\nContent-Length: 1000\r\n\r\n",
			"chunked":  "PUT /v1/document HTTP/1.1\r\nHost: db.example\r\nTransfer-Encoding: chunked\r\n\r\n",
			"continue": "PUT /v1/document HTTP/1.1\r\nHost: db.example\r\nContent-Length: 1000\r\nExpect: 100-continue\r\n\r\n",
			"no body":  "GET /v1/ping HTTP/1.1\r\nHost: db.example\r\n\r\n",
			"HTTP/1.0": "GET /v1/ping HTTP/1.0\r\nConnection: keep-alive\r\n\r\n",
		} {
			stranger, _ := running.dialEncrypted(t, "http/1.1")
			if _, err := io.WriteString(stranger, request); err != nil {
				t.Fatal(err)
			}
			started := time.Now()
			lines := bufio.NewReader(stranger)
			first, err := lines.ReadString('\n')
			if err != nil || !strings.Contains(first, " 401 ") || time.Since(started) != 0 {
				t.Errorf("%s: after %v, the answer starts with %q, %v", name, time.Since(started), first, err)
			}
			expectEnd(t, name, lines, 0, time.Second)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		stranger := running.client(t, http2)
		stranger.password = "wrong"
		body, unfinished := io.Pipe()
		defer unfinished.Close()
		started := time.Now()
		received, err := stranger.send(newRequest(t, http.MethodPut, documentTarget("Fruits", "apple"), body))
		if err != nil || received.status != http.StatusUnauthorized || time.Since(started) != 0 {
			t.Errorf("after %v, the answer is %+v, %v", time.Since(started), received, err)
		}
		time.Sleep(2 * time.Second)
		if _, err := stranger.send(newRequest(t, http.MethodGet, protocol.PingPath, nil)); err != nil || running.Dialed() != 2 {
			t.Errorf("there were %d connections, want another one for the second request (%v)", running.Dialed(), err)
		}
	})
}

func TestEncryptionIsNeeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		for version, accepted := range map[uint16]bool{tls.VersionTLS12: false, tls.VersionTLS13: true} {
			plain, err := running.Dial(t.Context(), "", "")
			if err != nil {
				t.Fatal(err)
			}
			defer plain.Close()
			config := &tls.Config{RootCAs: running.authorities, ServerName: "db.example", MinVersion: version, MaxVersion: version}
			if err := tls.Client(plain, config).HandshakeContext(t.Context()); (err == nil) != accepted {
				t.Errorf("%s: %v", tls.VersionName(version), err)
			}
		}
		plain, err := running.Dial(t.Context(), "", "")
		if err != nil {
			t.Fatal(err)
		}
		request := newRequest(t, http.MethodGet, protocol.PingPath, nil)
		request.SetBasicAuth("", testPassword)
		go request.Write(plain)
		received, _ := io.ReadAll(plain)
		if !strings.HasPrefix(string(received), "HTTP/1.0 400 ") {
			t.Errorf("without encryption, the server answered %q", received)
		}
	})
}

func TestWrongPasswordsAreLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		guess := func(count int) (latest string) {
			for number := range count {
				stranger := running.client(t, http1)
				stranger.password = fmt.Sprintf("wrong password %d", number)
				stranger.ask(t, http.MethodGet, protocol.PingPath, "")
			}
			return fmt.Sprintf("client %d", running.Dialed())
		}
		expect := func(when string, want ...any) {
			t.Helper()
			synctest.Wait()
			var got []any
			for _, line := range running.logged(t, "password") {
				got = append(got, line["count"], line["latest_address"])
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: the log has %v, want %v", when, got, want)
			}
		}
		expect("at first")
		guess(60)
		time.Sleep(30 * time.Second)
		first := guess(40)
		expect("before the minute is over")
		time.Sleep(30 * time.Second)
		expect("after a minute", 100.0, first)
		time.Sleep(time.Hour)
		expect("after a quiet hour", 100.0, first)
		second := guess(2)
		time.Sleep(time.Minute)
		expect("after two more", 100.0, first, 2.0, second)
		third := guess(3)
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		expect("at the end", 100.0, first, 2.0, second, 3.0, third)
		if log := running.log.String(); strings.Contains(log, "wrong password 1") {
			t.Errorf("a password is in the log:\n%s", log)
		}
	})
}

// There is never more than one line within a minute, also if the attempts do not stop.
func TestManyWrongPasswords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t, nil)
		stranger := running.client(t, http2)
		stranger.password = "wrong"
		const attempts = 200
		for range attempts {
			stranger.ask(t, http.MethodGet, protocol.PingPath, "")
			time.Sleep(3500 * time.Millisecond)
		}
		if err := running.stop(); err != nil {
			t.Error(err)
		}
		lines, all := running.logged(t, "password"), 0
		var latest time.Time
		for number, line := range lines {
			all += int(line["count"].(float64))
			written, err := time.Parse(time.RFC3339Nano, line["time"].(string))
			if err != nil {
				t.Fatal(err)
			}
			// The last line is written when the server stops.
			if number < len(lines)-1 && written.Sub(latest) < time.Minute {
				t.Errorf("line %d came %v after the one before", number, written.Sub(latest))
			}
			latest = written
		}
		if all != attempts || len(lines) < 10 {
			t.Errorf("%d lines have %d attempts, want %d", len(lines), all, attempts)
		}
	})
}
