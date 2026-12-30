//go:debug x509usefallbackroots=1

package client

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/internal/testnetwork"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

// The server must not see the password if the client cannot be sure that it is the right server.
func TestUntrustedServers(t *testing.T) {
	is := func(want any) func(err error) bool {
		return func(err error) bool { return errors.As(err, want) }
	}
	for name, test := range map[string]struct {
		change   func(running *setup)
		web      func(web *http.Server)
		expected func(err error) bool
		text     string
	}{
		"unknown CA": {
			change:   func(running *setup) { running.certificate, _ = testnetwork.Certificate(t, "db.example") },
			expected: is(new(x509.UnknownAuthorityError)),
			text:     "unknown authority",
		},
		"CA unknown to the system": {
			change:   func(running *setup) { running.config.CAFile = "" },
			expected: is(new(x509.UnknownAuthorityError)),
			text:     "unknown authority",
		},
		"wrong name": {
			change:   func(running *setup) { running.config.Address = "other.example:7500" },
			expected: is(new(x509.HostnameError)),
			text:     "valid for db.example, not other.example",
		},
		"expired": {
			change:   func(*setup) { time.Sleep(11 * 365 * 24 * time.Hour) },
			expected: is(new(x509.CertificateInvalidError)),
			text:     "expired",
		},
		"TLS 1.2": {
			web:  func(web *http.Server) { web.TLSConfig.MaxVersion = tls.VersionTLS12 },
			text: "protocol version",
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				requests := 0
				running := newSetup(t)
				if test.change != nil {
					test.change(running)
				}
				running.serveForeign(t, func(http.ResponseWriter, *http.Request) { requests++ }, test.web)
				err := running.open(t).ping(t.Context())
				if err == nil || !strings.Contains(err.Error(), test.text) || test.expected != nil && !test.expected(err) {
					t.Errorf("the client returned %v, want %q", err, test.text)
				}
				synctest.Wait()
				if requests != 0 {
					t.Errorf("the server got %d requests", requests)
				}
			})
		})
	}
}

func TestUnencryptedServer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := newSetup(t)
		listener, received := running.Listen(), make(chan string, 1)
		go func() {
			connection, err := listener.Accept()
			if err != nil {
				t.Error(err)
				return
			}
			defer connection.Close()
			buffer := make([]byte, 10_000)
			count, _ := connection.Read(buffer)
			received <- string(buffer[:count])
			_, _ = connection.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
		}()
		if err := running.open(t).ping(t.Context()); err == nil || !strings.Contains(err.Error(), "TLS") {
			t.Errorf("the client returned %v", err)
		}
		if first := <-received; !strings.HasPrefix(first, "\x16\x03") {
			t.Errorf("the client did not start with TLS, but with %q", first)
		}
	})
}

func TestWrongPassword(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		for _, password := range []string{"", "wrong", testPassword + " "} {
			running.config.Password = password
			database := running.open(t)
			errs := everyMethod(t.Context(), database)
			errs["connecting"] = database.ping(t.Context())
			_, errs["large document"] = database.Collection("Fruits").Write(t.Context(), "apple", strings.Repeat("x", 5<<20))
			for name, err := range errs {
				if !errors.Is(err, ErrWrongPassword) {
					t.Errorf("%s with the password %q returned %v, want ErrWrongPassword", name, password, err)
				}
			}
		}
	})
}

// issued returns a certificate for db.example from an authority of its own, and the certificate of the authority.
func issued(t *testing.T) (certificate, authority tls.Certificate) {
	t.Helper()
	sign := func(template, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (tls.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if parentKey == nil {
			parentKey = key
		}
		template.NotBefore, template.NotAfter = time.Now(), time.Now().AddDate(1, 0, 0)
		encoded, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), parentKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{encoded}, PrivateKey: key}, key
	}
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test CA"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	authority, authorityKey := sign(root, root, nil)
	certificate, _ = sign(&x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{"db.example"}}, root, authorityKey)
	return certificate, authority
}

func TestOwnAuthority(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		running.stop()
		var authority tls.Certificate
		running.certificate, authority = issued(t)
		running.config.CAFile = caFile(t, authority)
		running.serve(t, running.database)
		if err := running.open(t).ping(t.Context()); err != nil {
			t.Error(err)
		}
	})
}

// systemCertificate returns a certificate that the system trusts, as far as this test program can see. The authorities can be
// set only once in a program. It is called in a bubble, and all bubbles start at the same time, so the certificate is valid in
// each of them.
var systemCertificate = sync.OnceValue(func() tls.Certificate {
	certificate, authorities := testnetwork.Certificate(noTest{}, "db.example")
	x509.SetFallbackRoots(authorities)
	return certificate
})

// noTest is for what outlives a test.
type noTest struct{ testing.TB }

func (noTest) Helper()           {}
func (noTest) Fatal(args ...any) { panic(fmt.Sprint(args...)) }

func TestAuthoritiesOfSystem(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		running := started(t)
		running.stop()
		running.certificate = systemCertificate()
		running.config.CAFile = ""
		running.serve(t, running.database)
		if err := running.open(t).ping(t.Context()); err != nil {
			t.Error(err)
		}
		// With CAFile, those of the system do not count.
		running.config.CAFile = newSetup(t).config.CAFile
		if err := running.open(t).ping(t.Context()); !errors.As(err, new(x509.UnknownAuthorityError)) {
			t.Errorf("with a CAFile, the client returned %v", err)
		}
	})
}

func TestBrokenCAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ca.crt")
	config := Config{Address: testAddress, Password: testPassword, CAFile: path}
	if _, err := Connect(t.Context(), config); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("without the file, Connect returned %v", err)
	}
	if err := os.WriteFile(path, []byte("no certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Connect(t.Context(), config); err == nil || !strings.Contains(err.Error(), "no certificate in "+path) {
		t.Errorf("with something else in the file, Connect returned %v", err)
	}
}

// This is the only test here with real connections.
func TestConnect(t *testing.T) {
	certificate, _ := testnetwork.Certificate(t, "localhost")
	database, err := opendivdb.Open(opendivdb.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	closeAtEnd(t, database)
	running, err := server.New(database, server.Config{Password: testPassword, Certificate: certificate})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- running.Serve(ctx, listener) }()

	config := Config{Address: fmt.Sprintf("localhost:%d", listener.Addr().(*net.TCPAddr).Port), Password: testPassword, CAFile: caFile(t, certificate)}
	connected, err := Connect(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := connected.Collection("Fruits").Write(t.Context(), "apple", 1); err != nil {
		t.Error(err)
	}
	if err := connected.Close(); err != nil {
		t.Error(err)
	}
	wrong := config
	wrong.Password = "wrong"
	if connected, err := Connect(t.Context(), wrong); !errors.Is(err, ErrWrongPassword) || connected != nil {
		t.Errorf("with a wrong password, Connect returned %v", err)
	}
	cancel()
	if err := <-ended; err != nil {
		t.Error(err)
	}
	if connected, err := Connect(t.Context(), config); !errors.Is(err, syscall.ECONNREFUSED) || connected != nil || !strings.Contains(err.Error(), config.Address) {
		t.Errorf("without a server, Connect returned %v", err)
	}
}

// Everybody who can change the environment of a program could otherwise see where it connects to.
func TestProxyOfEnvironmentIsNotUsed(t *testing.T) {
	t.Setenv("HTTPS_PROXY", "http://proxy.example:3128")
	var dialed []string
	refused := errors.New("refused")
	database, err := open(Config{Address: testAddress, Password: testPassword}, func(_ context.Context, _, address string) (net.Conn, error) {
		dialed = append(dialed, address)
		return nil, refused
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if err := database.ping(t.Context()); !errors.Is(err, refused) || len(dialed) != 1 || dialed[0] != testAddress {
		t.Errorf("the client connected to %q: %v", dialed, err)
	}
}

func TestSecretsAreNotPrinted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const content = "content-of-a-document"
		running := newSetup(t) // There is no server.
		database := running.open(t)
		fruits := database.Collection("Fruits")
		printed := make(map[string]string)
		for name, value := range map[string]any{
			"config": running.config, "pointer to config": &running.config, "database": database,
			"config in a struct": struct{ Config Config }{running.config},
			"collection":         fruits, "query": fruits.Limit(1),
		} {
			for _, verb := range "vtbcoOdqxXUeEfFgGs" { // The comment of Config names the two others.
				for _, flags := range []string{"%", "%+", "%#", "% "} {
					printed[name+" with "+flags+string(verb)] = fmt.Sprintf(flags+string(verb), value)
				}
			}
		}
		for _, verb := range []string{"%v", "%#v", "%d", "%x"} {
			if text := printed["config with "+verb]; !strings.Contains(text, testAddress) || !strings.Contains(text, running.config.CAFile) {
				t.Errorf("the configuration is printed as %q", text)
			}
		}
		previous := opendivdb.Document{ID: "apple", Data: []byte(`{"F":"` + content + `"}`)}
		_, err := fruits.Write(t.Context(), "apple", content)
		printed["Write"] = err.Error()
		_, err = fruits.WriteIfUnchanged(t.Context(), "apple", previous, content)
		printed["WriteIfUnchanged"] = err.Error()
		_, err = fruits.OrderBy("F", opendivdb.Ascending).After(previous).Documents(t.Context())
		printed["After"] = err.Error()
		foreignAnswer := foreign(t, func(writer http.ResponseWriter, request *http.Request) {
			_, password, _ := request.BasicAuth()
			_, _ = writer.Write([]byte(password + content))
		}, nil)
		_, err = foreignAnswer.open(t).Collection("Fruits").Document(t.Context(), "apple")
		printed["answer that repeats the password"] = err.Error()
		for name, text := range printed {
			if strings.Contains(text, testPassword) || strings.Contains(text, fmt.Sprintf("%x", testPassword)) || strings.Contains(text, content) {
				t.Errorf("%s has a secret: %s", name, text)
			}
		}
	})
}
