package replication

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
)

const testKey = "a key that is long enough, only for tests"

func TestKeyLength(t *testing.T) {
	for length, valid := range map[int]bool{0: false, 25: false, 26: true, 200: true} {
		key := strings.Repeat("k", length)
		for role, configure := range map[string]func(key string) (*tls.Config, error){"server": serverTLS, "client": clientTLS} {
			if _, err := configure(key); (err == nil) != valid {
				t.Errorf("%s: a key with %d characters returned %v", role, length, err)
			}
		}
	}
}

// exchange sends a byte from the server to the client and returns the errors of both sides.
func exchange(server, client *tls.Config) (serverErr, clientErr error) {
	serverSide, clientSide := net.Pipe()
	ended := make(chan error, 1)
	go func() {
		connection := tls.Server(serverSide, server)
		_, err := connection.Write([]byte{1})
		ended <- errors.Join(err, serverSide.Close())
	}()
	_, clientErr = io.ReadFull(tls.Client(clientSide, client), make([]byte, 1))
	clientSide.Close()
	return <-ended, clientErr
}

func TestOnlyTheOtherRoleIsAccepted(t *testing.T) {
	configure := func(create func(key string) (*tls.Config, error), key string) *tls.Config {
		t.Helper()
		config, err := create(key)
		if err != nil {
			t.Fatal(err)
		}
		return config
	}
	server, client := configure(serverTLS, testKey), configure(clientTLS, testKey)
	if serverErr, clientErr := exchange(server, client); serverErr != nil || clientErr != nil {
		t.Errorf("with the same key: server %v, client %v", serverErr, clientErr)
	}

	withoutCertificate := client.Clone()
	withoutCertificate.Certificates = nil
	olderVersion := client.Clone()
	olderVersion.MinVersion, olderVersion.MaxVersion = tls.VersionTLS12, tls.VersionTLS12
	backupAsServer := client.Clone()
	backupAsServer.ClientAuth = tls.RequireAnyClientCert
	careless := func(config *tls.Config) *tls.Config {
		config = config.Clone()
		config.VerifyConnection = nil
		return config
	}
	for name, test := range map[string]struct {
		server, client           *tls.Config
		wrongServer, wrongClient bool // which side has to notice the other one
	}{
		"client with another key":     {server, careless(configure(clientTLS, testKey+"!")), false, true},
		"client without certificate":  {server, careless(withoutCertificate), false, true},
		"client with the server's":    {server, careless(server), false, true},
		"client with an older TLS":    {server, olderVersion, false, true},
		"server with another key":     {careless(configure(serverTLS, testKey+"!")), client, true, false},
		"backup in place of a server": {careless(backupAsServer), client, true, false},
	} {
		serverErr, clientErr := exchange(test.server, test.client)
		if test.wrongClient && serverErr == nil {
			t.Errorf("%s: the server accepted it", name)
		}
		if test.wrongServer && !errors.Is(clientErr, ErrWrongKey) {
			t.Errorf("%s: the client got %v, want ErrWrongKey", name, clientErr)
		}
	}
}
