package replication

import (
	"crypto/ed25519"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/big"
	"time"
)

// minimumKeyLength is the length of crypto/rand.Text, which nobody can guess.
const minimumKeyLength = 26

// role is what a side does. Each has its own key pair, so that a message from one side cannot be sent back to it.
type role string

const (
	mainCopy   role = "main copy"
	backupCopy role = "backup"
)

func serverTLS(key string) (*tls.Config, error) {
	return tlsConfig(key, mainCopy, backupCopy)
}

func clientTLS(key string) (*tls.Config, error) {
	return tlsConfig(key, backupCopy, mainCopy)
}

// tlsConfig returns the settings for one side, which accepts nobody but the other role with the same key.
func tlsConfig(key string, own, other role) (*tls.Config, error) {
	if len(key) < minimumKeyLength {
		return nil, fmt.Errorf("the key has %d characters and needs at least %d", len(key), minimumKeyLength)
	}
	ownKey, ownErr := privateKey(key, own)
	otherKey, otherErr := privateKey(key, other)
	if err := errors.Join(ownErr, otherErr); err != nil {
		return nil, err
	}
	certificate, err := certificateFor(ownKey)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{"http/1.1"},
		Certificates: []tls.Certificate{certificate},
		ClientAuth:   tls.RequireAnyClientCert,
		// This switches off the check whether an authority has signed the certificate, because there is none here.
		// VerifyConnection checks instead that the other side has the only key that is accepted.
		InsecureSkipVerify:     true,
		VerifyConnection:       acceptOnly(otherKey.Public().(ed25519.PublicKey)),
		SessionTicketsDisabled: true,
	}, nil
}

// privateKey derives the key of a role from the shared key, so that both sides know it without exchanging anything.
func privateKey(key string, owner role) (ed25519.PrivateKey, error) {
	seed, err := hkdf.Key(sha256.New, []byte(key), nil, "opendiv-db replication 1 "+string(owner), ed25519.SeedSize)
	if err != nil {
		return nil, fmt.Errorf("deriving key of the %s: %w", owner, err)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// certificateFor returns a certificate that has nothing in it but the public key. Nobody looks at the rest.
func certificateFor(key ed25519.PrivateKey) (tls.Certificate, error) {
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Unix(0, 0), NotAfter: time.Unix(1<<32, 0)}
	encoded, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("creating certificate: %w", err)
	}
	return tls.Certificate{Certificate: [][]byte{encoded}, PrivateKey: key}, nil
}

func acceptOnly(accepted ed25519.PublicKey) func(state tls.ConnectionState) error {
	return func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 || !accepted.Equal(state.PeerCertificates[0].PublicKey) {
			return ErrWrongKey
		}
		return nil
	}
}
