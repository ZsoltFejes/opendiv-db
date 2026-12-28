package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	certificateFileName = "server.crt"
	keyFileName         = "server.key"
	// unfinishedEnding tells files that are not finished from copies that somebody made.
	unfinishedEnding = ".unfinished"

	folderPermissions = 0o755
	// certificatePermissions let everybody copy the certificate to the clients. It is not secret.
	certificatePermissions = 0o644
	keyPermissions         = 0o600

	yearsValid = 10
	// clockDifference is how far the clock of a client may be behind when the certificate is created.
	clockDifference = 24 * time.Hour
)

// serverCertificate returns the own certificate if the settings name one, and the self-signed one with its file otherwise.
func (s settings) serverCertificate() (certificate tls.Certificate, selfSignedFile string, err error) {
	switch {
	case s.certificate != "" && s.certificateKey != "":
		certificate, err = ownCertificate(s.certificate, s.certificateKey)
		return certificate, "", err
	case s.certificate != "" || s.certificateKey != "":
		return tls.Certificate{}, "", errors.New("only one of certificate and certificate_key is set, and both are needed")
	case s.selfSignedFolder == "":
		return tls.Certificate{}, "", errors.New("there is no certificate. Set certificate and certificate_key, or self_signed_folder to have one created there")
	case liesInside(s.selfSignedFolder, s.database.path):
		return tls.Certificate{}, "", errors.New("self_signed_folder is in the folder of the database (database.path), where it would be a collection")
	}
	return selfSigned(s.selfSignedFolder, s.serverNames)
}

func ownCertificate(certificateFile, keyFile string) (tls.Certificate, error) {
	encodedCertificate, err := readFile("certificate", certificateFile)
	if err != nil {
		return tls.Certificate{}, err
	}
	encodedKey, err := readFile("certificate_key", keyFile)
	if err != nil {
		return tls.Certificate{}, err
	}
	certificate, err := tls.X509KeyPair(encodedCertificate, encodedKey)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("the files named in certificate and certificate_key cannot be used. "+
			"The certificate of the server must be the first in its file, and certificate_key must be the key for it: %w", err)
	}
	return certificate, nil
}

// selfSigned returns the certificate in folder and the file that has it. It is created if there is none, for the names of this
// computer and names, and then stays the same, because the clients have to trust it. The files are never changed.
func selfSigned(folder string, names []string) (certificate tls.Certificate, file string, err error) {
	for _, name := range names {
		if !validServerName(name) {
			return tls.Certificate{}, "", fmt.Errorf("%q in server_names is neither a name such as db.example nor an IP address. "+
				"It must not have a port, and other letters than a to z must be written in the form that starts with xn--", name)
		}
	}
	files := certificateFiles{certificate: filepath.Join(folder, certificateFileName), key: filepath.Join(folder, keyFileName)}
	if err := files.ensure(names); err != nil {
		return tls.Certificate{}, "", fmt.Errorf("certificate in self_signed_folder: %w", err)
	}
	certificate, err = files.load(names)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("certificate in self_signed_folder: %w", err)
	}
	return certificate, files.certificate, nil
}

// certificateFiles are the two files of a self-signed certificate.
type certificateFiles struct {
	certificate string
	key         string
}

// ensure creates the files if neither exists. The key comes first and the certificate second, so this looks for them in the
// other order: if another program creates them meanwhile, a certificate without a key is never seen.
func (f certificateFiles) ensure(names []string) error {
	certificateExists, err := exists(f.certificate)
	if err != nil {
		return err
	}
	keyExists, err := exists(f.key)
	if err != nil {
		return err
	}
	switch {
	case certificateExists && keyExists:
		return nil
	case certificateExists:
		return missingFile(f.key, f.certificate)
	case keyExists:
		return f.finish()
	}
	return f.create(names)
}

func missingFile(missing, other string) error {
	return fmt.Errorf("%s is missing and %s is there. Bring the missing file back, or delete the other one to get a new certificate", missing, other)
}

// create writes both files completely under other names first and then links them to their names, which never replaces a file.
// If it is interrupted between the two links, the certificate stays there under its other name for finish.
func (f certificateFiles) create(names []string) error {
	if err := os.MkdirAll(filepath.Dir(f.certificate), folderPermissions); err != nil {
		return err
	}
	machine, err := os.Hostname()
	if err != nil {
		return err
	}
	certificate, key, err := newCertificate(append(ownNames(machine), names...))
	if err != nil {
		return err
	}
	unfinishedCertificate, err := writeBeside(f.certificate, certificate, certificatePermissions)
	if err != nil {
		return err
	}
	unfinishedKey, err := writeBeside(f.key, key, keyPermissions)
	if err != nil {
		return errors.Join(err, os.Remove(unfinishedCertificate))
	}
	defer os.Remove(unfinishedKey)
	if err := os.Link(unfinishedKey, f.key); err != nil {
		os.Remove(unfinishedCertificate)
		if errors.Is(err, fs.ErrExist) {
			return f.finish() // Another program was faster.
		}
		return err
	}
	return f.linkCertificate(unfinishedCertificate)
}

// finish looks for the certificate of a key that is already there, which another program may be creating at this moment, or
// which it could not finish.
func (f certificateFiles) finish() error {
	key, err := os.ReadFile(f.key)
	if err != nil {
		return err
	}
	folder := filepath.Dir(f.certificate)
	entries, err := os.ReadDir(folder)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), certificateFileName+".") || !strings.HasSuffix(entry.Name(), unfinishedEnding) {
			continue
		}
		unfinished := filepath.Join(folder, entry.Name())
		certificate, err := os.ReadFile(unfinished)
		if err != nil {
			continue // The other program has finished meanwhile.
		}
		if _, err := tls.X509KeyPair(certificate, key); err == nil {
			return f.linkCertificate(unfinished)
		}
	}
	if finished, err := exists(f.certificate); finished || err != nil {
		return err
	}
	return missingFile(f.certificate, f.key)
}

// linkCertificate gives the certificate its name. Another program may do the same with the same certificate at the same time.
func (f certificateFiles) linkCertificate(unfinished string) error {
	if err := os.Link(unfinished, f.certificate); err != nil {
		if finished, _ := exists(f.certificate); !finished {
			return err
		}
	}
	os.Remove(unfinished) // If this fails, only a file that nobody needs stays there.
	return nil
}

// load also checks that clients can accept the certificate.
func (f certificateFiles) load(names []string) (tls.Certificate, error) {
	certificate, err := tls.LoadX509KeyPair(f.certificate, f.key)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("%s and %s cannot be used. Bring the right files back, or delete both to get a new certificate: %w", f.certificate, f.key, err)
	}
	const replace = "To get a new certificate, delete %s and %s, and give the new one to all clients"
	if end := certificate.Leaf.NotAfter; time.Now().After(end) {
		return tls.Certificate{}, fmt.Errorf("it expired on %s. "+replace, end.Format(time.DateOnly), f.certificate, f.key)
	}
	for _, name := range names {
		if !validFor(certificate.Leaf, name) {
			return tls.Certificate{}, fmt.Errorf("it is not valid for %q, which is in server_names. "+replace, name, f.certificate, f.key)
		}
	}
	return certificate, nil
}

// validFor also accepts a name such as *.example that is written like this in the certificate.
func validFor(certificate *x509.Certificate, name string) bool {
	return certificate.VerifyHostname(name) == nil ||
		slices.ContainsFunc(certificate.DNSNames, func(known string) bool { return strings.EqualFold(known, name) })
}

// exists also returns true for a link that leads nowhere, because a volume that is not connected can be behind it.
func exists(file string) (bool, error) {
	_, err := os.Lstat(file)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

// writeBeside writes an unfinished file, whose name starts with that of file, and returns its path. The content is on the drive afterwards.
func writeBeside(file string, content []byte, permissions fs.FileMode) (string, error) {
	unfinished, err := os.CreateTemp(filepath.Dir(file), filepath.Base(file)+".*"+unfinishedEnding)
	if err != nil {
		return "", err
	}
	_, writeErr := unfinished.Write(content)
	err = errors.Join(writeErr, unfinished.Chmod(permissions), unfinished.Sync(), unfinished.Close())
	if err != nil {
		return "", errors.Join(err, os.Remove(unfinished.Name()))
	}
	return unfinished.Name(), nil
}

// newCertificate returns a certificate and its key in PEM format. It cannot sign other certificates, so whoever steals the key
// can only pretend to be this server.
func newCertificate(names []string) (certificate, key []byte, err error) {
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("creating the key: %w", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		// OpenSSL finds certificates by this name, so each one has its own. There is no KeyUsage, because older versions trust a
		// self-signed certificate with it only if it may sign others.
		Subject:               pkix.Name{CommonName: "opendivdb " + rand.Text()},
		NotBefore:             now.Add(-clockDifference),
		NotAfter:              now.AddDate(yearsValid, 0, 0),
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	for _, name := range names {
		if address := net.ParseIP(name); address != nil {
			template.IPAddresses = append(template.IPAddresses, address)
		} else {
			template.DNSNames = append(template.DNSNames, name)
		}
	}
	encodedCertificate, err := x509.CreateCertificate(rand.Reader, template, template, privateKey.Public(), privateKey)
	if err != nil {
		return nil, nil, fmt.Errorf("creating the certificate: %w", err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(privateKey)
	if err != nil {
		return nil, nil, fmt.Errorf("encoding the key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: encodedCertificate}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey}), nil
}

// ownNames returns the names by which programs on this computer and on others in the same network can reach it. The name of the
// machine is left out if a certificate cannot have it, for example because of a space.
func ownNames(machine string) []string {
	names := []string{"localhost", "127.0.0.1", "::1"}
	if validServerName(machine) {
		names = append(names, machine)
	}
	return names
}

// serverNamePattern allows underscores, which some networks use although the standard does not have them.
var serverNamePattern = regexp.MustCompile(`^(\*\.)?` + label + `(\.` + label + `)*$`)

const label = `[A-Za-z0-9_]([A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?`

func validServerName(name string) bool {
	return net.ParseIP(name) != nil || len(name) <= 253 && serverNamePattern.MatchString(name)
}
