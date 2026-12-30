package main

import (
	"bytes"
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
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"
)

const (
	certificateFileName = "server.crt"
	keyFileName         = "server.key"
	// unfinishedEnding tells files that are not finished from copies that somebody made.
	unfinishedEnding = ".unfinished"

	// folderPermissions and certificatePermissions let everybody copy the certificate to the clients. It is not secret.
	folderPermissions      = 0o755
	certificatePermissions = 0o644
	keyPermissions         = 0o600

	yearsValid = 10
	// clockDifference is how far the clock of a client may be behind when the certificate is created.
	clockDifference = 24 * time.Hour
)

var errMissingCertificate = errors.New("there is no certificate. Set certificate and certificate_key, or self_signed_folder to have one created there")

// serverCertificate returns the own certificate if the settings name one, and the self-signed one with its file otherwise.
func (s settings) serverCertificate() (certificate tls.Certificate, selfSignedFile string, err error) {
	switch {
	case s.certificate != "" && s.certificateKey != "":
		certificate, err = ownCertificate(s.certificate, s.certificateKey)
		return certificate, "", err
	case s.certificate != "" || s.certificateKey != "":
		return tls.Certificate{}, "", errors.New("only one of certificate and certificate_key is set, and both are needed")
	case s.selfSignedFolder == "":
		return tls.Certificate{}, "", errMissingCertificate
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
	if isEncrypted(encodedKey) {
		return tls.Certificate{}, errors.New("the key in the file named in certificate_key has a passphrase, and it must not have one. " +
			"This command writes a copy without a passphrase: openssl pkey -in OLD -out NEW")
	}
	certificate, err := tls.X509KeyPair(encodedCertificate, encodedKey)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("the files named in certificate and certificate_key cannot be used. "+
			"The certificate of the server must be the first in its file, and certificate_key must be the key for it: %w", err)
	}
	return certificate, nil
}

// isEncrypted finds the two ways in which the PEM format marks a key with a passphrase.
func isEncrypted(key []byte) bool {
	return bytes.Contains(key, []byte("BEGIN ENCRYPTED PRIVATE KEY")) || bytes.Contains(key, []byte("Proc-Type: 4,ENCRYPTED"))
}

// certificateWarnings is for what does not keep the program from starting. Clients refuse an own certificate that has expired.
func (s settings) certificateWarnings(certificate tls.Certificate) []string {
	var warnings []string
	own := s.certificateKey != ""
	file, description := s.certificateKey, "the file named in certificate_key"
	if !own {
		file, description = filepath.Join(s.selfSignedFolder, keyFileName), keyFileName+" in self_signed_folder"
	}
	if othersCanRead(file) {
		warnings = append(warnings, readableByOthers("the key of the certificate", description))
	}
	if end := certificate.Leaf.NotAfter; own && time.Now().After(end) {
		warnings = append(warnings, fmt.Sprintf("the certificate expired on %s, so clients refuse it", end.Format(time.DateOnly)))
	}
	return warnings
}

// selfSigned returns the certificate in folder and the file that has it. It is created if there is none, for the names of this
// computer and names, and then stays the same, because the clients have to trust it. The files are never changed. Errors show
// neither folder nor names, because they come from the settings.
func selfSigned(folder string, names []string) (certificate tls.Certificate, file string, err error) {
	for i, name := range names {
		if !validServerName(name) {
			return tls.Certificate{}, "", fmt.Errorf("name %d in server_names is neither a name such as name.example nor an IP address. "+
				"It must not have a port, and letters other than a to z must be written in the form that starts with xn--", i+1)
		}
	}
	files := certificateFiles{folder: folder, link: os.Link}
	if err := files.ensure(names); err != nil {
		return tls.Certificate{}, "", fmt.Errorf("certificate in self_signed_folder: %w", err)
	}
	certificate, err = files.load(names)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("certificate in self_signed_folder: %w", err)
	}
	return certificate, files.certificate(), nil
}

// certificateFiles are the two files of a self-signed certificate.
type certificateFiles struct {
	folder string
	// link gives a file a second name, and returns an error if there is a file with that name.
	link func(from, to string) error
}

func (f certificateFiles) certificate() string { return filepath.Join(f.folder, certificateFileName) }

func (f certificateFiles) key() string { return filepath.Join(f.folder, keyFileName) }

// ensure creates the files if neither exists. The key comes first and the certificate second, so this looks for them in the
// other order: if another program creates them meanwhile, a certificate without a key is never seen.
func (f certificateFiles) ensure(names []string) error {
	certificateExists, err := exists(f.certificate())
	if err != nil {
		return err
	}
	keyExists, err := exists(f.key())
	if err != nil {
		return err
	}
	switch {
	case certificateExists && keyExists:
		return nil
	case certificateExists:
		return missingFile(keyFileName, certificateFileName)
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
	if err := createReadableFolder(f.folder); err != nil {
		return fmt.Errorf("creating the folder: %w", withoutPath(err))
	}
	machine, err := os.Hostname()
	if err != nil {
		return err
	}
	certificate, key, err := newCertificate(append(ownNames(machine), names...))
	if err != nil {
		return err
	}
	unfinishedCertificate, err := writeBeside(f.certificate(), certificate, certificatePermissions)
	if err != nil {
		return err
	}
	unfinishedKey, err := writeBeside(f.key(), key, keyPermissions)
	if err != nil {
		os.Remove(unfinishedCertificate)
		return err
	}
	defer os.Remove(unfinishedKey)
	err = f.link(unfinishedKey, f.key())
	if err == nil {
		return f.linkCertificate(unfinishedCertificate)
	}
	// If the key exists, another program was faster. But it can also be the key from here, because some network drives carry out a
	// request twice and return the error of the second time. So finish must still find the certificate from here.
	defer os.Remove(unfinishedCertificate)
	switch {
	case errors.Is(err, fs.ErrExist):
		return f.finish()
	case errors.Is(err, errors.ErrUnsupported) || errors.Is(err, syscall.EPERM): // Linux returns EPERM for FAT32.
		return fmt.Errorf("the disk of self_signed_folder cannot be used, because files cannot have a second name there (hard link). "+
			"Choose another folder, or set certificate and certificate_key: %w", withoutPath(err))
	}
	return fmt.Errorf("creating %s: %w", keyFileName, withoutPath(err))
}

// createReadableFolder creates a folder, and those above it that are missing, so that everybody can look into them. The permissions
// of a folder that exists already stay as they are.
func createReadableFolder(folder string) error {
	var missing []string
	for path := folder; path != filepath.Dir(path); path = filepath.Dir(path) {
		if _, err := os.Stat(path); err == nil {
			break
		}
		missing = append(missing, path)
	}
	if err := os.MkdirAll(folder, folderPermissions); err != nil {
		return err
	}
	for _, created := range missing {
		// MkdirAll leaves out what keepFilesPrivate does not allow.
		if err := os.Chmod(created, folderPermissions); err != nil {
			return err
		}
	}
	return nil
}

// finish looks for the certificate of a key that is already there, which another program may be creating at this moment, or
// which it could not finish.
func (f certificateFiles) finish() error {
	key, err := os.ReadFile(f.key())
	if err != nil {
		return fmt.Errorf("reading %s: %w", keyFileName, withoutPath(err))
	}
	entries, err := os.ReadDir(f.folder)
	if err != nil {
		return fmt.Errorf("reading the folder: %w", withoutPath(err))
	}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), certificateFileName+".") || !strings.HasSuffix(entry.Name(), unfinishedEnding) {
			continue
		}
		unfinished := filepath.Join(f.folder, entry.Name())
		certificate, err := os.ReadFile(unfinished)
		if err != nil {
			continue // The other program has finished meanwhile.
		}
		if _, err := tls.X509KeyPair(certificate, key); err == nil {
			return f.linkCertificate(unfinished)
		}
	}
	if finished, err := exists(f.certificate()); finished || err != nil {
		return err
	}
	return missingFile(certificateFileName, keyFileName)
}

// linkCertificate gives the certificate its name. Another program may do the same with the same certificate at the same time.
func (f certificateFiles) linkCertificate(unfinished string) error {
	if err := f.link(unfinished, f.certificate()); err != nil {
		if finished, _ := exists(f.certificate()); !finished {
			return fmt.Errorf("creating %s: %w", certificateFileName, withoutPath(err))
		}
	}
	os.Remove(unfinished) // If this fails, only a file that nobody needs stays there.
	return nil
}

// load also checks that clients can accept the certificate.
func (f certificateFiles) load(names []string) (tls.Certificate, error) {
	certificate, err := tls.LoadX509KeyPair(f.certificate(), f.key())
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("%s and %s cannot be used. Bring the right files back, or delete both to get a new certificate: %w",
			certificateFileName, keyFileName, withoutPath(err))
	}
	const replace = "To get a new certificate, delete " + certificateFileName + " and " + keyFileName + " in this folder, and give the new one to all clients"
	if end := certificate.Leaf.NotAfter; time.Now().After(end) {
		return tls.Certificate{}, fmt.Errorf("it expired on %s. "+replace, end.Format(time.DateOnly))
	}
	for i, name := range names {
		if !validFor(certificate.Leaf, name) {
			return tls.Certificate{}, fmt.Errorf("it is not valid for name %d in server_names. "+replace, i+1)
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
	if err != nil {
		return false, fmt.Errorf("looking for %s: %w", filepath.Base(file), withoutPath(err))
	}
	return true, nil
}

// writeBeside writes an unfinished file, whose name starts with that of file, and returns its path. The content is on the drive
// afterwards.
func writeBeside(file string, content []byte, permissions fs.FileMode) (string, error) {
	unfinished, err := os.CreateTemp(filepath.Dir(file), filepath.Base(file)+".*"+unfinishedEnding)
	if err != nil {
		return "", fmt.Errorf("creating %s: %w", filepath.Base(file), withoutPath(err))
	}
	_, writeErr := unfinished.Write(content)
	err = errors.Join(writeErr, unfinished.Chmod(permissions), unfinished.Sync(), unfinished.Close())
	if err != nil {
		os.Remove(unfinished.Name())
		return "", fmt.Errorf("writing %s: %w", filepath.Base(file), withoutPath(err))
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

// hostNamePattern allows underscores, which some networks use although the standard does not have them.
var hostNamePattern = regexp.MustCompile(`^` + label + `(\.` + label + `)*$`)

const label = `[A-Za-z0-9_]([A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?`

func isHostName(name string) bool {
	return len(name) <= 253 && hostNamePattern.MatchString(name) && !endsWithNumber(name)
}

// endsWithNumber finds mistyped IP addresses. The last part of a name is never a number.
func endsWithNumber(name string) bool {
	return strings.Trim(name[strings.LastIndex(name, ".")+1:], "0123456789") == ""
}

// isIPAddress also accepts an address with a network interface, such as fe80::1%en0.
func isIPAddress(text string) bool {
	_, err := netip.ParseAddr(text)
	return err == nil
}

// validServerName accepts what a certificate can be valid for. *.name.example stands for all names with one more part.
func validServerName(name string) bool {
	return net.ParseIP(name) != nil || isHostName(strings.TrimPrefix(name, "*."))
}
