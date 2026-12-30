package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/client"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

func mustCreate(t testing.TB, folder string, names ...string) (tls.Certificate, string) {
	t.Helper()
	certificate, file, err := selfSigned(folder, names)
	if err != nil {
		t.Fatal(err)
	}
	return certificate, file
}

// content returns the content of each file in a folder.
func content(t testing.TB, folder string) map[string]string {
	t.Helper()
	files, err := os.ReadDir(folder)
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[string]string)
	for _, file := range files {
		text, err := os.ReadFile(filepath.Join(folder, file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		found[file.Name()] = string(text)
	}
	return found
}

// checkNotShown reports an error with one of the texts, which come from the settings.
func checkNotShown(t testing.TB, err error, texts ...string) {
	t.Helper()
	for _, text := range texts {
		if err != nil && strings.Contains(err.Error(), text) {
			t.Errorf("the error shows %q: %v", text, err)
		}
	}
}

func sameContent(a, b map[string]string) bool {
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func TestSelfSignedCertificate(t *testing.T) {
	folder := filepath.Join(t.TempDir(), "new", "certificate")
	certificate, file := mustCreate(t, folder, "db.example", "10.0.0.7", "*.wild.example", "LOCALHOST")
	names := []string{"localhost", "127.0.0.1", "::1", "db.example", "10.0.0.7", "a.wild.example"}
	// A Mac can have a name with spaces, which nobody can use as an address.
	if machine, err := os.Hostname(); err == nil && validServerName(machine) {
		names = append(names, machine)
	}
	for _, name := range names {
		if err := certificate.Leaf.VerifyHostname(name); err != nil {
			t.Errorf("the certificate is not valid for %s: %v", name, err)
		}
	}
	if certificate.Leaf.IsCA {
		t.Error("whoever gets the key could create certificates for other names")
	}
	if valid := time.Until(certificate.Leaf.NotAfter); valid < 3650*24*time.Hour || valid > 3654*24*time.Hour {
		t.Errorf("the certificate is valid for %v, want 10 years", valid)
	}
	if file != filepath.Join(folder, certificateFileName) {
		t.Errorf("the certificate is in %s", file)
	}
	if files := content(t, folder); len(files) != 2 || strings.Contains(files[certificateFileName], "PRIVATE KEY") {
		t.Errorf("the folder has %d files, or the key is in the wrong one", len(files))
	}
	for name, want := range map[string]os.FileMode{".": 0o755, "..": 0o755, certificateFileName: 0o644, keyFileName: 0o600} {
		if information, err := os.Stat(filepath.Join(folder, name)); err != nil || information.Mode().Perm() != want {
			t.Errorf("%s has the permission %v, %v, want %v", name, information.Mode(), err, want)
		}
	}
}

func TestSelfSignedCertificateIsKept(t *testing.T) {
	folder := t.TempDir()
	first, _ := mustCreate(t, folder, "db.example", "*.wild.example")
	before := content(t, folder)
	for _, names := range [][]string{nil, {"DB.example"}, {"*.Wild.example", "a.wild.example", "0:0:0:0:0:0:0:1"}} {
		if again, _ := mustCreate(t, folder, names...); !bytes.Equal(first.Certificate[0], again.Certificate[0]) {
			t.Errorf("there is another certificate for %q", names)
		}
	}
	for _, name := range []string{"other.example", "10.0.0.7", "*.other.example"} {
		_, _, err := selfSigned(folder, []string{"db.example", name})
		checkError(t, err, "name 2 in server_names", certificateFileName, keyFileName, "self_signed_folder")
		checkNotShown(t, err, name, folder)
	}
	if !sameContent(before, content(t, folder)) {
		t.Error("the files were changed")
	}
}

// A container gets a new name each time it is created.
func TestNameOfTheMachineCanChange(t *testing.T) {
	folder := t.TempDir()
	certificate, key, err := newCertificate([]string{"localhost", "old-machine"})
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, string(certificate), folder, certificateFileName)
	writeFile(t, string(key), folder, keyFileName)
	if used, _ := mustCreate(t, folder); used.Leaf.VerifyHostname("old-machine") != nil {
		t.Error("the certificate was replaced")
	}
}

func TestNameOfTheMachine(t *testing.T) {
	for machine, want := range map[string]bool{"db-1": true, "Mac.local": true, "10.0.0.7": true, "": false, "My Mac": false, "123": false, "bücher": false} {
		names := ownNames(machine)
		if slices.Contains(names, machine) != want {
			t.Errorf("a machine called %q has the names %q", machine, names)
		}
		if _, _, err := newCertificate(names); err != nil {
			t.Errorf("a machine called %q cannot have a certificate: %v", machine, err)
		}
	}
}

func TestWrongServerNames(t *testing.T) {
	for _, name := range []string{"", "db.example:7500", "https://db.example", " db.example", "db.example.", "db..example", "[::1]", "bücher.example", "*", "a.*.example", strings.Repeat("a", 64) + ".example", strings.Repeat("a.", 126) + "ab", "hunter2 secret", "192.168.1.300", "1.2.3", "*.1.2.3.4", "db.7"} {
		folder := filepath.Join(t.TempDir(), "certificate")
		_, _, err := selfSigned(folder, []string{"a.example", name})
		checkError(t, err, "name 2 in server_names")
		if name != "" && name != "*" {
			checkNotShown(t, err, name)
		}
		if _, err := os.Stat(folder); err == nil {
			t.Errorf("a certificate was created for %q", name)
		}
	}
}

func TestOnlyOneFileOfTheCertificate(t *testing.T) {
	for _, missing := range []string{certificateFileName, keyFileName} {
		folder := t.TempDir()
		mustCreate(t, folder)
		// A copy that somebody made is not a file that the program could not finish.
		if err := os.Rename(filepath.Join(folder, missing), filepath.Join(folder, missing+".old")); err != nil {
			t.Fatal(err)
		}
		// This one does not belong to the key.
		other, _, err := newCertificate([]string{"localhost"})
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, string(other), folder, certificateFileName+".123.unfinished")
		before := content(t, folder)
		_, _, err = selfSigned(folder, nil)
		checkError(t, err, certificateFileName, keyFileName, "missing", "self_signed_folder")
		checkNotShown(t, err, folder)
		if !sameContent(before, content(t, folder)) {
			t.Errorf("without %s, the files were changed", missing)
		}
	}
}

// A program that is killed can leave behind what this test creates, in the order in which it writes.
func TestInterruptedCreation(t *testing.T) {
	certificate, key, err := newCertificate([]string{"localhost", "db.example"})
	if err != nil {
		t.Fatal(err)
	}
	unfinished := []map[string]string{
		{certificateFileName + ".1.unfinished": ""},
		{certificateFileName + ".1.unfinished": string(certificate)},
		{certificateFileName + ".1.unfinished": string(certificate), keyFileName + ".2.unfinished": string(key)[:20]},
		{certificateFileName + ".1.unfinished": string(certificate), keyFileName + ".2.unfinished": string(key), keyFileName: string(key)},
		{certificateFileName + ".1.unfinished": string(certificate), keyFileName + ".2.unfinished": string(key), keyFileName: string(key), certificateFileName: string(certificate)},
	}
	for step, files := range unfinished {
		folder := t.TempDir()
		for name, text := range files {
			writeFile(t, text, folder, name)
		}
		used, _, err := selfSigned(folder, []string{"db.example"})
		if err != nil {
			t.Errorf("after step %d: %v", step, err)
			continue
		}
		if again, _ := mustCreate(t, folder); !bytes.Equal(used.Certificate[0], again.Certificate[0]) {
			t.Errorf("after step %d, the next start has another certificate", step)
		}
		if _, hadKey := files[keyFileName]; hadKey && content(t, folder)[keyFileName] != string(key) {
			t.Errorf("after step %d, the key was replaced", step)
		}
	}
}

func TestProgramsStartAtTheSameTime(t *testing.T) {
	for range 20 {
		folder := t.TempDir()
		var programs sync.WaitGroup
		start := make(chan struct{})
		certificates := make([][]byte, 8)
		for i := range certificates {
			programs.Go(func() {
				<-start
				certificate, _, err := selfSigned(folder, nil)
				if err != nil {
					t.Error(err)
					return
				}
				certificates[i] = certificate.Certificate[0]
			})
		}
		close(start)
		programs.Wait()
		if distinct := slices.CompactFunc(certificates, bytes.Equal); len(distinct) != 1 {
			t.Errorf("the programs have %d certificates", len(distinct))
		}
		if files := content(t, folder); len(files) != 2 {
			t.Errorf("the folder has %d files, want 2", len(files))
		}
	}
}

func TestLinkFails(t *testing.T) {
	for reason, disk := range map[syscall.Errno]bool{
		// Some disks cannot link files, for example those of memory cards.
		syscall.EPERM: true, syscall.ENOTSUP: true, syscall.ENOSYS: true,
		syscall.ENOSPC: false, syscall.EACCES: false, syscall.EROFS: false, syscall.EIO: false,
	} {
		folder := t.TempDir()
		files := certificateFiles{folder: folder, link: func(string, string) error {
			return &os.LinkError{Op: "link", Old: folder, New: folder, Err: reason}
		}}
		err := files.ensure(nil)
		if !errors.Is(err, reason) {
			t.Errorf("the reason %v is missing: %v", reason, err)
			continue
		}
		if disk {
			checkError(t, err, "disk", "self_signed_folder", "another folder", "certificate_key")
		} else {
			checkError(t, err, "creating "+keyFileName)
			checkNotShown(t, err, "second name")
		}
		checkNotShown(t, err, folder)
		if left := content(t, folder); len(left) > 0 {
			t.Errorf("%v: %d files were left behind", reason, len(left))
		}
	}
}

// A network drive can answer that a file exists because it carried out the same request twice.
func TestLinkSucceedsWithError(t *testing.T) {
	folder := t.TempDir()
	files := certificateFiles{folder: folder, link: func(from, to string) error {
		if err := os.Link(from, to); err != nil {
			return err
		}
		return &os.LinkError{Op: "link", Old: from, New: to, Err: syscall.EEXIST}
	}}
	if err := files.ensure(nil); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, folder)
	if left := content(t, folder); len(left) != 2 {
		t.Errorf("the folder has %d files, want 2", len(left))
	}
}

func TestExpiredCertificate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		folder := t.TempDir()
		mustCreate(t, folder)
		time.Sleep(3650 * 24 * time.Hour)
		mustCreate(t, folder)
		time.Sleep(4 * 24 * time.Hour)
		before := content(t, folder)
		_, _, err := selfSigned(folder, nil)
		checkError(t, err, "expired", "delete", certificateFileName, keyFileName, "self_signed_folder")
		checkNotShown(t, err, folder)
		if !sameContent(before, content(t, folder)) {
			t.Error("the files were changed")
		}
	})
}

func TestDamagedCertificate(t *testing.T) {
	good, other := t.TempDir(), t.TempDir()
	mustCreate(t, good)
	mustCreate(t, other)
	files := content(t, good)
	for name, damaged := range map[string]map[string]string{
		"empty certificate": {certificateFileName: "", keyFileName: files[keyFileName]},
		"empty key":         {certificateFileName: files[certificateFileName], keyFileName: ""},
		"half a key":        {certificateFileName: files[certificateFileName], keyFileName: files[keyFileName][:80]},
		"other key":         {certificateFileName: files[certificateFileName], keyFileName: content(t, other)[keyFileName]},
	} {
		folder := t.TempDir()
		for file, text := range damaged {
			writeFile(t, text, folder, file)
		}
		_, _, err := selfSigned(folder, nil)
		if err == nil {
			t.Errorf("%s: there is no error", name)
			continue
		}
		checkError(t, err, certificateFileName, keyFileName, "self_signed_folder")
		checkNotShown(t, err, folder)
		if !sameContent(damaged, content(t, folder)) {
			t.Errorf("%s: the files were changed", name)
		}
	}
}

func TestCertificateFolderCannotBeUsed(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write everywhere")
	}
	readable := t.TempDir()
	if err := os.Chmod(readable, 0o500); err != nil {
		t.Fatal(err)
	}
	unreadableKey := t.TempDir()
	mustCreate(t, unreadableKey)
	if err := os.Chmod(filepath.Join(unreadableKey, keyFileName), 0); err != nil {
		t.Fatal(err)
	}
	file := writeFile(t, "", t.TempDir(), "file")
	dangling := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(filepath.Join(t.TempDir(), "missing"), dangling); err != nil {
		t.Fatal(err)
	}
	for _, folder := range []string{readable, filepath.Join(readable, "new"), unreadableKey, file, filepath.Join(file, "new"), dangling} {
		_, _, err := selfSigned(folder, nil)
		checkError(t, err, "self_signed_folder")
		checkNotShown(t, err, folder)
	}
}

// A link that leads nowhere can belong to a volume that is not connected at the moment.
func TestFilesOfTheCertificateLeadNowhere(t *testing.T) {
	folder, volume := t.TempDir(), t.TempDir()
	for _, name := range []string{certificateFileName, keyFileName} {
		if err := os.Symlink(filepath.Join(volume, name), filepath.Join(folder, name)); err != nil {
			t.Fatal(err)
		}
	}
	_, _, err := selfSigned(folder, nil)
	checkError(t, err, "self_signed_folder")
	checkNotShown(t, err, folder, volume)
	if files := content(t, volume); len(files) > 0 {
		t.Errorf("the volume has %d files", len(files))
	}
}

func TestClientAcceptsSelfSignedCertificate(t *testing.T) {
	certificate, file := mustCreate(t, filepath.Join(t.TempDir(), "certificate"))
	database, err := opendivdb.Open(opendivdb.Config{Path: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	})
	offered, err := server.New(database, server.Config{Password: testPassword, Certificate: certificate})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skip(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- offered.Serve(ctx, listener) }()
	defer func() {
		stop()
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"localhost", "127.0.0.1"} {
		connected, err := client.Connect(ctx, client.Config{Address: net.JoinHostPort(name, port), Password: testPassword, CAFile: file})
		if err != nil {
			t.Errorf("connecting to %s: %v", name, err)
			continue
		}
		connected.Close()
	}
}

func TestOwnCertificate(t *testing.T) {
	folder := t.TempDir()
	first, second := filepath.Join(folder, "first"), filepath.Join(folder, "second")
	mustCreate(t, first)
	mustCreate(t, second)
	firstFiles, secondFiles := content(t, first), content(t, second)
	chain := writeFile(t, firstFiles[certificateFileName]+secondFiles[certificateFileName], folder, "chain.crt")
	wrongOrder := writeFile(t, secondFiles[certificateFileName]+firstFiles[certificateFileName], folder, "order.crt")
	firstKey, secondKey := filepath.Join(first, keyFileName), filepath.Join(second, keyFileName)

	certificate, err := ownCertificate(chain, firstKey)
	if err != nil {
		t.Fatal(err)
	}
	if block, _ := pem.Decode([]byte(firstFiles[certificateFileName])); len(certificate.Certificate) != 2 || !bytes.Equal(certificate.Certificate[0], block.Bytes) {
		t.Errorf("the certificate has %d parts, or another one is first", len(certificate.Certificate))
	}
	encryptedKey := writeFile(t, "-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n", folder, "encrypted.key")
	oldEncryptedKey := writeFile(t, "-----BEGIN EC PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-256-CBC,00\n\nAAAA\n-----END EC PRIVATE KEY-----\n", folder, "old.key")
	for name, wrong := range map[string]struct{ certificate, key, wanted string }{
		"encrypted key":   {chain, encryptedKey, "passphrase"},
		"old encryption":  {chain, oldEncryptedKey, "passphrase"},
		"wrong order":     {wrongOrder, firstKey, "first"},
		"key of another":  {chain, secondKey, "certificate_key"},
		"files exchanged": {firstKey, chain, "certificate_key"},
		"missing file":    {filepath.Join(folder, "missing"), firstKey, "certificate"},
		"missing key":     {chain, filepath.Join(folder, "missing"), "certificate_key"},
	} {
		_, err := ownCertificate(wrong.certificate, wrong.key)
		if err == nil {
			t.Errorf("%s: there is no error", name)
			continue
		}
		checkError(t, err, wrong.wanted)
		checkNotShown(t, err, folder)
	}

}
