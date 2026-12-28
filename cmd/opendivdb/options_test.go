package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/server"
)

const (
	testKey       = "the key of the documents"
	testSalt      = "the salt of the documents"
	testBackupKey = "the key that main copy and backup share"
)

// minimalSettings needs testVariables.
const minimalSettings = `
address: ":7500"
self_signed_folder: "certificate"
database:
  path: "data"
backup:
  main: "db.example:7400"
`

var testVariables = []string{
	"OPENDIVDB_PASSWORD", testPassword,
	"OPENDIVDB_ENCRYPTION_KEY", testKey,
	"OPENDIVDB_BACKUP_KEY", testBackupKey,
}

// loadText returns the settings and the folder of their file.
func loadText(t testing.TB, content string) (settings, string) {
	t.Helper()
	folder := t.TempDir()
	return mustLoad(t, writeFile(t, content, folder, "opendivdb.yml")), folder
}

func TestServeWithMinimalSettings(t *testing.T) {
	loaded, folder := loadText(t, minimalSettings)
	options, err := loaded.forServe(environment(testVariables...))
	if err != nil {
		t.Fatal(err)
	}
	if want := (opendivdb.Config{Path: filepath.Join(folder, "data"), EncryptionKey: testKey}); options.database != want {
		t.Errorf("the database is %+v, want %+v", options.database, want)
	}
	if options.address != ":7500" || options.server.Password != testPassword {
		t.Errorf("address and password are %q and %q", options.address, options.server.Password)
	}
	// Zero means that the package server chooses.
	if options.server.MaxDocumentSize != 0 || options.server.MaxConnections != 0 || options.server.MaxSubscriptions != 0 {
		t.Errorf("the limits are %v", options.server)
	}
	if options.backupAddress != "" || options.backupKey != "" {
		t.Errorf("backups can connect to %q with %q, although backup.listen is missing", options.backupAddress, options.backupKey)
	}
	if options.selfSignedFile == "" || filepath.Dir(options.selfSignedFile) != filepath.Join(folder, "certificate") {
		t.Errorf("the certificate is in %q", options.selfSignedFile)
	}
	if _, err := server.New(nil, options.server); err != nil {
		t.Errorf("the package server does not accept the options: %v", err)
	}
}

func TestServeWithAllSettings(t *testing.T) {
	loaded, folder := loadText(t, strings.NewReplacer("../", "", "encrypted: false", "encrypted: true", "/run/other/", "").Replace(allSettings))
	writeFile(t, testPassword+"\n", folder, "secrets", "password")
	writeFile(t, testKey+"\n", folder, "secrets", "encryption_key")
	writeFile(t, testSalt+"\n", folder, "secrets", "salt")
	writeFile(t, testBackupKey+"\n", folder, "secrets", "backup_key")
	_, file, err := selfSigned(filepath.Join(folder, "own"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(file, filepath.Join(folder, "server.crt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(folder, "own", keyFileName), filepath.Join(folder, "server.key")); err != nil {
		t.Fatal(err)
	}
	options, err := loaded.forServe(environment())
	if err != nil {
		t.Fatal(err)
	}
	wantDatabase := opendivdb.Config{
		Path: filepath.Join(folder, "data"), EncryptionKey: testKey, Salt: testSalt,
		CacheTimeout: 1500 * time.Millisecond, CacheLimit: 40, FlushWrites: true,
	}
	if options.database != wantDatabase {
		t.Errorf("the database is %+v, want %+v", options.database, wantDatabase)
	}
	if limits := options.server; limits.MaxDocumentSize != 5000 || limits.MaxConnections != 20 || limits.MaxSubscriptions != 30 {
		t.Errorf("the limits are %v", limits)
	}
	if options.server.Password != testPassword || options.backupAddress != ":7400" || options.backupKey != testBackupKey {
		t.Errorf("password, address and key are %q, %q and %q", options.server.Password, options.backupAddress, options.backupKey)
	}
	if options.selfSignedFile != "" {
		t.Errorf("%s is used although there is an own certificate", options.selfSignedFile)
	}
	if _, err := os.Stat(filepath.Join(folder, "certificate")); err == nil {
		t.Error("a self-signed certificate was created although there is an own one")
	}
}

func TestBackupOptions(t *testing.T) {
	loaded, folder := loadText(t, allSettings)
	loaded.database.encryptionKeyFile, loaded.database.saltFile = "", ""
	writeFile(t, testBackupKey, folder, "secrets", "backup_key")
	options, err := loaded.forBackup(environment())
	if err != nil {
		t.Fatal(err)
	}
	want := backupOptions{
		database:    opendivdb.Config{Path: filepath.Join(folder, "data"), CacheTimeout: 1500 * time.Millisecond, CacheLimit: 40, FlushWrites: true},
		mainAddress: "db.example:7400",
		key:         testBackupKey,
	}
	if options != want {
		t.Errorf("the options are %v with %+v, want %v", options, options.database, want)
	}
}

// The system of a backup has the same file for backup, promote and serve.
func TestSameSettingsForAllCommands(t *testing.T) {
	loaded, folder := loadText(t, minimalSettings)
	if _, err := loaded.forBackup(environment(testVariables...)); err != nil {
		t.Errorf("backup: %v", err)
	}
	if path, err := loaded.forPromote(); err != nil || path != filepath.Join(folder, "data") {
		t.Errorf("promote: %q, %v", path, err)
	}
	if _, err := loaded.forServe(environment(testVariables...)); err != nil {
		t.Errorf("serve: %v", err)
	}
}

// Each command starts with minimalSettings and testVariables, and one thing is different.
func TestMissingAndContradictingSettings(t *testing.T) {
	serve := func(s settings, lookUp func(string) (string, bool)) error { _, err := s.forServe(lookUp); return err }
	backup := func(s settings, lookUp func(string) (string, bool)) error { _, err := s.forBackup(lookUp); return err }
	promote := func(s settings, _ func(string) (string, bool)) error { _, err := s.forPromote(); return err }
	type command = func(settings, func(string) (string, bool)) error
	without := func(name string) []string {
		var rest []string
		for i := 0; i < len(testVariables); i += 2 {
			if testVariables[i] != name {
				rest = append(rest, testVariables[i], testVariables[i+1])
			}
		}
		return rest
	}
	with := func(variables ...string) []string { return append(variables, testVariables...) }
	unencrypted := strings.Replace(minimalSettings, "path: \"data\"", "path: \"data\"\n  encrypted: false", 1)
	for name, wrong := range map[string]struct {
		commands  []command
		content   string
		variables []string
		wanted    []string
	}{
		"empty file for serve":        {[]command{serve}, "", testVariables, []string{"address"}},
		"empty file for the rest":     {[]command{backup, promote}, "", testVariables, []string{"database.path"}},
		"no path":                     {[]command{serve, backup, promote}, strings.Replace(minimalSettings, `path: "data"`, "flush_writes: true", 1), testVariables, []string{"database.path"}},
		"no main copy":                {[]command{backup}, strings.Replace(minimalSettings, "main:", "listen:", 1), testVariables, []string{"backup.main"}},
		"no password":                 {[]command{serve}, minimalSettings, without("OPENDIVDB_PASSWORD"), []string{"password_file", "OPENDIVDB_PASSWORD"}},
		"no key of the backup":        {[]command{backup}, minimalSettings, without("OPENDIVDB_BACKUP_KEY"), []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY"}},
		"no key for backups":          {[]command{serve}, strings.Replace(minimalSettings, "main:", "listen:", 1), without("OPENDIVDB_BACKUP_KEY"), []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY"}},
		"no encryption":               {[]command{serve, backup}, minimalSettings, without("OPENDIVDB_ENCRYPTION_KEY"), []string{"database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "database.encrypted: false"}},
		"key without encryption":      {[]command{serve, backup}, unencrypted, testVariables, []string{"database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "database.encrypted"}},
		"empty key":                   {[]command{serve, backup}, unencrypted, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_ENCRYPTION_KEY", ""), []string{"OPENDIVDB_ENCRYPTION_KEY", "empty"}},
		"salt without key":            {[]command{serve, backup}, minimalSettings, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_SALT", testSalt), []string{"database.salt_file", "OPENDIVDB_SALT"}},
		"salt without encryption":     {[]command{serve, backup}, unencrypted, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_SALT", testSalt), []string{"database.salt_file", "OPENDIVDB_SALT"}},
		"two passwords":               {[]command{serve}, "password_file: password\n" + minimalSettings, testVariables, []string{"password_file", "OPENDIVDB_PASSWORD"}},
		"two keys":                    {[]command{serve, backup}, minimalSettings + "  key_file: key\n  listen: x\n", testVariables, []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY"}},
		"empty salt":                  {[]command{serve, backup}, minimalSettings, with("OPENDIVDB_SALT", ""), []string{"OPENDIVDB_SALT", "empty"}},
		"only a certificate":          {[]command{serve}, "certificate: a\n" + minimalSettings, testVariables, []string{"certificate", "certificate_key"}},
		"only its key":                {[]command{serve}, "certificate_key: a\n" + minimalSettings, testVariables, []string{"certificate", "certificate_key"}},
		"no certificate":              {[]command{serve}, strings.Replace(minimalSettings, "self_signed_folder: \"certificate\"", "", 1), testVariables, []string{"certificate", "certificate_key", "self_signed_folder"}},
		"certificate in the database": {[]command{serve}, strings.Replace(minimalSettings, `"certificate"`, `"data/certificate"`, 1), testVariables, []string{"self_signed_folder", "database.path"}},
		"missing certificate file":    {[]command{serve}, "certificate: a\ncertificate_key: b\n" + minimalSettings, testVariables, []string{"certificate", "no such file"}},
	} {
		for i, command := range wrong.commands {
			loaded, folder := loadText(t, wrong.content)
			err := command(loaded, environment(wrong.variables...))
			if err == nil {
				t.Errorf("%s: command %d accepted the settings", name, i)
				continue
			}
			checkError(t, err, append(wrong.wanted, loaded.file)...)
			for _, secret := range []string{testPassword, testKey, testSalt, testBackupKey} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("%s: the error has a secret: %v", name, err)
				}
			}
			if files, err := os.ReadDir(folder); err != nil || len(files) != 1 {
				t.Errorf("%s: command %d left something behind: %v, %v", name, i, files, err)
			}
		}
	}
}

func TestSettingsOfTheOtherCommandAreNotNeeded(t *testing.T) {
	loaded, _ := loadText(t, minimalSettings+"  key_file: missing\n")
	if _, err := loaded.forServe(environment("OPENDIVDB_PASSWORD", testPassword, "OPENDIVDB_ENCRYPTION_KEY", testKey)); err != nil {
		t.Errorf("serve without backup.listen needs the key of the backup: %v", err)
	}
	loaded, _ = loadText(t, "password_file: missing\ncertificate: missing\ndatabase:\n  path: data\n  encrypted: false\nbackup:\n  main: a:1\n")
	if _, err := loaded.forBackup(environment("OPENDIVDB_BACKUP_KEY", testBackupKey, "OPENDIVDB_PASSWORD", "")); err != nil {
		t.Errorf("backup needs what only serve uses: %v", err)
	}
}

func TestOptionsDoNotPrintSecrets(t *testing.T) {
	loaded, _ := loadText(t, minimalSettings+"  listen: \":7400\"\n")
	lookUp := environment(append([]string{"OPENDIVDB_SALT", testSalt}, testVariables...)...)
	forServe, err := loaded.forServe(lookUp)
	if err != nil {
		t.Fatal(err)
	}
	forBackup, err := loaded.forBackup(lookUp)
	if err != nil {
		t.Fatal(err)
	}
	for name, printed := range map[string]struct {
		value any
		known string
	}{
		"serve": {forServe, ":7500"}, "pointer for serve": {&forServe, ":7500"},
		"backup": {forBackup, "db.example"}, "pointer for backup": {&forBackup, "db.example"},
	} {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
			text := fmt.Sprintf(verb, printed.value)
			for _, secret := range []string{testPassword, testKey, testSalt, testBackupKey} {
				if strings.Contains(text, secret) {
					t.Errorf("%s with %s has a secret: %s", name, verb, text)
				}
			}
			if !strings.Contains(text, printed.known) {
				t.Errorf("%s with %s is only %s", name, verb, text)
			}
		}
	}
}
