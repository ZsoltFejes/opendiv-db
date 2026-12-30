package main

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/replication"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

const (
	// shortKey has one character less than it needs.
	shortKey      = "twenty-five characters ab"
	testKey       = "the encryption key of the documents"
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
	if want := (opendivdb.Config{Path: filepath.Join(folder, "data"), EncryptionKey: testKey}); !reflect.DeepEqual(options.database(), want) {
		t.Errorf("the database is %+v, want %+v", options.database(), want)
	}
	if options.address != ":7500" || options.server().Password != testPassword {
		t.Errorf("address and password are %q and %q", options.address, options.server().Password)
	}
	// Zero means that the package server chooses.
	if options.server().MaxDocumentSize != 0 || options.server().MaxConnections != 0 || options.server().MaxSubscriptions != 0 {
		t.Errorf("the limits are %v", options.server())
	}
	if options.backupAddress != "" || options.backupKey() != "" {
		t.Errorf("backups can connect to %q with %q, although backup.listen is missing", options.backupAddress, options.backupKey())
	}
	if options.selfSignedFile == "" || filepath.Dir(options.selfSignedFile) != filepath.Join(folder, "certificate") {
		t.Errorf("the certificate is in %q", options.selfSignedFile)
	}
	if _, err := server.New(nil, options.server()); err != nil {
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
		MemoryLimit: 40 << 20, FlushWrites: true, KeepDeleted: 30 * 24 * time.Hour,
	}
	if !reflect.DeepEqual(options.database(), wantDatabase) {
		t.Errorf("the database is %+v, want %+v", options.database(), wantDatabase)
	}
	if limits := options.server(); limits.MaxDocumentSize != 5000 || limits.MaxConnections != 20 || limits.MaxSubscriptions != 30 {
		t.Errorf("the limits are %v", limits)
	}
	if options.server().Password != testPassword || options.backupAddress != ":7400" || options.backupKey() != testBackupKey {
		t.Errorf("password, address and key are %q, %q and %q", options.server().Password, options.backupAddress, options.backupKey())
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
	want := opendivdb.Config{Path: filepath.Join(folder, "data"), MemoryLimit: 40 << 20, FlushWrites: true, KeepDeleted: 30 * 24 * time.Hour}
	if !reflect.DeepEqual(options.database(), want) {
		t.Errorf("the database is %+v, want %+v", options.database(), want)
	}
	if options.mainAddress != "db.example:7400" || options.key() != testBackupKey {
		t.Errorf("address and key of the main copy are %q and %q", options.mainAddress, options.key())
	}
}

// The system of a backup has the same file for backup, promote, rebuild-list and serve.
func TestSameSettingsForAllCommands(t *testing.T) {
	loaded, folder := loadText(t, minimalSettings)
	if _, err := loaded.forBackup(environment(testVariables...)); err != nil {
		t.Errorf("backup: %v", err)
	}
	if path, err := loaded.forPromote(); err != nil || path != filepath.Join(folder, "data") {
		t.Errorf("promote: %q, %v", path, err)
	}
	if database, err := loaded.forRebuildList(environment(testVariables...)); err != nil || database().Path != filepath.Join(folder, "data") || database().EncryptionKey != testKey {
		t.Errorf("rebuild-list: %v", err)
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
	rebuild := func(s settings, lookUp func(string) (string, bool)) error {
		_, err := s.forRebuildList(lookUp)
		return err
	}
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
		"empty file for the rest":     {[]command{backup, promote, rebuild}, "", testVariables, []string{"database.path"}},
		"no path":                     {[]command{serve, backup, promote, rebuild}, strings.Replace(minimalSettings, `path: "data"`, "flush_writes: true", 1), testVariables, []string{"database.path", "path below \"database:\""}},
		"no main copy":                {[]command{backup}, strings.Replace(minimalSettings, "main:", "listen:", 1), testVariables, []string{"backup.main", "main below \"backup:\""}},
		"no password":                 {[]command{serve}, minimalSettings, without("OPENDIVDB_PASSWORD"), []string{"password_file", "OPENDIVDB_PASSWORD"}},
		"no key of the backup":        {[]command{backup}, minimalSettings, without("OPENDIVDB_BACKUP_KEY"), []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY"}},
		"no key for backups":          {[]command{serve}, strings.Replace(minimalSettings, "main:", "listen:", 1), without("OPENDIVDB_BACKUP_KEY"), []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY"}},
		"short key of the backup":     {[]command{backup}, minimalSettings, append(without("OPENDIVDB_BACKUP_KEY"), "OPENDIVDB_BACKUP_KEY", shortKey), []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY", "25 characters", "at least 26"}},
		"short key for backups":       {[]command{serve}, strings.Replace(minimalSettings, "main:", "listen:", 1), append(without("OPENDIVDB_BACKUP_KEY"), "OPENDIVDB_BACKUP_KEY", shortKey), []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY", "25 characters", "at least 26"}},
		"no encryption":               {[]command{serve, backup, rebuild}, minimalSettings, without("OPENDIVDB_ENCRYPTION_KEY"), []string{"database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "\"encrypted: false\" below \"database:\""}},
		"key without encryption":      {[]command{serve, backup, rebuild}, unencrypted, testVariables, []string{"database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "database.encrypted"}},
		"empty key":                   {[]command{serve, backup, rebuild}, unencrypted, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_ENCRYPTION_KEY", ""), []string{"OPENDIVDB_ENCRYPTION_KEY", "empty"}},
		"short key":                   {[]command{serve, backup, rebuild}, minimalSettings, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_ENCRYPTION_KEY", shortKey), []string{"database.encryption_key_file", "OPENDIVDB_ENCRYPTION_KEY", "25 characters", "at least 26"}},
		"salt without key":            {[]command{serve, backup, rebuild}, minimalSettings, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_SALT", testSalt), []string{"database.salt_file", "OPENDIVDB_SALT"}},
		"salt without encryption":     {[]command{serve, backup, rebuild}, unencrypted, append(without("OPENDIVDB_ENCRYPTION_KEY"), "OPENDIVDB_SALT", testSalt), []string{"database.salt_file", "OPENDIVDB_SALT"}},
		"two passwords":               {[]command{serve}, "password_file: password\n" + minimalSettings, testVariables, []string{"password_file", "OPENDIVDB_PASSWORD"}},
		"two keys":                    {[]command{serve, backup}, minimalSettings + "  key_file: key\n  listen: \":7400\"\n", testVariables, []string{"backup.key_file", "OPENDIVDB_BACKUP_KEY"}},
		"empty salt":                  {[]command{serve, backup, rebuild}, minimalSettings, with("OPENDIVDB_SALT", ""), []string{"OPENDIVDB_SALT", "empty"}},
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
			for _, secret := range []string{testPassword, testKey, testSalt, testBackupKey, shortKey} {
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

// The same for the key of the backup. If the program accepted one that the package refuses, it would blame the folder of the database.
func TestShortestBackupKey(t *testing.T) {
	for _, key := range []string{shortKey, shortKey + "s"} {
		loaded, folder := loadText(t, minimalSettings)
		_, optionsErr := loaded.forBackup(environment("OPENDIVDB_BACKUP_KEY", key, "OPENDIVDB_ENCRYPTION_KEY", testKey))
		opened, openErr := replication.OpenBackup(opendivdb.Config{Path: filepath.Join(folder, "data")}, "db.example:7400", key)
		if openErr == nil {
			openErr = opened.Close()
		}
		if isAccepted := len(key) == shortestBackupKey; (optionsErr == nil) != isAccepted || (openErr == nil) != isAccepted {
			t.Errorf("a key with %d characters: the program returned %v, and the package %v", len(key), optionsErr, openErr)
		}
	}
}

// The program must refuse the same keys as the package, whose error cannot say where the key comes from.
func TestShortestEncryptionKey(t *testing.T) {
	for _, key := range []string{shortKey, shortKey + "s"} {
		loaded, folder := loadText(t, minimalSettings)
		_, optionsErr := loaded.forBackup(environment("OPENDIVDB_BACKUP_KEY", testBackupKey, "OPENDIVDB_ENCRYPTION_KEY", key))
		database, openErr := opendivdb.Open(opendivdb.Config{Path: filepath.Join(folder, "data"), EncryptionKey: key})
		if openErr == nil {
			openErr = database.Close()
		}
		if isAccepted := len(key) == shortestEncryptionKey; (optionsErr == nil) != isAccepted || (openErr == nil) != isAccepted {
			t.Errorf("a key with %d characters: the program returned %v, and the package %v", len(key), optionsErr, openErr)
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
	loaded, _ = loadText(t, "password_file: missing\ncertificate: missing\ndatabase:\n  path: data\n  encrypted: false\nbackup:\n  key_file: missing\n")
	if _, err := loaded.forRebuildList(environment("OPENDIVDB_PASSWORD", "", "OPENDIVDB_BACKUP_KEY", "")); err != nil {
		t.Errorf("rebuild-list needs what only serve and backup use: %v", err)
	}
}

// The folder would exist after the certificate was created in it.
func TestDatabaseIsLinkThatLeadsNowhere(t *testing.T) {
	loaded, folder := loadText(t, strings.Replace(minimalSettings, `"certificate"`, `"real/certificate"`, 1))
	if err := os.Symlink(filepath.Join(folder, "real"), filepath.Join(folder, "data")); err != nil {
		t.Fatal(err)
	}
	_, serveErr := loaded.forServe(environment(testVariables...))
	_, backupErr := loaded.forBackup(environment(testVariables...))
	_, promoteErr := loaded.forPromote()
	_, rebuildErr := loaded.forRebuildList(environment(testVariables...))
	for _, err := range []error{serveErr, backupErr, promoteErr, rebuildErr} {
		checkError(t, err, "database.path", "link")
	}
	if _, err := os.Stat(filepath.Join(folder, "real")); err == nil {
		t.Error("the folder of the database was created for the certificate")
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
	forRebuildList, err := loaded.forRebuildList(lookUp)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]any{
		"serve": forServe, "pointer for serve": &forServe,
		"backup": forBackup, "pointer for backup": &forBackup,
		"rebuild-list": forRebuildList, "pointer for rebuild-list": &forRebuildList,
		"exported field":   struct{ Options serveOptions }{forServe},
		"unexported field": struct{ options backupOptions }{forBackup},
	} {
		for _, flags := range []string{"", "+", "#", " ", "0", "-300"} {
			for _, verb := range "vTtbcoOdqxXUeEfFgGspw" {
				format := "%" + flags + string(verb)
				text := strings.ToLower(fmt.Sprintf(format, value))
				for _, secret := range []string{testPassword, testKey, testSalt, testBackupKey} {
					for _, written := range []string{secret, fmt.Sprintf("%x", secret), fmt.Sprintf("% x", secret)} {
						if strings.Contains(text, written) {
							t.Errorf("%s with %s has a secret: %s", name, format, text)
						}
					}
				}
			}
		}
	}
}

func TestWarnings(t *testing.T) {
	loaded, folder := loadText(t, minimalSettings)
	warnings := func(variables ...string) []string {
		t.Helper()
		options, err := loaded.forServe(environment(variables...))
		if err != nil {
			t.Fatal(err)
		}
		return options.warnings
	}
	if found := warnings(testVariables...); len(found) > 0 {
		t.Errorf("there are warnings without a reason: %q", found)
	}

	if err := os.Chmod(filepath.Join(folder, "certificate", keyFileName), 0o644); err != nil {
		t.Fatal(err)
	}
	if found := warnings(testVariables...); len(found) != 1 || !strings.Contains(found[0], keyFileName) || strings.Contains(found[0], folder) {
		t.Errorf("a key that others can read leads to these warnings: %q", found)
	}
}

func TestWarningsAboutSecretsThatOthersCanRead(t *testing.T) {
	loaded, folder := loadText(t, `
address: ":7500"
password_file: "password"
self_signed_folder: "certificate"
database:
  path: "data"
  encryption_key_file: "encryption_key"
  salt_file: "salt"
backup:
  listen: ":7400"
  main: "db.example:7400"
  key_file: "backup_key"
`)
	secrets := map[string]string{
		writeFile(t, testPassword, folder, "password"):    "password_file",
		writeFile(t, testKey, folder, "encryption_key"):   "database.encryption_key_file",
		writeFile(t, testSalt, folder, "salt"):            "database.salt_file",
		writeFile(t, testBackupKey, folder, "backup_key"): "backup.key_file",
	}
	check := func(wanted ...string) {
		t.Helper()
		forServe, serveErr := loaded.forServe(environment())
		forBackup, backupErr := loaded.forBackup(environment())
		if err := errors.Join(serveErr, backupErr); err != nil {
			t.Fatal(err)
		}
		// The backup needs no password.
		ofBackup := slices.DeleteFunc(slices.Clone(wanted), func(setting string) bool { return setting == "password_file" })
		for command, test := range map[string]struct{ found, wanted []string }{"serve": {forServe.warnings, wanted}, "backup": {forBackup.warnings, ofBackup}} {
			if len(test.found) != len(test.wanted) {
				t.Errorf("%s: the warnings are %q, want one for each of %q", command, test.found, test.wanted)
				continue
			}
			for _, setting := range test.wanted {
				if !slices.ContainsFunc(test.found, func(warning string) bool { return strings.HasSuffix(warning, "named in "+setting) }) {
					t.Errorf("%s: no warning is about %s: %q", command, setting, test.found)
				}
			}
			if text := fmt.Sprint(test.found); strings.Contains(text, folder) || strings.Contains(text, testPassword) {
				t.Errorf("%s: a warning shows a path or a secret: %s", command, text)
			}
		}
	}
	check()
	for file, setting := range secrets {
		for _, permissions := range []os.FileMode{0o640, 0o604} {
			if err := os.Chmod(file, permissions); err != nil {
				t.Fatal(err)
			}
			check(setting)
		}
		if err := os.Chmod(file, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for file := range secrets {
		if err := os.Chmod(file, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	check(slices.Collect(maps.Values(secrets))...)
}

func TestWarningsAboutOwnCertificate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		loaded, folder := loadText(t, "certificate: a.crt\ncertificate_key: a.key\n"+minimalSettings)
		certificate, key, err := newCertificate([]string{"db.example"})
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, string(certificate), folder, "a.crt")
		keyFile := writeFile(t, string(key), folder, "a.key")
		check := func(wanted ...string) {
			t.Helper()
			options, err := loaded.forServe(environment(testVariables...))
			if err != nil {
				t.Fatal(err)
			}
			if len(options.warnings) != len(wanted) {
				t.Fatalf("the warnings are %q, want %d", options.warnings, len(wanted))
			}
			for i, text := range wanted {
				if !strings.Contains(options.warnings[i], text) || strings.Contains(options.warnings[i], folder) {
					t.Errorf("the warning is %q, want one with %q", options.warnings[i], text)
				}
			}
		}
		check()
		if err := os.Chmod(keyFile, 0o640); err != nil {
			t.Fatal(err)
		}
		check("certificate_key")
		time.Sleep(11 * 365 * 24 * time.Hour)
		check("certificate_key", "expired")
	})
}
