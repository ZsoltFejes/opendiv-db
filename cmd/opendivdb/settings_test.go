package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const allSettings = `
address: ":7500"
password_file: "secrets/password"

certificate: "server.crt"
certificate_key: "../server.key"
self_signed_folder: "certificate"
server_names: ["db.example", "10.0.0.7"]

max_document_size: 5000
max_connections: 20
max_subscriptions: 30

database:
  path: "data"
  encryption_key_file: "/run/other/../secrets/encryption_key"
  salt_file: "secrets/salt"
  encrypted: false
  flush_writes: true
  cache_timeout: 1.5
  cache_limit: 40

backup:
  listen: ":7400"
  main: "db.example:7400"
  key_file: "secrets/backup_key"
`

func writeFile(t testing.TB, content string, path ...string) string {
	t.Helper()
	file := filepath.Join(path...)
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func mustLoad(t testing.TB, file string) settings {
	t.Helper()
	loaded, err := loadSettings(file)
	if err != nil {
		t.Fatal(err)
	}
	return loaded
}

// checkError reports an error that does not have all the wanted texts.
func checkError(t testing.TB, err error, wanted ...string) {
	t.Helper()
	if err == nil {
		t.Errorf("there is no error, want one with %q", wanted)
		return
	}
	for _, text := range wanted {
		if !strings.Contains(err.Error(), text) {
			t.Errorf("the error does not contain %q: %v", text, err)
		}
	}
}

func TestAllSettings(t *testing.T) {
	folder := t.TempDir()
	file := writeFile(t, allSettings, folder, "config", "opendivdb.yml")
	want := settings{
		file:             file,
		address:          ":7500",
		passwordFile:     filepath.Join(folder, "config", "secrets", "password"),
		certificate:      filepath.Join(folder, "config", "server.crt"),
		certificateKey:   filepath.Join(folder, "server.key"),
		selfSignedFolder: filepath.Join(folder, "config", "certificate"),
		serverNames:      []string{"db.example", "10.0.0.7"},
		maxDocumentSize:  5000,
		maxConnections:   20,
		maxSubscriptions: 30,
		database: databaseSettings{
			path:              filepath.Join(folder, "config", "data"),
			encryptionKeyFile: "/run/secrets/encryption_key",
			saltFile:          filepath.Join(folder, "config", "secrets", "salt"),
			encrypted:         false,
			flushWrites:       true,
			cacheTimeout:      1500 * time.Millisecond,
			cacheLimit:        40,
		},
		backup: backupSettings{
			listen:  ":7400",
			main:    "db.example:7400",
			keyFile: filepath.Join(folder, "config", "secrets", "backup_key"),
		},
	}
	if loaded := mustLoad(t, file); !reflect.DeepEqual(loaded, want) {
		t.Errorf("loadSettings returned\n%+v, want\n%+v", loaded, want)
	}
}

func TestNoSettings(t *testing.T) {
	for name, content := range map[string]string{
		"empty file":     "",
		"only a comment": "# address: \":7500\"\n",
		"only a start":   "---\n",
		"empty sections": "database:\nbackup:\n  # listen: \":7400\"\n",
	} {
		file := writeFile(t, content, t.TempDir(), "opendivdb.yml")
		want := settings{file: file, database: databaseSettings{encrypted: true}}
		if loaded := mustLoad(t, file); !reflect.DeepEqual(loaded, want) {
			t.Errorf("%s: loadSettings returned %+v, want %+v", name, loaded, want)
		}
	}
}

func TestYesAndNo(t *testing.T) {
	loaded := mustLoad(t, writeFile(t, "database:\n  encrypted: no\n  flush_writes: yes\n", t.TempDir(), "opendivdb.yml"))
	if loaded.database.encrypted || !loaded.database.flushWrites {
		t.Errorf("encrypted is %t and flush_writes is %t", loaded.database.encrypted, loaded.database.flushWrites)
	}
}

func TestRelativePathOfTheSettingsFile(t *testing.T) {
	folder := t.TempDir()
	writeFile(t, `password_file: "password"`, folder, "config", "opendivdb.yml")
	t.Chdir(folder)
	loaded := mustLoad(t, filepath.Join("config", "opendivdb.yml"))
	t.Chdir(t.TempDir())
	found, foundErr := os.Stat(filepath.Dir(loaded.passwordFile))
	want, wantErr := os.Stat(filepath.Join(folder, "config"))
	if err := errors.Join(foundErr, wantErr); err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(found, want) {
		t.Errorf("password_file is %s, want it in %s", loaded.passwordFile, folder)
	}
}

func TestSettingsFileIsLink(t *testing.T) {
	folder := t.TempDir()
	file := writeFile(t, `password_file: "password"`, folder, "version-1", "opendivdb.yml")
	link := filepath.Join(folder, "opendivdb.yml")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	if loaded := mustLoad(t, link); loaded.passwordFile != filepath.Join(folder, "password") {
		t.Errorf("password_file is %s, want it next to the link", loaded.passwordFile)
	}
}

func TestMissingSettingsFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "missing.yml")
	_, err := loadSettings(file)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("loadSettings returned %v, want fs.ErrNotExist", err)
	}
	checkError(t, err, file)
}

func TestWrongSettings(t *testing.T) {
	for content, wanted := range map[string][]string{
		"\nadress: x":                                {"line 2", `"adress"`},
		"database:\n  pth: x":                        {"line 2", `"database.pth"`},
		"backup:\n  database: {}":                    {"line 2", `"backup.database"`},
		"path: x":                                    {"line 1", `"path"`},
		"address: a\naddress: b":                     {"line 2", `"address"`, "twice"},
		"database: {}\ndatabase: {}":                 {"line 2", `"database"`, "twice"},
		"backup:\n  main: a\n  listen: b\n  main: c": {"line 4", `"backup.main"`, "twice"},
		"address: a\n---\naddress: b":                {"more than one"},
		"address: a\n---\n[":                         {"line"},
		"address: a\n]":                              {"line"},
		"- address":                                  {"line 1"},
		"address":                                    {"line 1"},
		"address: 7500":                              {"line 1", "address", "text"},
		"address: [a]":                               {"address", "text"},
		"address: !secret a":                         {"address", "text"},
		"address:":                                   {"address", "no value"},
		`password_file: ""`:                          {"password_file", "no value"},
		"database:\n  path: ~":                       {"line 2", "database.path", "no value"},
		"database: data":                             {"database"},
		"server_names: db.example":                   {"server_names", "list"},
		"server_names: [a, [b]]":                     {"server_names", "text"},
		`server_names: [a, ""]`:                      {"server_names", "no value"},
		"server_names:":                              {"server_names", "no value"},
		"max_document_size: -1":                      {"max_document_size", "whole number"},
		"max_connections: -1":                        {"max_connections", "whole number"},
		"max_connections: 1.5":                       {"max_connections", "whole number"},
		"max_connections: 99999999999999999999":      {"max_connections", "whole number"},
		"max_subscriptions: many":                    {"max_subscriptions", "whole number"},
		"max_subscriptions:":                         {"max_subscriptions", "no value"},
		"database:\n  cache_limit: -1":               {"database.cache_limit", "whole number"},
		"database:\n  cache_timeout: -0.5":           {"database.cache_timeout", "seconds"},
		"database:\n  cache_timeout: .nan":           {"database.cache_timeout", "seconds"},
		"database:\n  cache_timeout: .inf":           {"database.cache_timeout", "seconds"},
		"database:\n  cache_timeout: 1e10":           {"database.cache_timeout", "seconds"},
		"database:\n  cache_timeout: soon":           {"database.cache_timeout", "seconds"},
		"database:\n  encrypted: 0":                  {"database.encrypted", "true or false"},
		"database:\n  encrypted: \"false\"":          {"database.encrypted", "true or false"},
		"database:\n  flush_writes: maybe":           {"database.flush_writes", "true or false"},
		"backup: &a\n  backup: *a":                   {`"backup.backup"`},
		"server_names: &a [*a]":                      {"server_names", "text"},
	} {
		file := writeFile(t, content, t.TempDir(), "opendivdb.yml")
		_, err := loadSettings(file)
		if err == nil {
			t.Errorf("loadSettings accepted %q", content)
			continue
		}
		checkError(t, err, append(wanted, file)...)
	}
}

// Somebody can write a secret into the settings file by mistake, and the errors of the YAML decoder have parts of it.
func TestWrongSettingsDoNotShowSecrets(t *testing.T) {
	for _, content := range []string{
		"password: hunter2",
		"password: *hunter2",
		"password: !hunter2 x",
		"password: &hunter2",
		"password: 'hunter2",
		"password: \"hunter2\\q\"",
		"password: a: hunter2",
		"password: @hunter2",
		"password: `hunter2",
		"password: {hunter2",
		"password: %hunter2\n\t- x",
		"password:hunter2",
		"password_file: [hunter2]",
		"password_file: !hunter2 x",
		"hunter2: x",
		"hunter2",
		"database: hunter2",
		"database: {hunter2: x}",
		"database: {hunter2: x, hunter2: x}",
		"database: {encryption_key: hunter2}",
		"max_connections: hunter2",
		"max_connections: !hunter2 5",
		"database: {cache_timeout: !hunter2 5}",
		"server_names: hunter2",
		"backup:\n  key: hunter2",
		"address: a\n---\npassword: *hunter2",
	} {
		_, err := loadSettings(writeFile(t, content, t.TempDir(), "opendivdb.yml"))
		if err == nil {
			t.Errorf("loadSettings accepted %q", content)
		} else if strings.Contains(err.Error(), "hunt") {
			t.Errorf("the error for %q has a part of the secret: %v", content, err)
		}
	}
}
