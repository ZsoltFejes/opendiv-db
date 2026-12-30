package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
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
  memory_limit: 40
  keep_deleted: 30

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
			memoryLimit:       40 << 20,
			keepDeleted:       30 * 24 * time.Hour,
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

func TestKeepDeleted(t *testing.T) {
	for value, want := range map[string]time.Duration{
		"1": 24 * time.Hour, "106751": 106751 * 24 * time.Hour, "never": opendivdb.KeepForever, `"never"`: opendivdb.KeepForever,
	} {
		loaded, _ := loadText(t, "database:\n  keep_deleted: "+value)
		if loaded.database.keepDeleted != want {
			t.Errorf("%s means %v, want %v", value, loaded.database.keepDeleted, want)
		}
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

func TestAddressForListening(t *testing.T) {
	for _, address := range []string{":7500", "localhost:7500", "0.0.0.0:7500", "127.0.0.1:0", "[::]:7500", "[fe80::1%en0]:7500", "my_host.example:7500"} {
		content := fmt.Sprintf("address: %q\nbackup:\n  listen: %q\n", address, address)
		loaded := mustLoad(t, writeFile(t, content, t.TempDir(), "opendivdb.yml"))
		if loaded.address != address || loaded.backup.listen != address {
			t.Errorf("%s is read as %s and %s", address, loaded.address, loaded.backup.listen)
		}
	}
}

func TestAddressOfTheMainCopy(t *testing.T) {
	for _, address := range []string{"db.example:7400", "127.0.0.1:7400", "[::1]:7400", "[fe80::1%25en0]:7400", "bücher.example:7400"} {
		loaded := mustLoad(t, writeFile(t, fmt.Sprintf("backup:\n  main: %q\n", address), t.TempDir(), "opendivdb.yml"))
		if loaded.backup.main != address {
			t.Errorf("%s is read as %s", address, loaded.backup.main)
		}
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
		"\nadress: x":                {"line 2", `"adress"`},
		"database:\n  pth: x":        {"line 2", `"database.pth"`},
		"backup:\n  database: {}":    {"line 2", `"backup.database"`},
		"path: x":                    {"line 1", `"path"`},
		"address: a:1\naddress: b:1": {"line 2", `"address"`, "twice"},
		"database: {}\ndatabase: {}": {"line 2", `"database"`, "twice"},
		"backup:\n  main: a:1\n  listen: b:1\n  main: c:1": {"line 4", `"backup.main"`, "twice"},
		"address: a:1\n---\naddress: b:1":                  {"more than one"},
		"address: a:1\n---\n[":                             {"not valid YAML", "line 3"},
		"address: a:1\n]":                                  {"not valid YAML", "line"},
		"- address":                                        {"line 1"},
		"address":                                          {"line 1"},
		"address: 7500":                                    {"line 1", "address", "\":7500\""},
		"address: [a]":                                     {"address", "\":7500\""},
		"address: !secret a":                               {"address", "\":7500\""},
		"address:":                                         {"address", "no value"},
		`password_file: ""`:                                {"password_file", "no value"},
		"database:\n  path: ~":                             {"line 2", "database.path", "no value"},
		"database: data":                                   {"database"},
		"server_names: db.example":                         {"server_names", "list"},
		"server_names: [a, [b]]":                           {"server_names", "text"},
		`server_names: [a, ""]`:                            {"server_names", "no value"},
		"server_names:":                                    {"server_names", "no value"},
		"max_document_size: -1":                            {"max_document_size", "whole number"},
		"max_connections: -1":                              {"max_connections", "whole number"},
		"max_connections: 1.5":                             {"max_connections", "whole number"},
		"max_connections: 99999999999999999999":            {"max_connections", "whole number"},
		"max_subscriptions: many":                          {"max_subscriptions", "whole number"},
		"max_subscriptions:":                               {"max_subscriptions", "no value"},
		"database:\n  memory_limit: -1":                    {"database.memory_limit", "whole number"},
		"database:\n  memory_limit: 1.5":                   {"database.memory_limit", "whole number"},
		"database:\n  memory_limit: 8796093022208":         {"database.memory_limit", "too large"},
		"database:\n  keep_deleted:":                       {"line 2", "database.keep_deleted", "no value"},
		"database:\n  keep_deleted: 0":                     {"line 2", "database.keep_deleted", "from 1", "never"},
		"database:\n  keep_deleted: -1":                    {"database.keep_deleted", "from 1", "never"},
		"database:\n  keep_deleted: 1.5":                   {"database.keep_deleted", "from 1", "never"},
		"database:\n  keep_deleted: 106752":                {"database.keep_deleted", "from 1 to 106751", "never"},
		"database:\n  keep_deleted: [never]":               {"database.keep_deleted", "from 1", "never"},
		"database:\n  encrypted: 0":                        {"database.encrypted", "true or false"},
		"database:\n  encrypted: \"false\"":                {"database.encrypted", "true or false"},
		"database:\n  flush_writes: maybe":                 {"database.flush_writes", "true or false"},
		"backup: &a\n  backup: *a":                         {`"backup.backup"`},
		"server_names: &a [*a]":                            {"server_names", "text"},

		"address: \"7500\"":                   {"line 1", "address", "\":7500\""},
		"address: localhost":                  {"address", "port"},
		"address: \"localhost:\"":             {"address", "port"},
		"address: a:https":                    {"address", "port"},
		"address: a:65536":                    {"address", "port"},
		"address: \"*:7500\"":                 {"address"},
		"address: 192.168.1.300:7500":         {"address"},
		"address: a b:7500":                   {"address"},
		"backup:\n  listen: 7400":             {"backup.listen", "\":7400\""},
		"backup:\n  main: db.example":         {"line 2", "backup.main", "\"db.example:7400\""},
		"backup:\n  main: \":7400\"":          {"backup.main", "\"db.example:7400\""},
		"backup:\n  main: https://a:1":        {"backup.main"},
		"backup:\n  main: a@b:1":              {"backup.main"},
		"backup:\n  main: a b:1":              {"backup.main"},
		"backup:\n  main: a:x":                {"backup.main"},
		"backup:\n  main: 192.168.1.300:7400": {"backup.main"},
		"backup:\n  main: a:1/b":              {"backup.main"},
		"backup:\n  main: ::1:7400":           {"backup.main"},

		// Zero would silently mean the default, although it looks like none, or like no limit.
		"max_document_size: 0":         {"line 1", "max_document_size", "at least 1", "default"},
		"max_connections: 0":           {"max_connections", "at least 1", "default"},
		"max_subscriptions: 0":         {"max_subscriptions", "at least 1", "default"},
		"database:\n  memory_limit: 0": {"database.memory_limit", "at least 1", "default"},

		"database.path: data":            {"line 1", `below "database:"`},
		"max_connections: 010":           {"max_connections", "whole number"},
		"max_connections: 0x10":          {"max_connections", "whole number"},
		"max_connections: 1_000":         {"max_connections", "whole number"},
		"max_connections: \"5\"":         {"max_connections", "whole number"},
		"database:\n  encrypted: no":     {"database.encrypted", "true or false"},
		"database:\n  encrypted: \"no\"": {"database.encrypted", "true or false"},
		"database:\n  flush_writes: yes": {"database.flush_writes", "true or false"},

		"password_file: ~/password":             {"line 1", "password_file", "~"},
		"certificate: ~/a":                      {"certificate", "~"},
		"certificate_key: ~/a":                  {"certificate_key", "~"},
		"self_signed_folder: \"~\"":             {"self_signed_folder", "~"},
		"database:\n  path: ~somebody/data":     {"line 2", "database.path", "~"},
		"database:\n  encryption_key_file: ~/a": {"database.encryption_key_file", "~"},
		"database:\n  salt_file: ~/a":           {"database.salt_file", "~"},
		"backup:\n  key_file: ~/a":              {"backup.key_file", "~"},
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
		"correct-hunter-battery-staple: x",
		"hunterabchunterabchunterabc: x",
		"{hunterabc}",
		"database: {hunterabc}",
		"hunterabc:",
		"address: hunter2",
		"address: hunter2 hunter2:7500",
		"address: a:hunter2",
		"address: \"hunter2:\"",
		"backup: {listen: hunter2}",
		"backup: {main: hunter2}",
		"backup: {main: hunter2 x:7400}",
		"backup: {main: \"%hunter2:7400\"}",
		"backup: {main: hunter2@a:7400}",
		"password_file: ~hunter2",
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
		"database: {memory_limit: !hunter2 5}",
		"database: {keep_deleted: hunter2}",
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
