package opendivdb_test

import (
	"errors"
	"io/fs"
	"path/filepath"
	"testing"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

func TestLoadConfig(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yml")
	writeFile(t, `
encryption_key: "a key that nobody can guess"
salt: "not read from the file"
path: "db"
memory_limit: 20
cache_limit: 30
flush_writes: true
replication_pass: "ignored"
replication_nodes:
  replica: localhost:8080
`, file)
	config, err := opendivdb.LoadConfig(file)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := opendivdb.Config{Path: "db", EncryptionKey: testKey, MemoryLimit: 20 << 20, FlushWrites: true}
	if config != want {
		t.Errorf("LoadConfig returned %+v, want %+v", config, want)
	}
}

func TestLoadConfigWithPathOnly(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yml")
	writeFile(t, "path: db", file)
	config, err := opendivdb.LoadConfig(file)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if want := (opendivdb.Config{Path: "db"}); config != want {
		t.Errorf("LoadConfig returned %+v, want %+v", config, want)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	directory := t.TempDir()
	if _, err := opendivdb.LoadConfig(filepath.Join(directory, "missing.yml")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("LoadConfig of a missing file returned %v, want fs.ErrNotExist", err)
	}
	for name, content := range map[string]string{
		"no path": "memory_limit: 5", "empty": "", "not YAML": "path: [", "wrong type": "path: db\nmemory_limit: many",
		"negative limit": "path: db\nmemory_limit: -1", "more than anybody has": "path: db\nmemory_limit: 17592186044417",
	} {
		file := filepath.Join(directory, "config.yml")
		writeFile(t, content, file)
		if _, err := opendivdb.LoadConfig(file); err == nil {
			t.Errorf("LoadConfig accepted a file with %s", name)
		}
	}
}
