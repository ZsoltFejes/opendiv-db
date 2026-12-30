package opendivdb_test

import (
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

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
keep_deleted: 30
replication_pass: "ignored"
replication_nodes:
  replica: localhost:8080
`, file)
	config, err := opendivdb.LoadConfig(file)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	want := opendivdb.Config{Path: "db", EncryptionKey: testKey, MemoryLimit: 20 << 20, FlushWrites: true, KeepDeleted: 30 * 24 * time.Hour}
	if !reflect.DeepEqual(config, want) {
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
	if want := (opendivdb.Config{Path: "db"}); !reflect.DeepEqual(config, want) {
		t.Errorf("LoadConfig returned %+v, want %+v", config, want)
	}
}

func TestLoadConfigKeepDeleted(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config.yml")
	const day = 24 * time.Hour
	for value, want := range map[string]time.Duration{
		"1": day, "90": 90 * day, "106751": 106751 * day, "never": opendivdb.KeepForever, `"never"`: opendivdb.KeepForever,
		"&days 5\nother: *days": 5 * day,
	} {
		writeFile(t, "path: db\nkeep_deleted: "+value, file)
		if config, err := opendivdb.LoadConfig(file); err != nil || config.KeepDeleted != want {
			t.Errorf("with keep_deleted %s, LoadConfig returned %v, %v, want %v", value, config.KeepDeleted, err, want)
		}
	}
	for _, value := range []string{
		"0", "-1", "-0", "1.5", "2.0", "1e2", `"30"`, "", "~", "null", "forever", "Never", "30d", "90 days", "true", "[30]", "{days: 30}", "106752",
		"99999999999999999999", "2024-01-01", ".inf",
	} {
		writeFile(t, "path: db\nkeep_deleted: "+value, file)
		if config, err := opendivdb.LoadConfig(file); err == nil || !strings.Contains(err.Error(), "keep_deleted") {
			t.Errorf("with keep_deleted %q, LoadConfig returned %v, %v, want an error with the name of the key", value, config.KeepDeleted, err)
		}
	}
}

func TestKeepDeletedIsTooShort(t *testing.T) {
	for _, tooShort := range []time.Duration{-1, 1, 24*time.Hour - 1, math.MinInt64} {
		config := opendivdb.Config{Path: filepath.Join(t.TempDir(), "db"), KeepDeleted: tooShort}
		if _, err := opendivdb.Open(config); err == nil {
			t.Errorf("Open accepted %v", tooShort)
		}
		if _, err := opendivdb.OpenReplica(config); err == nil {
			t.Errorf("OpenReplica accepted %v", tooShort)
		}
		if _, err := os.Stat(config.Path); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("a folder was created with %v", tooShort)
		}
	}
	closeNow(t, open(t, opendivdb.Config{Path: t.TempDir(), KeepDeleted: 24 * time.Hour}))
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
