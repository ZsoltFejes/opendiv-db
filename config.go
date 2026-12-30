package opendivdb

import (
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

const megabyte = 1 << 20

// Config describes a database.
type Config struct {
	// Path is the folder of the database.
	Path string
	// EncryptionKey is the key for the documents, with at least 26 characters that nobody can guess. Documents are not encrypted if it is
	// empty.
	EncryptionKey string
	// Salt is a second part of the key. It is not read from the configuration file, so that the file alone is not enough to read the
	// documents. It can be empty.
	Salt string
	// MemoryLimit is how many bytes of memory the database can use to find documents quickly. With less than it needs for all of them,
	// reading becomes slower. Zero means 64 MB.
	MemoryLimit int64
	// FlushWrites makes each write wait until the document is on the drive, so that a power failure cannot undo it. Writes take much longer
	// with it. Without it, a power failure can undo the writes of about the last second, but not damage earlier ones.
	//
	// Others can read a change, and are told of it, before it is on the drive. If the write then returns an error, they have seen a change
	// that can be gone after a power failure.
	FlushWrites bool
	// KeepDeleted is how long a deleted collection can be restored, before its files are removed. Only the time counts in which the database is
	// open. Zero means 90 days, the shortest time is one day, and KeepForever means that no removal ever begins. It also counts for collections
	// that were deleted before it was changed. Only a removal that has begun is finished in any case. In a replica, it has no effect.
	KeepDeleted time.Duration
	// CollectionChanged is called when a collection was deleted (MarkDeleted), restored (MarkLive) or removed for ever (MarkGone), and after
	// each attempt to remove its files that failed (MarkRemoving, with the reason). If such an attempt failed before the removal began, for
	// example because the drive is full, the collection can still be restored, and Database.DeletedCollections has it. The callback must not
	// use the database, because the collection is locked meanwhile, and it must return soon, because Close waits for it. Several goroutines
	// can call it at the same time. It can be nil, and a replica never calls it.
	CollectionChanged func(collection string, state MarkState, reason error)
}

// LoadConfig reads a Config from a YAML file with the keys path, encryption_key, memory_limit (in MB), flush_writes and keep_deleted
// (in whole days, or never). It ignores other keys.
func LoadConfig(path string) (Config, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("reading configuration: %w", err)
	}
	var file struct {
		Path          string `yaml:"path"`
		EncryptionKey string `yaml:"encryption_key"`
		MemoryLimit   int64  `yaml:"memory_limit"`
		FlushWrites   bool   `yaml:"flush_writes"`
		// A node tells a missing key from one without a value.
		KeepDeleted yaml.Node `yaml:"keep_deleted"`
	}
	if err := yaml.Unmarshal(content, &file); err != nil {
		return Config{}, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	if file.MemoryLimit > math.MaxInt64/megabyte {
		return Config{}, fmt.Errorf("configuration %s: the memory limit is too large", path)
	}
	keepDeleted, err := parseKeepDeleted(&file.KeepDeleted)
	if err != nil {
		return Config{}, fmt.Errorf("configuration %s: %w", path, err)
	}
	config := Config{
		Path:          file.Path,
		EncryptionKey: file.EncryptionKey,
		MemoryLimit:   max(file.MemoryLimit, -1) * megabyte, // A negative limit is an error, however large it is.
		FlushWrites:   file.FlushWrites,
		KeepDeleted:   keepDeleted,
	}
	if err := config.validate(); err != nil {
		return Config{}, fmt.Errorf("configuration %s: %w", path, err)
	}
	return config, nil
}

// parseKeepDeleted returns 0 if the key is missing. An owner who writes 0 can mean at once or never, so that is an error.
func parseKeepDeleted(node *yaml.Node) (time.Duration, error) {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node.IsZero() {
		return 0, nil
	}
	if node.Kind == yaml.ScalarNode && node.ShortTag() == "!!str" && node.Value == "never" {
		return KeepForever, nil
	}
	const day = 24 * time.Hour
	var days int64
	if node.Kind == yaml.ScalarNode && node.ShortTag() == "!!int" && node.Decode(&days) == nil && days >= 1 && days <= int64(KeepForever/day) {
		return time.Duration(days) * day, nil
	}
	return 0, fmt.Errorf("line %d: keep_deleted must be a whole number of days, from 1 to %d, or never", node.Line, int64(KeepForever/day))
}

func (c Config) validate() error {
	switch {
	case c.Path == "":
		return errors.New("no database path")
	case c.MemoryLimit < 0:
		return errors.New("negative memory limit")
	case c.EncryptionKey == "" && c.Salt != "":
		return errors.New("a salt without an encryption key")
	case c.KeepDeleted != 0 && c.KeepDeleted < shortestKeepDeleted:
		return fmt.Errorf("deleted collections would be kept for %v, and the shortest time is %v", c.KeepDeleted, shortestKeepDeleted)
	}
	return nil
}
