package opendivdb

import (
	"errors"
	"fmt"
	"math"
	"os"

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
}

// LoadConfig reads a Config from a YAML file with the keys path, encryption_key, memory_limit (in MB) and flush_writes. It ignores other
// keys.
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
	}
	if err := yaml.Unmarshal(content, &file); err != nil {
		return Config{}, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	if file.MemoryLimit > math.MaxInt64/megabyte {
		return Config{}, fmt.Errorf("configuration %s: the memory limit is too large", path)
	}
	config := Config{
		Path:          file.Path,
		EncryptionKey: file.EncryptionKey,
		MemoryLimit:   max(file.MemoryLimit, -1) * megabyte, // A negative limit is an error, however large it is.
		FlushWrites:   file.FlushWrites,
	}
	if err := config.validate(); err != nil {
		return Config{}, fmt.Errorf("configuration %s: %w", path, err)
	}
	return config, nil
}

func (c Config) validate() error {
	switch {
	case c.Path == "":
		return errors.New("no database path")
	case c.MemoryLimit < 0:
		return errors.New("negative memory limit")
	case c.EncryptionKey == "" && c.Salt != "":
		return errors.New("a salt without an encryption key")
	}
	return nil
}
