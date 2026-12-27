package opendivdb

import (
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	defaultCacheTimeout = 5 * time.Minute
	defaultCacheLimit   = 1000
)

// Config describes a database.
type Config struct {
	// Path is the folder of the database.
	Path string
	// EncryptionKey and Salt together form the key for the documents. Documents are not encrypted if both are empty.
	EncryptionKey string
	// Salt is not read from the configuration file, so that the file alone is not enough to read the documents.
	Salt string
	// CacheTimeout is how long after its last use a document can still be returned from memory. Zero means 5 minutes.
	CacheTimeout time.Duration
	// CacheLimit is the number of documents kept in memory. Zero means 1000.
	CacheLimit int
	// FlushWrites makes each write wait until the document is on the drive, so that a power failure cannot damage it.
	// Writes take much longer with it.
	FlushWrites bool
}

// LoadConfig reads a Config from a YAML file with the keys path, encryption_key, cache_timeout (in seconds), cache_limit
// and flush_writes. It ignores other keys.
func LoadConfig(path string) (Config, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("reading configuration: %w", err)
	}
	var file struct {
		Path          string  `yaml:"path"`
		EncryptionKey string  `yaml:"encryption_key"`
		CacheTimeout  float64 `yaml:"cache_timeout"`
		CacheLimit    int     `yaml:"cache_limit"`
		FlushWrites   bool    `yaml:"flush_writes"`
	}
	if err := yaml.Unmarshal(content, &file); err != nil {
		return Config{}, fmt.Errorf("parsing configuration %s: %w", path, err)
	}
	config := Config{
		Path:          file.Path,
		EncryptionKey: file.EncryptionKey,
		CacheTimeout:  time.Duration(file.CacheTimeout * float64(time.Second)),
		CacheLimit:    file.CacheLimit,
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
	case c.CacheTimeout < 0:
		return errors.New("negative cache timeout")
	case c.CacheLimit < 0:
		return errors.New("negative cache limit")
	}
	return nil
}

func (c Config) withDefaults() Config {
	if c.CacheTimeout == 0 {
		c.CacheTimeout = defaultCacheTimeout
	}
	if c.CacheLimit == 0 {
		c.CacheLimit = defaultCacheLimit
	}
	return c
}
