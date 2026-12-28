package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// settings is what the settings file says. All commands use the same file, so each checks only what it needs. Texts that are
// not in the file are empty, and an empty text in the file is an error. All paths are absolute.
type settings struct {
	// file is the settings file itself. Relative paths in it start at its folder. If it is a link, that is the folder of the
	// link, because where it leads can change with each version of the settings, for example in Kubernetes.
	file             string
	address          string
	passwordFile     string
	certificate      string
	certificateKey   string
	selfSignedFolder string
	serverNames      []string
	// The packages choose a value for each number that is zero.
	maxDocumentSize  int64
	maxConnections   int
	maxSubscriptions int
	database         databaseSettings
	backup           backupSettings
}

type databaseSettings struct {
	path              string
	encryptionKeyFile string
	saltFile          string
	// encrypted is true unless the file says something else, so that a forgotten key is noticed.
	encrypted    bool
	flushWrites  bool
	cacheTimeout time.Duration
	cacheLimit   int
}

type backupSettings struct {
	// listen is where the main copy waits for backups.
	listen string
	// main is where a backup finds the main copy.
	main    string
	keyFile string
}

// loadSettings reads a settings file. It returns an error for everything in it that has no meaning. What is missing is
// noticed by the commands that need it.
func loadSettings(path string) (settings, error) {
	file, err := filepath.Abs(path)
	if err != nil {
		return settings{}, fmt.Errorf("finding the settings file: %w", err)
	}
	content, err := os.ReadFile(file)
	if err != nil {
		return settings{}, fmt.Errorf("reading the settings: %w", err)
	}
	loaded := settings{file: file, database: databaseSettings{encrypted: true}}
	if err := loaded.read(content); err != nil {
		return settings{}, loaded.problem(err)
	}
	return loaded, nil
}

// problem adds the name of the settings file to an error.
func (s settings) problem(err error) error {
	return fmt.Errorf("settings %s: %w", s.file, err)
}

func (s *settings) read(content []byte) error {
	decoder := yaml.NewDecoder(bytes.NewReader(content))
	var document yaml.Node
	err := decoder.Decode(&document)
	if errors.Is(err, io.EOF) {
		return nil // The file is empty.
	}
	if err != nil {
		return syntaxError(err)
	}
	if err := decoder.Decode(new(yaml.Node)); err == nil {
		return errors.New("there is more than one YAML document in the file")
	} else if !errors.Is(err, io.EOF) {
		return syntaxError(err)
	}
	return s.readers()("", document.Content[0])
}

// syntaxError leaves out the only text of the file that the YAML decoder puts into errors about its syntax: a name after *,
// which can be a password without quotes.
func syntaxError(err error) error {
	message := strings.TrimPrefix(err.Error(), "yaml: ")
	if strings.HasPrefix(message, "unknown anchor") {
		message = "a text that starts with * needs quotes"
	}
	return errors.New(message)
}

// reader stores the value of a key. The errors of readers never contain the value, because it can be a secret that somebody put
// in the wrong place. That is why they don't use the errors of the YAML decoder.
type reader func(key string, value *yaml.Node) error

func (s *settings) readers() reader {
	return section(map[string]reader{
		"address":            text(&s.address),
		"password_file":      s.path(&s.passwordFile),
		"certificate":        s.path(&s.certificate),
		"certificate_key":    s.path(&s.certificateKey),
		"self_signed_folder": s.path(&s.selfSignedFolder),
		"server_names":       texts(&s.serverNames),
		"max_document_size":  wholeNumber(&s.maxDocumentSize),
		"max_connections":    wholeNumber(&s.maxConnections),
		"max_subscriptions":  wholeNumber(&s.maxSubscriptions),
		"database": section(map[string]reader{
			"path":                s.path(&s.database.path),
			"encryption_key_file": s.path(&s.database.encryptionKeyFile),
			"salt_file":           s.path(&s.database.saltFile),
			"encrypted":           yesOrNo(&s.database.encrypted),
			"flush_writes":        yesOrNo(&s.database.flushWrites),
			"cache_timeout":       seconds(&s.database.cacheTimeout),
			"cache_limit":         wholeNumber(&s.database.cacheLimit),
		}),
		"backup": section(map[string]reader{
			"listen":   text(&s.backup.listen),
			"main":     text(&s.backup.main),
			"key_file": s.path(&s.backup.keyFile),
		}),
	})
}

// section reads keys with values. The key of the section itself is empty for the whole file. A section without anything in it is
// fine, because all of its lines can be comments.
func section(readers map[string]reader) reader {
	return func(name string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return nil
		}
		if value.Kind != yaml.MappingNode {
			if name == "" {
				return fmt.Errorf("line %d: the file must consist of keys with values", value.Line)
			}
			return wrongValue(name, value, "must have keys with values below it")
		}
		found := make(map[string]bool)
		for i := 0; i < len(value.Content); i += 2 {
			key, keyValue := value.Content[i], value.Content[i+1]
			fullKey := strings.TrimPrefix(name+"."+key.Value, ".")
			read, known := readers[key.Value]
			if !known {
				return unknownKey(fullKey, key)
			}
			if found[key.Value] {
				return fmt.Errorf("line %d: %q is there twice", key.Line, fullKey)
			}
			found[key.Value] = true
			if err := read(fullKey, keyValue); err != nil {
				return err
			}
		}
		return nil
	}
}

// keyPattern is what a misspelled key looks like.
var keyPattern = regexp.MustCompile(`^[A-Za-z_.-]{1,60}$`)

// unknownKey shows only what looks like a key, because other text can be a secret in the wrong place.
func unknownKey(fullKey string, key *yaml.Node) error {
	if keyPattern.MatchString(fullKey) {
		return fmt.Errorf("line %d: unknown key %q", key.Line, fullKey)
	}
	return fmt.Errorf("line %d: unknown key", key.Line)
}

func text(destination *string) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		switch {
		case isNull(value) || isText(value) && value.Value == "":
			return noValue(key, value)
		case !isText(value):
			return wrongValue(key, value, "must be a text. It may need quotes")
		}
		*destination = value.Value
		return nil
	}
}

func (s *settings) path(destination *string) reader {
	return func(key string, value *yaml.Node) error {
		if err := text(destination)(key, value); err != nil {
			return err
		}
		if filepath.IsAbs(*destination) {
			*destination = filepath.Clean(*destination)
		} else {
			*destination = filepath.Join(filepath.Dir(s.file), *destination)
		}
		return nil
	}
}

func texts(destination *[]string) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		if value.Kind != yaml.SequenceNode {
			return wrongValue(key, value, `must be a list, for example ["a", "b"]`)
		}
		for _, element := range value.Content {
			var next string
			if err := text(&next)(key, element); err != nil {
				return err
			}
			*destination = append(*destination, next)
		}
		return nil
	}
}

func wholeNumber[number int | int64](destination *number) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		// The decoder would cut off decimal places without an error.
		if value.ShortTag() != "!!int" || value.Decode(destination) != nil || *destination < 0 {
			return wrongValue(key, value, "must be a whole number and not negative")
		}
		return nil
	}
}

func seconds(destination *time.Duration) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		var number float64
		isNumber := value.ShortTag() == "!!int" || value.ShortTag() == "!!float"
		isNumber = isNumber && value.Decode(&number) == nil
		nanoseconds := number * float64(time.Second)
		// A Duration ends after 292 years. The comparison is also false for a value that is not a number.
		if !isNumber || !(nanoseconds >= 0 && nanoseconds < math.MaxInt64) {
			return wrongValue(key, value, "must be a number of seconds, not negative and below 292 years")
		}
		*destination = time.Duration(nanoseconds)
		return nil
	}
}

func yesOrNo(destination *bool) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		if value.Decode(destination) != nil {
			return wrongValue(key, value, "must be true or false")
		}
		return nil
	}
}

// target returns the value that an alias stands for, and every other value unchanged.
func target(value *yaml.Node) *yaml.Node {
	if value.Kind == yaml.AliasNode {
		return value.Alias
	}
	return value
}

func isNull(value *yaml.Node) bool { return value.ShortTag() == "!!null" }

func isText(value *yaml.Node) bool { return value.ShortTag() == "!!str" }

func noValue(key string, value *yaml.Node) error {
	return wrongValue(key, value, "has no value. Remove the line if it is not needed")
}

func wrongValue(key string, value *yaml.Node, problem string) error {
	return fmt.Errorf("line %d: %s %s", value.Line, key, problem)
}
