package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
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
	// A number that is not in the file is zero, and the packages choose a value for it.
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
	encrypted   bool
	flushWrites bool
	// memoryLimit is in bytes.
	memoryLimit int64
	// keepDeleted is zero if it is not in the file.
	keepDeleted time.Duration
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

// yamlLine finds the line in an error of the YAML decoder, which can be one too low. It is not there for the first line, and for
// some errors not at all.
var yamlLine = regexp.MustCompile(`^yaml: line (\d+): `)

// syntaxError does not show the error of the YAML decoder. It is hard to understand, and can have a part of the file in it.
func syntaxError(err error) error {
	line := "1"
	if found := yamlLine.FindStringSubmatch(err.Error()); found != nil {
		line = found[1]
	}
	return fmt.Errorf("this is not valid YAML at or after line %s. Indent lines with spaces and not with tabs, "+
		"and put texts with special characters into quotes, for example those that start with * or @", line)
}

// reader stores the value of a key. The errors of readers never contain the value, because it can be a secret that somebody put
// in the wrong place. That is why they don't use the errors of the YAML decoder.
type reader func(key string, value *yaml.Node) error

func (s *settings) readers() reader {
	return section(map[string]reader{
		"address":            address(&s.address, canListen, `a port such as ":7500", or an address of this computer with a port such as "localhost:7500"`),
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
			"memory_limit":        megabytes(&s.database.memoryLimit),
			"keep_deleted":        daysOrNever(&s.database.keepDeleted),
		}),
		"backup": section(map[string]reader{
			"listen":   address(&s.backup.listen, canListen, `a port such as ":7400", or an address of this computer with a port such as "localhost:7400"`),
			"main":     address(&s.backup.main, canConnect, `the name or IP address of the main copy with a port, such as "db.example:7400"`),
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
				return unknownKey(fullKey, key, keyValue)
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
var keyPattern = regexp.MustCompile(`^[A-Za-z_]{1,20}$`)

// unknownKey shows only what looks like a key with a value, because other text can be a secret in the wrong place. A short secret
// that consists of letters and has a value behind it is still shown, because misspelled keys look the same.
func unknownKey(fullKey string, key, value *yaml.Node) error {
	switch {
	case keyPattern.MatchString(key.Value) && !isNull(value):
		return fmt.Errorf("line %d: unknown key %q", key.Line, fullKey)
	case strings.Contains(key.Value, "."):
		return fmt.Errorf(`line %d: unknown key. A key such as database.path must be written as "path" below "database:"`, key.Line)
	}
	return fmt.Errorf("line %d: unknown key, which is not shown here because it can be a secret in the wrong place", key.Line)
}

// below explains where a key with a dot belongs in the file.
func below(fullKey string) string {
	section, key, found := strings.Cut(fullKey, ".")
	if !found {
		return fullKey
	}
	return fmt.Sprintf("%s (%s below %q)", fullKey, key, section+":")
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

// address reads a text that valid accepts. The packages would notice a wrong one too, but show it in their errors.
func address(destination *string, valid func(address string) bool, description string) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		if !isText(value) || !valid(value.Value) {
			return wrongValue(key, value, "must be "+description+", in quotes")
		}
		*destination = value.Value
		return nil
	}
}

// canListen accepts addresses for net.Listen.
func canListen(address string) bool {
	host, port, err := net.SplitHostPort(address)
	return err == nil && isPort(port) && (host == "" || isIPAddress(host) || isHostName(host))
}

// canConnect accepts what the package replication can connect to. It puts the address into a URL.
func canConnect(address string) bool {
	if strings.ContainsAny(address, "/?#@") {
		return false
	}
	_, _, err := net.SplitHostPort(address)
	parsed, urlErr := url.Parse("https://" + address)
	if err != nil || urlErr != nil {
		return false
	}
	host := parsed.Hostname()
	return isPort(parsed.Port()) && host != "" && (isIPAddress(host) || !endsWithNumber(host))
}

func isPort(text string) bool {
	_, err := strconv.ParseUint(text, 10, 16)
	return err == nil
}

func (s *settings) path(destination *string) reader {
	return func(key string, value *yaml.Node) error {
		if err := text(destination)(key, value); err != nil {
			return err
		}
		if strings.HasPrefix(*destination, "~") {
			return wrongValue(key, value, "starts with ~, which only a shell understands. Write the whole path")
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
			if err := text(&next)("an entry of "+key, element); err != nil {
				return err
			}
			*destination = append(*destination, next)
		}
		return nil
	}
}

// Numbers are written with digits only, because YAML reads 010 as 8. Zero has an error of its own: to the packages it means the
// default, and whoever writes it wants something else, such as no limit.
var wholeNumberPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)$`)

const megabyte = 1 << 20

func wholeNumber[number int | int64](destination *number) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		if !wholeNumberPattern.MatchString(value.Value) || value.Decode(destination) != nil {
			return wrongValue(key, value, "must be a whole number such as 1000, not negative and without a zero in front")
		}
		if *destination == 0 {
			return wrongValue(key, value, "must be at least 1. For the default, remove this line")
		}
		return nil
	}
}

// megabytes reads a number of megabytes and stores bytes.
func megabytes(destination *int64) reader {
	return func(key string, value *yaml.Node) error {
		var number int64
		if err := wholeNumber(&number)(key, value); err != nil {
			return err
		}
		if number > math.MaxInt64/megabyte {
			return wrongValue(key, value, "is too large")
		}
		*destination = number * megabyte
		return nil
	}
}

func daysOrNever(destination *time.Duration) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		if isText(value) && value.Value == "never" {
			*destination = opendivdb.KeepForever
			return nil
		}
		const day = 24 * time.Hour
		const most = int64(opendivdb.KeepForever / day)
		var days int64
		if wholeNumber(&days)(key, value) != nil || days > most {
			return wrongValue(key, value, fmt.Sprintf("must be a whole number of days, from 1 to %d, or never", most))
		}
		*destination = time.Duration(days) * day
		return nil
	}
}

func yesOrNo(destination *bool) reader {
	return func(key string, value *yaml.Node) error {
		value = target(value)
		if isNull(value) {
			return noValue(key, value)
		}
		// The decoder would also accept some other words, but not all.
		if value.ShortTag() != "!!bool" || value.Decode(destination) != nil {
			return wrongValue(key, value, "must be true or false, without quotes")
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
