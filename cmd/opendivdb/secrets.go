package main

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"unicode"
)

// secretSource says where a secret comes from: from the file that a setting names, or from an environment variable. Its errors
// never contain the secret.
type secretSource struct {
	// name is how errors call the secret.
	name     string
	setting  string
	variable string
}

var (
	passwordSource      = secretSource{name: "the password", setting: "password_file", variable: "OPENDIVDB_PASSWORD"}
	encryptionKeySource = secretSource{name: "the encryption key", setting: "database.encryption_key_file", variable: "OPENDIVDB_ENCRYPTION_KEY"}
	saltSource          = secretSource{name: "the salt", setting: "database.salt_file", variable: "OPENDIVDB_SALT"}
	backupKeySource     = secretSource{name: "the key of the backup", setting: "backup.key_file", variable: "OPENDIVDB_BACKUP_KEY"}
)

// origin names the places where the secret can come from, for errors about its value.
func (s secretSource) origin() string {
	return s.setting + " or the variable " + s.variable
}

// read returns an empty text if there is neither a file nor a variable. A file or a variable that is there but blank is an
// error, because somebody wanted a secret and would not notice that there is none. One line break at the end of the file is
// ignored, because editors add it. Everything else counts, also spaces and what is in the variable.
func (s secretSource) read(file string, environment func(string) (string, bool)) (string, error) {
	secret, inVariable := environment(s.variable)
	switch {
	case file != "" && inVariable:
		return "", fmt.Errorf("%s comes from both %s and the variable %s, and only one is allowed", s.name, s.setting, s.variable)
	case inVariable && isBlank(secret):
		return "", fmt.Errorf("the variable %s is empty, or nothing in it can be seen", s.variable)
	case inVariable || file == "":
		return secret, nil
	}
	content, err := readFile(s.setting, file)
	if err != nil {
		return "", err
	}
	if isBlank(string(content)) {
		return "", fmt.Errorf("the file named in %s is empty, or nothing in it can be seen", s.setting)
	}
	if line, found := bytes.CutSuffix(content, []byte("\n")); found {
		content = bytes.TrimSuffix(line, []byte("\r"))
	}
	return string(content), nil
}

// fileWarnings returns a warning if others can read the file from which the secret comes.
func (s secretSource) fileWarnings(file string) []string {
	if file == "" || !othersCanRead(file) {
		return nil
	}
	return []string{readableByOthers(s.name, "the file named in "+s.setting)}
}

// othersCanRead returns whether other users of this computer can read a file with a secret. This is never an error, because it can
// be on purpose, for example in Kubernetes.
func othersCanRead(file string) bool {
	information, err := os.Stat(file)
	return err == nil && information.Mode()&0o044 != 0
}

func readableByOthers(secret, file string) string {
	return "other users of this computer can read " + secret + ", " + file
}

// isBlank returns whether a text has nothing but characters that cannot be seen, such as spaces, zero bytes and the byte order mark
// that some editors write. Bytes that are not text do not count as such.
func isBlank(text string) bool {
	return !strings.ContainsFunc(text, func(character rune) bool {
		return !unicode.In(character, unicode.White_Space, unicode.Cc, unicode.Cf, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
	})
}

// missing returns the error for a secret that is needed and not there.
func (s secretSource) missing() error {
	return fmt.Errorf("%s is missing. Set %s to a file that contains it, or the variable %s", s.name, below(s.setting), s.variable)
}

// readFile returns the content of a file that a setting names. The error has the setting instead of the path, because somebody
// can write a secret where the path belongs.
func readFile(setting, file string) ([]byte, error) {
	content, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("reading the file named in %s, where a relative path starts at the folder of the settings: %w", setting, withoutPath(err))
	}
	return content, nil
}

// withoutPath returns the reason of an error that comes from the disk. The path before it is a value from the settings, which no
// error shows.
func withoutPath(err error) error {
	if pathError, found := errors.AsType[*fs.PathError](err); found {
		return pathError.Err
	}
	if linkError, found := errors.AsType[*os.LinkError](err); found {
		return linkError.Err
	}
	return err
}

// textWithoutPaths returns the text of an error that can come from the disk, and leaves out only the paths. It is for errors that say what
// went wrong around the reason too.
func textWithoutPaths(err error) string {
	paths := pathsIn(err)
	slices.SortFunc(paths, func(one, other string) int { return cmp.Compare(len(other), len(one)) }) // One can be the start of another.
	text := err.Error()
	for _, path := range paths {
		text = strings.ReplaceAll(text, " "+path, "")
	}
	return text
}

func pathsIn(err error) []string {
	switch err := err.(type) {
	case *fs.PathError:
		return []string{err.Path}
	case *os.LinkError:
		return []string{err.Old, err.New}
	case interface{ Unwrap() error }:
		return pathsIn(err.Unwrap())
	case interface{ Unwrap() []error }:
		var paths []string
		for _, one := range err.Unwrap() {
			paths = append(paths, pathsIn(one)...)
		}
		return paths
	}
	return nil
}
