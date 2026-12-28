package main

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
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

// read returns an empty text if there is neither a file nor a variable. A file or a variable that is there but has nothing or only
// white space in it is an error, because somebody wanted a secret and would not notice that there is none. One line break at the
// end of the file is ignored, because editors add it. Everything else counts, also spaces and what is in the variable.
func (s secretSource) read(file string, environment func(string) (string, bool)) (string, error) {
	secret, inVariable := environment(s.variable)
	switch {
	case file != "" && inVariable:
		return "", fmt.Errorf("%s comes from both %s and the variable %s, and only one is allowed", s.name, s.setting, s.variable)
	case inVariable && strings.TrimSpace(secret) == "":
		return "", fmt.Errorf("the variable %s is empty or has only white space", s.variable)
	case inVariable || file == "":
		return secret, nil
	}
	content, err := readFile(s.setting, file)
	if err != nil {
		return "", err
	}
	if len(bytes.TrimSpace(content)) == 0 {
		return "", fmt.Errorf("the file named in %s is empty or has only white space", s.setting)
	}
	if line, found := bytes.CutSuffix(content, []byte("\n")); found {
		content = bytes.TrimSuffix(line, []byte("\r"))
	}
	return string(content), nil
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
