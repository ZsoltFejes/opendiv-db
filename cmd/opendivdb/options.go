package main

import (
	"errors"
	"fmt"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
	"github.com/ZsoltFejes/opendiv-db/v4/server"
)

// hidden returns a value that is secret or has a secret in it. fmt never calls a function, so it cannot print the value, whatever
// the verb is and wherever the function is stored.
type hidden[T any] func() T

func hide[T any](value T) hidden[T] { return func() T { return value } }

// serveOptions is what the command serve needs.
type serveOptions struct {
	address  string
	database hidden[opendivdb.Config]
	server   hidden[server.Config]
	// selfSignedFile is the certificate that clients have to trust. It is empty if there is an own one.
	selfSignedFile string
	// backupAddress is where the program waits for backups. It is empty if there are none.
	backupAddress string
	backupKey     hidden[string]
	// warnings are for the log. They contain no secrets.
	warnings []string
}

// backupOptions is what the command backup needs.
type backupOptions struct {
	database hidden[opendivdb.Config]
	// mainAddress is where the main copy waits for backups.
	mainAddress string
	key         hidden[string]
	// warnings are for the log. They contain no secrets.
	warnings []string
}

// forServe returns the options for serve. environment looks up a variable like os.LookupEnv. As its last step, it creates the
// self-signed certificate if that is needed and not there yet. What only the packages check, such as the length of the password,
// can still be wrong then.
func (s settings) forServe(environment func(string) (string, bool)) (serveOptions, error) {
	options, err := s.serveOptions(environment)
	if err != nil {
		return serveOptions{}, s.problem(err)
	}
	return options, nil
}

var errMissingAddress = errors.New(`address is missing. It is where clients can connect, for example ":7500"`)

func (s settings) serveOptions(environment func(string) (string, bool)) (serveOptions, error) {
	if s.address == "" {
		return serveOptions{}, errMissingAddress
	}
	database, err := s.databaseConfig(environment)
	if err != nil {
		return serveOptions{}, err
	}
	password, err := s.password(environment)
	if err != nil {
		return serveOptions{}, err
	}
	warnings := append(s.databaseWarnings(), passwordSource.fileWarnings(s.passwordFile)...)
	backupKey := ""
	if s.backup.listen != "" {
		warnings = append(warnings, backupKeySource.fileWarnings(s.backup.keyFile)...)
		if backupKey, err = s.backupKey(environment); err != nil {
			return serveOptions{}, err
		}
	}
	certificate, selfSignedFile, err := s.serverCertificate()
	if err != nil {
		return serveOptions{}, err
	}
	return serveOptions{
		address:  s.address,
		database: hide(database),
		server: hide(server.Config{
			Password:         password,
			Certificate:      certificate,
			MaxDocumentSize:  s.maxDocumentSize,
			MaxConnections:   s.maxConnections,
			MaxSubscriptions: s.maxSubscriptions,
		}),
		selfSignedFile: selfSignedFile,
		backupAddress:  s.backup.listen,
		backupKey:      hide(backupKey),
		warnings:       append(warnings, s.certificateWarnings(certificate)...),
	}, nil
}

// forBackup returns the options for backup. environment looks up a variable like os.LookupEnv.
func (s settings) forBackup(environment func(string) (string, bool)) (backupOptions, error) {
	options, err := s.backupOptions(environment)
	if err != nil {
		return backupOptions{}, s.problem(err)
	}
	return options, nil
}

func (s settings) backupOptions(environment func(string) (string, bool)) (backupOptions, error) {
	database, err := s.databaseConfig(environment)
	if err != nil {
		return backupOptions{}, err
	}
	if s.backup.main == "" {
		return backupOptions{}, fmt.Errorf(`%s is missing. It is the address of the main copy, for example "db.example:7400"`, below("backup.main"))
	}
	key, err := s.backupKey(environment)
	if err != nil {
		return backupOptions{}, err
	}
	return backupOptions{
		database:    hide(database),
		mainAddress: s.backup.main,
		key:         hide(key),
		warnings:    append(s.databaseWarnings(), backupKeySource.fileWarnings(s.backup.keyFile)...),
	}, nil
}

// forPromote returns the folder of the database, which is all that promote needs.
func (s settings) forPromote() (string, error) {
	path, err := s.databasePath()
	if err != nil {
		return "", s.problem(err)
	}
	return path, nil
}

// forRebuildList returns the database, which is all that rebuild-list needs. environment looks up a variable like os.LookupEnv.
func (s settings) forRebuildList(environment func(string) (string, bool)) (hidden[opendivdb.Config], error) {
	database, err := s.databaseConfig(environment)
	if err != nil {
		return nil, s.problem(err)
	}
	return hide(database), nil
}

func (s settings) databasePath() (string, error) {
	if s.database.path == "" {
		return "", fmt.Errorf("%s is missing. It is the folder of the database", below("database.path"))
	}
	if hasBrokenLink(s.database.path) {
		return "", errors.New("database.path leads through a link that cannot be followed, for example because the folder behind it does not exist")
	}
	return s.database.path, nil
}

// databaseConfig makes sure that a database is encrypted, unless the settings say that it should not be.
func (s settings) databaseConfig(environment func(string) (string, bool)) (opendivdb.Config, error) {
	path, err := s.databasePath()
	if err != nil {
		return opendivdb.Config{}, err
	}
	key, err := encryptionKeySource.read(s.database.encryptionKeyFile, environment)
	if err != nil {
		return opendivdb.Config{}, err
	}
	salt, err := saltSource.read(s.database.saltFile, environment)
	if err != nil {
		return opendivdb.Config{}, err
	}
	switch {
	case key == "" && salt != "":
		return opendivdb.Config{}, fmt.Errorf("there is a salt (%s or %s) without an encryption key (%s or %s)",
			saltSource.setting, saltSource.variable, encryptionKeySource.setting, encryptionKeySource.variable)
	case key == "" && s.database.encrypted:
		return opendivdb.Config{}, fmt.Errorf("%w. A key cannot be added later. "+
			`If the documents should not be encrypted, write "encrypted: false" below "database:"`,
			encryptionKeySource.missing())
	case key != "" && !s.database.encrypted:
		return opendivdb.Config{}, fmt.Errorf("database.encrypted is false, but there is an encryption key (%s or %s)",
			encryptionKeySource.setting, encryptionKeySource.variable)
	case key != "" && len(key) < shortestEncryptionKey:
		return opendivdb.Config{}, fmt.Errorf("the encryption key from %s has %d characters and needs at least %d, because somebody who gets the files could find a shorter one by trying",
			encryptionKeySource.origin(), len(key), shortestEncryptionKey)
	}
	return opendivdb.Config{
		Path:          path,
		EncryptionKey: key,
		Salt:          salt,
		MemoryLimit:   s.database.memoryLimit,
		FlushWrites:   s.database.flushWrites,
		KeepDeleted:   s.database.keepDeleted,
	}, nil
}

func (s settings) password(environment func(string) (string, bool)) (string, error) {
	password, err := passwordSource.read(s.passwordFile, environment)
	if err == nil && password == "" {
		err = passwordSource.missing()
	}
	return password, err
}

func (s settings) backupKey(environment func(string) (string, bool)) (string, error) {
	key, err := backupKeySource.read(s.backup.keyFile, environment)
	switch {
	case err != nil:
		return "", err
	case key == "":
		return "", backupKeySource.missing()
	case len(key) < shortestBackupKey:
		return "", fmt.Errorf("the key of the backup from %s has %d characters and needs at least %d, because somebody could guess a shorter one",
			backupKeySource.origin(), len(key), shortestBackupKey)
	}
	return key, nil
}

// These are what the packages opendivdb and replication ask for. The checks here can say where the key comes from.
const (
	shortestEncryptionKey = 26
	shortestBackupKey     = 26
)

func (s settings) databaseWarnings() []string {
	return append(encryptionKeySource.fileWarnings(s.database.encryptionKeyFile), saltSource.fileWarnings(s.database.saltFile)...)
}
