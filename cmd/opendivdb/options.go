package main

import (
	"errors"
	"fmt"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v3"
	"github.com/ZsoltFejes/opendiv-db/v3/server"
)

// serveOptions is what the command serve needs.
type serveOptions struct {
	address  string
	database opendivdb.Config
	server   server.Config
	// selfSignedFile is the certificate that clients have to trust. It is empty if there is an own one.
	selfSignedFile string
	// backupAddress is where the program waits for backups. It is empty if there are none.
	backupAddress string
	backupKey     string
}

// String returns the options without secrets, for the verbs v, s and q of fmt together with GoString. Printing a struct that has
// them in an unexported field still shows the secrets.
func (o serveOptions) String() string {
	return fmt.Sprintf("{address:%q database:%q encrypted:%t server:%v selfSignedFile:%q backupAddress:%q}",
		o.address, o.database.Path, o.database.EncryptionKey != "", o.server, o.selfSignedFile, o.backupAddress)
}

// GoString returns the same as String, together with the type.
func (o serveOptions) GoString() string {
	return "main.serveOptions" + o.String()
}

// backupOptions is what the command backup needs.
type backupOptions struct {
	database opendivdb.Config
	// mainAddress is where the main copy waits for backups.
	mainAddress string
	key         string
}

// String returns the options without secrets, in the same way as that of serveOptions.
func (o backupOptions) String() string {
	return fmt.Sprintf("{database:%q encrypted:%t mainAddress:%q}", o.database.Path, o.database.EncryptionKey != "", o.mainAddress)
}

// GoString returns the same as String, together with the type.
func (o backupOptions) GoString() string {
	return "main.backupOptions" + o.String()
}

// forServe returns the options for serve. environment looks up a variable like os.LookupEnv. If everything else is right, it
// creates the self-signed certificate if that is needed and not there yet.
func (s settings) forServe(environment func(string) (string, bool)) (serveOptions, error) {
	options, err := s.serveOptions(environment)
	if err != nil {
		return serveOptions{}, s.problem(err)
	}
	return options, nil
}

func (s settings) serveOptions(environment func(string) (string, bool)) (serveOptions, error) {
	if s.address == "" {
		return serveOptions{}, errors.New(`address is missing, for example ":7500"`)
	}
	database, err := s.databaseConfig(environment)
	if err != nil {
		return serveOptions{}, err
	}
	password, err := passwordSource.read(s.passwordFile, environment)
	if err == nil && password == "" {
		err = passwordSource.missing()
	}
	if err != nil {
		return serveOptions{}, err
	}
	options := serveOptions{address: s.address, database: database, backupAddress: s.backup.listen}
	if options.backupAddress != "" {
		if options.backupKey, err = s.backupKey(environment); err != nil {
			return serveOptions{}, err
		}
	}
	options.server = server.Config{
		Password:         password,
		MaxDocumentSize:  s.maxDocumentSize,
		MaxConnections:   s.maxConnections,
		MaxSubscriptions: s.maxSubscriptions,
	}
	options.server.Certificate, options.selfSignedFile, err = s.serverCertificate()
	return options, err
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
		return backupOptions{}, errors.New(`backup.main is missing. It is the address of the main copy, for example "db.example:7400"`)
	}
	key, err := s.backupKey(environment)
	if err != nil {
		return backupOptions{}, err
	}
	return backupOptions{database: database, mainAddress: s.backup.main, key: key}, nil
}

// forPromote returns the folder of the database, which is all that promote needs.
func (s settings) forPromote() (string, error) {
	path, err := s.databasePath()
	if err != nil {
		return "", s.problem(err)
	}
	return path, nil
}

func (s settings) databasePath() (string, error) {
	if s.database.path == "" {
		return "", errors.New("database.path is missing. It is the folder of the database")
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
		return opendivdb.Config{}, fmt.Errorf("%w. A key cannot be added later. If the documents should not be encrypted, set database.encrypted: false",
			encryptionKeySource.missing())
	case key != "" && !s.database.encrypted:
		return opendivdb.Config{}, fmt.Errorf("database.encrypted is false, but there is an encryption key (%s or %s)",
			encryptionKeySource.setting, encryptionKeySource.variable)
	}
	return opendivdb.Config{
		Path:          path,
		EncryptionKey: key,
		Salt:          salt,
		CacheTimeout:  s.database.cacheTimeout,
		CacheLimit:    s.database.cacheLimit,
		FlushWrites:   s.database.flushWrites,
	}, nil
}

func (s settings) backupKey(environment func(string) (string, bool)) (string, error) {
	key, err := backupKeySource.read(s.backup.keyFile, environment)
	if err == nil && key == "" {
		err = backupKeySource.missing()
	}
	return key, err
}
