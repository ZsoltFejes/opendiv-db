# opendiv-db
JSON type database solution where collections are directories, documents are individual files contaning a json (Document) object contaning the data under 'Data'.
Docuemnts can be encripted if encryption_key is specified.

## Configuration
The database is configured with a `Config` struct. Fill it in directly, or load it from a YAML file with `LoadConfig`, which takes the path to the file.

### Configuration file example
```
encryption_key: "<your_encryption_key>"
path: "db"
cache_timeout: 600
cache_limit: 1000
replication_port: 8080
replication_pass: "<your_replication_password>"
replication_nodes:
  replica: http://localhost:8081
```

`path` is required. `cache_timeout` is in seconds and defaults to 300. `cache_limit` is a number of documents and defaults to 1000.

### Usage
```
config, err := opendivdb.LoadConfig("db_config.yml")
if err != nil {
	return err
}
config.Salt = "<your_salt>"
db, err := opendivdb.NewDB(config)
```

## Encryption

AES-256 encryption method is used for encryption. The key is a SHA-256 hash of `Encryption_key` followed by `Salt`. The salt cannot be set in the configuration file; set `Config.Salt` in code before calling `NewDB`. Documents are stored unencrypted if both are empty.

## Database Filter

The database currently has functionality to filter based on the following field types

- JSON string - Go String
    - If a string is RFC 3339 (Go time.RFC3339Nano) formatted it can be used to filter date time
- JSON bool - Go bool
- JSON number - Go float64

## Testing

To run module testing:
```
go test -v
```

To run benchmarks
```
go test -benchmem -bench . -benchtime 10s
```

## TODO
- Document version control
- Document TLS
- Add users support
    - Add user permissions
    - User rules to control access to documents and collections
        - Use tags for access
- Add REST functions
    - Make sure permissions is enforced