# opendiv-db

A document database for use inside one Go program. A collection is a folder, and a document is one JSON file in it. Documents can be encrypted.

```
go get github.com/ZsoltFejes/opendiv-db/v3
```

It needs Go 1.26 or newer.

## Usage

```go
database, err := opendivdb.Open(opendivdb.Config{Path: "db"})
if err != nil {
	return err
}
fruits := database.Collection("Fruits")

// Add creates a random ID. Write uses the given one and replaces an existing document.
added, err := fruits.Add(Fruit{Name: "Pear", Count: 1})
written, err := fruits.Write("apple", Fruit{Name: "Apple", Count: 3})

document, err := fruits.Document("apple") // ErrNotFound if it does not exist
var apple Fruit
err = document.DataTo(&apple)

all, err := fruits.Documents()
err = fruits.Delete("apple")
```

- Everything can be used from several goroutines at once.
- Only one `Database` may use a folder at a time, and nothing else should change the files while it is open: documents in memory would not match them.
- Give the database a folder of its own. Files that are not documents make `Documents` return `ErrUnreadable`, except files whose names start with `.` or end in `.tmp`.
- Collection names and document IDs become file names. They cannot be empty, `.` or `..`, contain `/`, `\` or a zero byte, or be longer than the disk allows. The document ID `.opendivdb` is reserved. Whether `Apple` and `apple` are the same document depends on the disk; on most Macs they are.
- `Documents` reads one document after the other. If others are written in the meantime, the result can contain some of the new ones and not others.
- A program that stops during a write leaves the old document intact. A power failure can damage the documents written last, unless `FlushWrites` is on. With or without it, the last writes and deletes before a power failure can be missing.
- Errors can be checked with `errors.Is`: `ErrNotFound`, `ErrInvalidName`, `ErrInvalidFilter`, `ErrUnreadable`, `ErrWrongKey`, `ErrSubscriptionClosed`.

## Filters

```go
documents, err := fruits.Where("Count", ">", 2).Documents()
```

| Value in the filter | Field in the document | Operators |
|---|---|---|
| any Go number | number | `==` `!=` `<` `<=` `>` `>=` |
| `string` | string | `==` `!=` `<` `<=` `>` `>=` |
| `time.Time` | string in RFC 3339 format | `==` `!=` `<` `<=` `>` `>=` |
| `bool` | bool | `==` `!=` |

A filter looks at one field at the top level of the document. Documents without the field, or with `null` in it, never match, not even with `!=`. An integer in the filter is compared exactly, even if it is too large for a `float64`. With a float in the filter, both numbers are compared as `float64`. If a document has another type in the field, the query returns `ErrInvalidFilter`.

Every query reads all documents of the collection.

## Subscriptions

```go
subscription, err := fruits.Where("Count", ">", 2).Subscribe() // or fruits.Subscribe() for all documents
if err != nil {
	return err
}
defer subscription.Unsubscribe()
for {
	documents, err := subscription.Next(ctx)
	if err != nil {
		return err
	}
	// documents is the complete current result
}
```

The first call of `Next` returns the current result. Later calls wait until the result changes. A slow reader gets the latest result, not every one in between.

## Configuration

| Field of `Config` | Key in the file | Meaning |
|---|---|---|
| `Path` | `path` | Folder of the database. Required. |
| `EncryptionKey` | `encryption_key` | Documents are not encrypted if this and the salt are empty. |
| `Salt` | none | Set it in code. |
| `CacheTimeout` | `cache_timeout`, in seconds | How long after its last use a document can still be returned from memory. Default: 5 minutes. |
| `CacheLimit` | `cache_limit` | Number of documents kept in memory. Default: 1000. |
| `FlushWrites` | `flush_writes` | Each write waits until the document is on the drive, so that a power failure cannot damage it. A write then takes several milliseconds instead of a fraction of one. Default: off. |

`LoadConfig` reads the settings from a YAML file:

```yaml
path: "db"
encryption_key: "<your_encryption_key>"
cache_timeout: 600
cache_limit: 1000
```

```go
config, err := opendivdb.LoadConfig("db_config.yml")
if err != nil {
	return err
}
config.Salt = "<your_salt>"
database, err := opendivdb.Open(config)
```

## Encryption

Documents are encrypted with AES-256-GCM. The key is the SHA-256 hash of the encryption key followed by the salt, so use a long random encryption key: a short password can be guessed. Names of collections and documents are not encrypted.

`Open` returns `ErrWrongKey` if the folder has documents and the key does not fit them. It does not notice a wrong key if all names of documents or their collections start with `.` or end in `.tmp`.

Changed files are detected and reported as `ErrUnreadable`, and so are files that hold the document of another ID. Not detected: a file that was replaced by an older version of itself, or by the document with the same ID from another collection.

Databases written by versions 1 and 2 can be opened with the same key and salt. Their encrypted documents use an older format, which does not detect changed content. A document gets the current format when it is written again.

## Testing

```
go test -race ./...
go test -run '^$' -bench . -benchmem
```

## TODO

- Replication between nodes (`replication.go` holds the unfinished start, switched off)
- Document version control
- Document TLS
- Add users support
    - Add user permissions
    - User rules to control access to documents and collections
        - Use tags for access
- Add REST functions
    - Make sure permissions is enforced
