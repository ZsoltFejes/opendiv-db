# opendiv-db

A document database for Go programs, on Linux and macOS. A document is a value in JSON with an ID, and a collection is a named group of documents. Everything is in one folder, and can be encrypted.

There are two ways to use it:

- **As a package inside one Go program.** Nothing else has to run. This page describes it.
- **As a server for several programs**, which can run on other computers. The program `opendivdb` has the database, and Go programs use it with an SDK that has the same methods. See [opendiv-db as a server](docs/server.md).

Start with the package if only one program needs the data. The files are the same, so the server can take over the folder later. Decide before the first document whether they should be encrypted: a key cannot be added later, so a folder without encryption stays like that on the server too.

**It fits** if your data divides into many collections of up to a few thousand documents each, for example one for each conversation of a chat, and if programs should hear of changes at once.

**It does not fit** if you need large collections with fast queries, changes of several documents that belong together, users with different permissions, or access from other languages than Go. See also [Limits](#limits).

## First steps

You need Go 1.27 or newer, and a checkout of this repository in the folder `opendiv-db`. In the folder that contains `opendiv-db`, create one for your program:

```sh
mkdir fruits
cd fruits
```

Save this as `main.go`:

```go
// Command fruits saves two documents and reads them again.
package main

import (
	"fmt"
	"log"

	opendivdb "github.com/ZsoltFejes/opendiv-db/v4"
)

type Fruit struct {
	Name  string
	Count int
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	database, err := opendivdb.Open(opendivdb.Config{Path: "db"})
	if err != nil {
		return err
	}
	defer database.Close()

	// The first document creates the collection.
	fruits := database.Collection("Fruits")
	if _, err := fruits.Write("apple", Fruit{Name: "Apple", Count: 3}); err != nil {
		return err
	}
	if _, err := fruits.Write("pear", Fruit{Name: "Pear", Count: 1}); err != nil {
		return err
	}

	document, err := fruits.Document("apple")
	if err != nil {
		return err
	}
	var apple Fruit
	if err := document.DataTo(&apple); err != nil {
		return err
	}
	fmt.Println(apple.Name, apple.Count)

	few, err := fruits.Where("Count", "<", 3).Documents()
	if err != nil {
		return err
	}
	for _, document := range few {
		fmt.Println(document.ID, string(document.Data))
	}
	return nil
}
```

Tell Go where the package is, and start the program:

```sh
go mod init fruits
go mod edit -replace github.com/ZsoltFejes/opendiv-db/v4=../opendiv-db
go mod tidy
go run .
```

It prints:

```
Apple 3
pear {"Name":"Pear","Count":1}
```

The documents are in the folder `db` now, and are still there at the next start. [First steps with the server](docs/server.md#first-steps) does the same for the server and the SDK.

## Documents

```go
// Add creates a random ID. Write uses the given one and replaces an existing document.
added, err := fruits.Add(Fruit{Name: "Pear", Count: 1})
written, err := fruits.Write("apple", Fruit{Name: "Apple", Count: 3})

document, err := fruits.Document("apple") // ErrNotFound if it does not exist
var apple Fruit
err = document.DataTo(&apple)

all, err := fruits.Documents() // sorted by ID
err = fruits.Delete("apple")   // no error if it does not exist
```

A value can be everything that `encoding/json` can convert. A `Document` has the `ID`, the name of the `Collection`, the time `UpdatedAt` and the value as JSON in `Data`.

`Documents` returns everything at once, and only an error if any document is damaged. `All` holds one document in memory at a time, goes on after damaged ones, and has no useful order:

```go
for document, err := range fruits.All() {
	if err != nil {
		log.Print(err) // Damaged documents. After any other error, the loop ends.
		continue
	}
	fmt.Println(document.ID)
}
```

- Everything can be used from several goroutines at once.
- `Documents` and `All` read one document after the other. If others are written in the meantime, the result can contain some of the new ones and not others.
- `Close` ends everything that still runs, and brings all changes to the drive. Look at its error: it can be the only sign that some of the latest changes may not be on the drive. A program that ends without it loses nothing that was confirmed, as long as the computer goes on running, but the next `Open` takes longer and [needs free space](docs/durability.md#after-a-crash).
- A program that stops during a write leaves the old document or the new one, and never a part. A power failure or a crash of the operating system can undo the newest changes, usually those of about the last second, unless `FlushWrites` is on. See [What survives what](docs/durability.md).
- Damaged documents return `ErrUnreadable`, and so does every query of their collection. See [Damaged documents](docs/operations.md#damaged-documents).

### With the SDK

Only the first lines differ, and each method that uses the network takes a context:

```go
database, err := client.Connect(ctx, client.Config{Address: "db.example:7500", Password: password, CAFile: "server.crt"})
if err != nil {
	return err
}
defer database.Close()
fruits := database.Collection("Fruits")
added, err := fruits.Add(ctx, Fruit{Name: "Pear", Count: 1})
```

What this page says about documents, filters, sorting and subscriptions is also true for the SDK, except that it has no `All` and nothing else that needs the files, and that its `Close` only ends the connections. [The SDK](docs/server.md#the-sdk) describes the differences.

## Names and IDs

- A document ID can be any text of 1 to 1,024 bytes in UTF-8. IDs that differ in anything, for example in letter case, are different documents.
- A collection name becomes the name of a folder. It must be UTF-8, cannot be empty, `.` or `..`, contain `/`, `\` or a zero byte, or be longer than the disk allows. The name `lost+found` and names that start with `.opendivdb-` are reserved.
- Collection names are unique, and names that differ only in letter case, or in how Unicode builds the letters, count as the same. The first one that is used is right, and creating another one returns `ErrInvalidName`.
- Only the database creates collections, and it keeps a [list](docs/operations.md#the-list-of-the-collections-is-damaged-or-missing) of them. It does not use other folders, and `UnlistedFolders` returns those that `Open` found. See [A collection cannot be used](docs/operations.md#a-collection-cannot-be-used).
- `Collections` returns the names of all collections, and for each that cannot be used the reason. Damaged documents do not show there.
- A collection can be a link to a folder on [another volume](docs/operations.md#volumes). For a new one, create an empty folder on that volume, and in the folder of the database a link to it with the name of the collection, before the first document is written. Do not link two names to the same folder: only one of them can be used.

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

A filter looks at one field at the top level of the document, by its name in JSON. Documents without the field, or with `null` in it, never match, not even with `!=`. An integer in the filter is compared exactly, even if it is too large for a `float64`. With a float in the filter, both numbers are compared as `float64`. If a document has another type in the field, the query returns `ErrInvalidFilter`.

## Sorting, limit and paging

```go
latest := messages.OrderBy("SentAt", opendivdb.Descending).Limit(50)
documents, err := latest.Documents()
if err != nil {
	return err
}
if len(documents) > 0 {
	older, err := latest.After(documents[len(documents)-1]).Documents() // the 50 before them
	if err != nil {
		return err
	}
	documents = append(documents, older...)
}
```

- `OrderBy` and `Limit` can also follow a filter: `messages.Where("Author", "==", "Anna").OrderBy("SentAt", opendivdb.Ascending)`. The order of the calls does not matter: documents are filtered, then sorted, then `After` and the limit apply. If a method is called twice, the last call counts.
- Only fields at the top level can be sorted by. Documents without the field, or with `null` in it, are left out.
- Numbers are sorted exactly up to about 150 digits. `false` comes before `true`. Texts are sorted by their bytes, so `Z` comes before `a`. If all texts in the field are times in RFC 3339 format, as Go writes a `time.Time`, they are sorted by time.
- Documents with the same value are sorted by ID, always ascending.
- If the field has different types, or an object or a list, the query returns `ErrInvalidFilter`. So does a limit below 1.
- `After` needs `OrderBy`. It continues behind a document of an earlier result, also if that was changed or deleted since. Don't use a filter by time for paging: it skips or repeats messages with the same time.

## Saving only if nothing changed

`Write` replaces whatever is there. If several goroutines or programs change the same document, use `WriteIfUnchanged`. It saves only if the document is still the version that you have read, and returns `ErrChanged` otherwise:

```go
func addMember(groups *opendivdb.Collection, id, name string) error {
	for {
		var group Group
		document, err := groups.Document(id)
		if err == nil {
			err = document.DataTo(&group)
		}
		if err != nil && !errors.Is(err, opendivdb.ErrNotFound) {
			return err
		}
		group.Members = append(group.Members, name)
		_, err = groups.WriteIfUnchanged(id, document, group)
		if !errors.Is(err, opendivdb.ErrChanged) {
			return err
		}
		// Somebody was faster. Read the document again and repeat.
	}
}
```

- An empty `opendivdb.Document{}` means that the document must not exist yet. `Document` returns one together with `ErrNotFound`, so the function above also creates the group. Of two that create the same document at once, only one succeeds.
- A document that was deleted since is a change too.
- With the SDK, the collection is a `*client.Collection`, and `Document` and `WriteIfUnchanged` take a context first. The server compares the versions, so this also works between programs.

## Deleting a collection

```go
err := database.DeleteCollection("Fruits")
deleted, err := database.DeletedCollections() // with the time that is left
err = database.RestoreCollection("Fruits")
```

- A deleted collection can be restored with all its documents for 90 days, or as long as `KeepDeleted` says. Only the time counts in which the database is open. After that, its files are removed for ever.
- Until then, everybody who uses the collection gets `ErrCollectionDeleted`, and nobody can create another one with the name. After that, the name is free, and the next write creates a new collection.
- Nothing removes a collection at once, only `KeepDeleted` decides when. [The reasons](docs/adr/0001-collection-names-are-unique.md)
- If the files cannot be removed, for example because the volume is away, the database tries it again and again. The name stays taken meanwhile. `Config.CollectionChanged` tells the program about that, and about each collection that was deleted, restored or removed. It must not use the database, because the collection is locked meanwhile.
- Always delete a collection with `DeleteCollection` and never by deleting its folder. Without the folder, the collection is missing, and using it returns `ErrCollectionMissing`. If the database is open meanwhile, that error can come late, and changes until then can be lost.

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

If the query fails, for example with `ErrInvalidFilter` or `ErrUnreadable`, `Next` returns the error. The subscription goes on, and the next call waits for another change.

**If the folder of a collection goes away while the database is open**, for example with its volume, `Next` does not tell you and goes on waiting. `Collections` shows the problem. When the folder is there again, it can be necessary to [open the database again](docs/operations.md#a-collection-is-missing). If the folder was away already when the database was opened, `Next` returns `ErrCollectionMissing` or `ErrUnavailable` once, and goes on when the folder is there again and somebody has used the collection.

## Configuration

| Field of `Config` | Key in the file | Meaning |
|---|---|---|
| `Path` | `path` | Folder of the database. Required. |
| `EncryptionKey` | `encryption_key` | At least 26 characters. Documents are not encrypted if it is empty. |
| `Salt` | none | A second part of the key. Set it in code. |
| `MemoryLimit`, in bytes | `memory_limit`, in MB | Memory for finding documents quickly. With less than all documents need, reading becomes slower. Queries, and opening after a crash, need more on top of it. Default: 64 MB. |
| `FlushWrites` | `flush_writes` | Each write waits until the document is on the drive, so that a power failure cannot undo it. A write then takes several milliseconds instead of a fraction of one. Default: off. |
| `KeepDeleted`, a `time.Duration` or `KeepForever` | `keep_deleted`, in days, or `never` | How long a deleted collection can be restored. At least one day. Default: 90 days. |
| `CollectionChanged` | none | A function that is called when a collection was deleted, restored or removed for ever, or could not be removed. |

`LoadConfig` reads the settings from a YAML file. It ignores keys that it does not know, so check the spelling:

```yaml
path: "db"
encryption_key: "<your_encryption_key>"
memory_limit: 256
keep_deleted: 30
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

IDs, times and content are encrypted with AES-256-GCM. Create the key with `openssl rand -hex 32` and do not invent one, because whoever has the files can try out guesses. **Without the key and the salt, nobody can read the documents any more**, so keep a copy of both in another place. Names of collections are not encrypted, because they are names of folders.

`Open` returns `ErrWrongKey` if the key does not fit. Changed content is never returned. What cannot be read any more because of it is `ErrUnreadable`, or `ErrUnavailable` if the whole collection cannot be used. A collection whose folder was exchanged with that of another one is `ErrUnavailable`. Without encryption, somebody can change content or exchange folders without being noticed. Some things are [never noticed](docs/durability.md#what-nobody-notices), for example an older copy of a whole collection. The folder of an encrypted collection cannot be renamed, because its name is a part of the key. [Encryption](docs/encryption.md) has the details.

## Errors

Compare errors with `errors.Is`. [When something went wrong](docs/operations.md#when-something-went-wrong) says what to do about those of the files.

| Error | Meaning |
|---|---|
| `ErrNotFound` | There is no such document or collection |
| `ErrChanged` | Somebody changed the document, see [Saving only if nothing changed](#saving-only-if-nothing-changed) |
| `ErrInvalidName` | The name or the ID is not allowed, see [Names and IDs](#names-and-ids) |
| `ErrInvalidFilter` | The query is wrong or does not fit the documents |
| `ErrCollectionDeleted` | The collection was deleted, see [Deleting a collection](#deleting-a-collection) |
| `ErrCollectionMissing` | The folder of the collection is gone, although nobody deleted the collection. It is also an `ErrUnavailable` |
| `ErrUnavailable` | The collection cannot be used, for example because its folder cannot be read, was not created by the database, or has damaged files. Or it can be read but takes no changes until the database is opened again, for example because the drive could not flush one. A change that returned this error [can count](docs/durability.md#when-a-change-returned-an-error). If `Open` returns it, [the list of the collections](docs/operations.md#the-list-of-the-collections-is-damaged-or-missing) can be damaged or missing |
| `ErrUnreadable` | Documents are damaged. The error is a `DamageError`, which says which ones. With the SDK, only the text says it |
| `ErrWrongKey` | The key or the salt is not that of the database. Together with `ErrUnavailable`, it is only about one collection |
| `ErrInUse` | Another program, or another `Database` of this one, uses the folder. Together with `ErrUnavailable`, it is only about the folder of one collection |
| `ErrListReadable` | `RebuildList` has nothing to rebuild, see [The list of the collections is damaged or missing](docs/operations.md#the-list-of-the-collections-is-damaged-or-missing) |
| `ErrClosed` | `Close` was called |
| `ErrSubscriptionClosed` | The subscription is over |

A full drive is an error of the operating system, `no space left on device`. The change was not saved then, unless the error is also `ErrUnavailable`.

## Limits

- **Every query reads the whole collection**, also with a filter or a limit, and holds it in memory. Each change runs the query of every subscription to the collection again. So divide data into many collections. Each one needs [two open files](docs/operations.md#open-files). [Speed and limits](docs/server.md#speed-and-limits) has measured times, and [Memory](docs/operations.md#memory) says what needs how much.
- **A query has one filter**, for one field. Check other conditions in your program.
- **There are no transactions** over several documents. `WriteIfUnchanged` protects a single one.
- **One program at a time** can use the folder. `Open` returns `ErrInUse` for a second one. If several programs need the data, use the server.
- **One password for everything.** Whoever has the password of the server can read, change and delete all documents.
- **The encryption key cannot be changed**, and encryption cannot be turned on or off later. Copy the documents to a new database instead.
- **Sizes:** the JSON of a document can have 1 GiB with the package, and 16 MiB with the server unless its settings allow more.
- **The files belong to the database.** Do not change, rename or delete them. It needs a local drive, and [all permissions in its folder](docs/operations.md#system-and-drive).

## More documentation

- [opendiv-db as a server](docs/server.md): the program `opendivdb`, its settings, and the SDK
- [Running the database](docs/operations.md): what it needs, [containers](docs/operations.md#containers) and [Kubernetes](docs/operations.md#kubernetes), what to watch, and what to do when something went wrong
- [What survives what](docs/durability.md): what is kept after a crash, a power failure or damage, and what can be lost
- [Encryption](docs/encryption.md): how it works, and what it protects from
- [Architecture](docs/architecture.md): the parts, the way of a write, a read and a query, and the reasons for the main decisions
- [How data is stored](docs/storage.md): the files, byte by byte

## Testing

```
go test -race ./...
go test -run '^$' -bench . -benchmem ./...
```

The tests that need Docker are in `test/standalone`:

```
go test -tags docker -count 1 -timeout 30m ./test/standalone
```

## TODO

- Document version control
- Document TTL
- Add users support
    - Add user permissions
    - User rules to control access to documents and collections
        - Use tags for access
- Add REST functions
    - Make sure permissions is enforced
- Change single fields of a document without replacing the rest
    - Set or remove a field, for example `Name`
    - Add values to a list or remove them, for example in `Members`
    - Two programs that change the same document at the same time must not undo each other's change
- Change the encryption of an existing database before it is opened
    - Encrypt a database that is not encrypted
    - Replace the encryption key by a new one
