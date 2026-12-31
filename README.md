# opendiv-db

A document database in Go. A document is a value in JSON with an ID. A collection is a folder, and each of its files has many documents. Documents can be encrypted.

There are two ways to use it:

- **As a package inside one Go program.** Nothing else has to run. This page describes it.
- **As a server for several programs**, which can run on other computers. The program `opendivdb` has the database, and Go programs use it with an SDK that has the same methods. See [opendiv-db as a server](docs/server.md).

Start with the package if only one program needs the data. The files are the same, so the server can take over the folder later. Decide before the first document whether they should be encrypted: a key cannot be added later, so a folder without encryption stays like that on the server too.

It needs Go 1.27 or newer, and Linux or macOS. [First steps](docs/server.md#first-steps) says how to use the server and the SDK from a checkout of this repository.

More about how it works:

- [Architecture](docs/architecture.md): the parts, the way of a write, a read and a query, and the reasons for the main decisions
- [What survives what](docs/durability.md): what is kept after a crash, a power failure or damage, and what can be lost
- [How data is stored](docs/storage.md): the files, byte by byte
- [Encryption](docs/encryption.md): how it works, and what it protects from

## Usage

With the package:

```go
database, err := opendivdb.Open(opendivdb.Config{Path: "db"})
if err != nil {
	return err
}
defer database.Close()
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

With the SDK, only the first lines differ, and each method that uses the network takes a context:

```go
database, err := client.Connect(ctx, client.Config{Address: "db.example:7500", Password: password, CAFile: "server.crt"})
if err != nil {
	return err
}
defer database.Close()
fruits := database.Collection("Fruits")
added, err := fruits.Add(ctx, Fruit{Name: "Pear", Count: 1})
```

The rest of this page is about the package. What it says about documents, filters, sorting and subscriptions is also true for the SDK.

- Everything can be used from several goroutines at once.
- Only one `Database` can use a folder at a time. `Open` returns `ErrInUse` for a second one, also in another program.
- `Close` ends everything that still runs, and brings all changes to the drive. A program that ends without it loses nothing that was confirmed, as long as the computer goes on running, but the next `Open` takes longer and [needs free space](docs/durability.md#after-a-crash).
- Do not change, copy or delete files while a program uses the database.
- The program needs permission to list the folder and to create files in it.
- A document ID can be any text of 1 to 1,024 bytes in UTF-8. IDs that differ in anything, for example in letter case, are different documents.
- A collection name becomes the name of a folder. It must be UTF-8, cannot be empty, `.` or `..`, contain `/`, `\` or a zero byte, or be longer than the disk allows. The name `lost+found` and names that start with `.opendivdb-` are reserved.
- Collection names are unique, and names that differ only in letter case, or in how Unicode builds the letters, count as the same. The first one that is used is right, and creating another one returns `ErrInvalidName`.
- Only the database creates collections, and it keeps a [list](#rebuilding-the-list-of-the-collections) of them. A folder that is not in the list never becomes a collection by itself, whether it is empty or has the files of a collection. If it is empty, a new collection can be created in it. As long as it has files, creating a collection with its name returns `ErrUnavailable`, so move it away. `database.UnlistedFolders()` returns the folders that `Open` found like that.
- A collection can be a link to a folder on another volume. Do not give it two names: only one of them can be used.
- `Documents` reads one document after the other. If others are written in the meantime, the result can contain some of the new ones and not others.
- A program that stops during a write leaves the old document or the new one, and never a part. A power failure or a crash of the operating system can undo the newest writes and deletes, usually those of about the last second. With `FlushWrites`, a change that was confirmed is on the drive. [What survives what](docs/durability.md) has the details and the limits.
- Damaged documents return `ErrUnreadable`, and so does every query of their collection. The others can still be read one by one. Damage to the journal can also make the whole collection `ErrUnavailable`, and in [rare cases](docs/durability.md#what-can-be-lost-without-an-error), changes are lost without an error. If the error names a single document, saving that again repairs it. If it names a part of a collection, see [Damaged documents](docs/server.md#damaged-documents).
- Errors can be checked with `errors.Is`:

| Error | Meaning |
|---|---|
| `ErrNotFound`, `ErrChanged` | There is no such document or collection. Somebody changed the document |
| `ErrInvalidName`, `ErrInvalidFilter` | The name or the ID is not allowed. The query does not fit the documents |
| `ErrCollectionDeleted` | The collection was deleted, see [Deleting a collection](#deleting-a-collection) |
| `ErrCollectionMissing` | The folder of the collection is gone, although nobody deleted the collection. Bring it back, for example by connecting its volume. If it is lost, delete the collection. It is also an `ErrUnavailable` |
| `ErrUnavailable` | The collection cannot be used at the moment, for example because its folder cannot be read or was not created by the database. If the drive could not flush a change, the collection can still be read, but takes changes only after the database was opened again, and [the change can count](docs/durability.md#when-a-change-returned-an-error). If `Open` returns it, the list of the collections can be damaged or missing, see [Rebuilding the list of the collections](#rebuilding-the-list-of-the-collections) |
| `ErrListReadable` | There is nothing to rebuild, see [Rebuilding the list of the collections](#rebuilding-the-list-of-the-collections) |
| `ErrUnreadable`, `ErrWrongKey` | Something is damaged. The key is not that of the database |
| `ErrInUse`, `ErrClosed`, `ErrSubscriptionClosed` | Another `Database` uses the folder. `Close` was called. The subscription is over |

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
- A limit makes the result smaller, but the query still reads the whole collection.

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
- Always delete a collection with `DeleteCollection` and never by deleting its folder. Without the folder, the collection is missing, and using it returns `ErrCollectionMissing`.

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

Each change of a collection runs the query of each of its subscriptions again, so use few subscriptions to large collections.

If the folder of a collection is away, for example with its volume, `Next` returns `ErrCollectionMissing` or `ErrUnavailable` once. When the folder is there again, the subscription only goes on after somebody has used the collection.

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

`LoadConfig` reads the settings from a YAML file:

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

`Open` returns `ErrWrongKey` if the key does not fit. Changed content is noticed and returns `ErrUnreadable`. A collection whose folder has the files of another one is `ErrUnavailable`. Without encryption, that is not noticed. What is never noticed is an older copy of a whole collection. The folder of an encrypted collection cannot be renamed, because its name is a part of the key. The key of an existing database cannot be changed. [encryption.md](docs/encryption.md) has the details.

## Rebuilding the list of the collections

A database keeps a list of its collections in the files `.opendivdb-collections-1` and `.opendivdb-collections-2`. If one is damaged, the other one repairs it. If both are damaged, or missing although there are collections, `Open` returns `ErrUnavailable`. A folder that cannot be read, for example a link to a volume that is away, counts as a collection then, unless its name is `lost+found`, is not valid UTF-8, begins with a dot or ends in `.tmp`. So if only collections with a dot or `.tmp` are left and none of them can be read when the list is lost, nobody notices. The program `opendivdb` has [a command](docs/server.md#a-damaged-or-missing-list-of-the-collections) that writes the list again from the folders that are there. In Go, `RebuildList` does the same:

```go
rebuilt, err := opendivdb.RebuildList(config) // the same config as for Open
if err != nil {
	return err
}
fmt.Println(rebuilt.Collections) // the names in the new list
for _, folder := range rebuilt.LeftOut {
	fmt.Println(folder.Name, folder.Err)
}
```

- Before that, stop the program that uses the database, and put everything in its place, for example mount all volumes.
- Compare the names with what you expect. A collection whose folder is missing or empty, for example because its volume is not mounted, is not in the list, and nothing reports it any more. Collections that were deleted are in use again if their files are still there.
- `LeftOut` has the folders that are not in the list although they have files of a collection or cannot be read, with the reason. Either the files belong to a collection with another name or key, or the folder cannot be read and its name begins with a dot or ends in `.tmp`, like those of operating systems and other programs. Every other folder that cannot be read is an error, and no list is written.
- Give a renamed folder its old name back. If there is a folder with that name already, the other one can be an old copy, so move it away. Move the folder of another database away too.
- If you put a folder back, or give one its old name back, after the list was written, the database does not use it. `RebuildList` never replaces a list that can be read, but returns `ErrListReadable`. So move both files of the list away, and rebuild it again.
- If your own collections are in `LeftOut` with `ErrWrongKey`, the key or the salt was the wrong one. Move both files away here too before you try again.
- Without encryption, nobody can tell a copied or renamed folder from the original, so it is in the list.

## Containers and Kubernetes

Only one program may use a folder at a time. In Kubernetes, use a StatefulSet, or a Deployment with one replica and the strategy `Recreate`, so that the old pod ends before the new one starts.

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
- Document TLS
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
