# opendiv-db

A document database in Go. A collection is a folder, and a document is one JSON file in it. Documents can be encrypted.

There are two ways to use it:

- **As a package inside one Go program.** Nothing else has to run. This page describes it.
- **As a server for several programs**, which can run on other computers. The program `opendivdb` has the database, and Go programs use it with an SDK that has the same methods. See [opendiv-db as a server](docs/server.md).

Start with the package if only one program needs the data. The files are the same, so the server can take over the folder later. Decide before the first document whether they should be encrypted: a key cannot be added later, so a folder without encryption stays like that on the server too.

```
go get github.com/ZsoltFejes/opendiv-db/v3
```

It needs Go 1.26 or newer. No release contains the server and the SDK. [First steps](docs/server.md#first-steps) says how to use them from a checkout.

## Usage

With the package:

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
- Only one `Database` may use a folder at a time, and nothing else should change the files while it is open: documents in memory would not match them.
- The program needs permission to list the folder and to create files in it. `Open` tries both and returns an error if one is missing.
- Give the database a folder of its own. Files that are not documents make `Documents` return `ErrUnreadable`, except files whose names start with `.` or end in `.tmp`.
- Collection names and document IDs become file names. They cannot be empty, `.` or `..`, contain `/`, `\` or a zero byte, or be longer than the disk allows. The document ID `.opendivdb`, the collection name `lost+found` and collection names that start with `.opendivdb-` are reserved. Whether `Apple` and `apple` are the same document depends on the disk; on most Macs they are.
- `Documents` reads one document after the other. If others are written in the meantime, the result can contain some of the new ones and not others.
- A program that stops during a write leaves the old document intact. A power failure can damage the documents written last, unless `FlushWrites` is on. With or without it, the last writes and deletes before a power failure can be missing.
- Errors can be checked with `errors.Is`: `ErrNotFound`, `ErrChanged`, `ErrInvalidName`, `ErrInvalidFilter`, `ErrUnreadable`, `ErrWrongKey`, `ErrUnavailable`, `ErrSubscriptionClosed`, and for backups `ErrReplica`, `ErrNotReplica`, `ErrReadOnly` and `ErrIdentity`.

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
- It always compares with the file and not with the memory, so it costs a little more than `Write`.
- If two names lead to the same file, for example because one collection is a link to another, a change through the other name at the same moment can go unnoticed.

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

## Live backup

The package `replication` keeps a copy of a database in a second program, best on another machine. The program `opendivdb` has it built in, see [Live backup](docs/server.md#live-backup) there. Usually a change arrives there within a fraction of a second. It is a copy of the current documents, not a history: what is deleted or overwritten on the main copy is soon deleted or overwritten in the backup too. To go back in time, make snapshots of the backup's folder as well.

The program with the main copy uses its database as before and also runs a `Server`:

```go
server, err := replication.NewServer(database, key)
if err != nil {
	return err
}
err = server.ListenAndServe(ctx, ":7400") // until ctx ends
```

`Serve` does the same with a `net.Listener` that you have opened yourself.

The other program runs a `Backup`. Its folder must be new, or have been used for a backup before:

```go
backup, err := replication.OpenBackup(opendivdb.Config{Path: "backup"}, "main.example:7400", key)
if err != nil {
	return err
}
err = backup.Run(ctx) // until ctx ends
```

- **Key:** Both programs need the same random key with at least 26 characters. Create it with `openssl rand -hex 32`. Do not invent one, because a stranger who can reach the port can try out guesses without being noticed. It encrypts the connection and proves to each side who the other one is, so no certificates are needed. Whoever has it can read the whole database. It has nothing to do with `EncryptionKey`, which can be different on both sides.
- **Network:** The backup connects to the main copy. It must reach the port directly, through a VPN or through port forwarding. A proxy that decrypts HTTPS cannot be in between.
- **Reading:** `backup.Database()` can be read and subscribed to at any time. Its methods that change documents return `ErrReadOnly`.
- **Interruptions:** `Run` keeps trying while the main copy cannot be reached, and then copies everything that it missed. If the network goes silent without closing the connection, the backup notices that after 90 seconds. It also compares both copies about every 10 minutes, less often if that takes long, and repairs differences.
- **Cost:** Writes on the main copy do not wait for the network, only for a moment if the server is just reading the same document. On a fast network, the backup has a change about 10 ms later. During a comparison, the backup needs about 300 bytes of memory for each of its documents.

`backup.Status()` tells whether the main copy answers, when the backup last had every change, why nothing is copied at the moment, and which documents could not be copied. Watch it, because a backup that has not worked for weeks looks like any other folder. Raise an alarm if

- `Run` returned an error,
- `NotCopiedCount` stays above 0, or
- `UpToDate` is more than an hour old. It stands still until both copies were compared after one of the programs was started. That takes about a minute for 200,000 small documents, and a first copy somewhat longer.

### When documents are missing on the main copy

Documents that are deleted through the library while the backup is connected are deleted in the backup too, however many they are. Only if more than 100,000 documents change faster than the backup can follow, it compares both copies instead.

If a comparison finds that documents are missing on the main copy, it looks at each collection. The backup keeps its documents and reports the collection in `Status` if

- the folder of the collection is gone, or
- at least 10 documents and more than half of those that the backup had are missing.

It still copies new and changed documents of this collection, and follows all others. From then on, comparisons delete nothing in this collection, also after a restart, until you decide what happens next:

- **They were lost:** Stop both programs, copy the files that are missing from the collection's folder in the backup to the main copy, without replacing any (`cp -Rnp`), and start both again. This works if both use the same `EncryptionKey` and `Salt`.
- **They were deleted on purpose:** Stop the backup, move the collection's folder out of its folder, and start it again. Delete it when you are sure.

**Smaller losses are followed like any deletion.** So if the main copy may have lost something, for example in a power failure, stop the backup and copy its folder before the main copy runs again. [After a power failure](docs/server.md#after-a-power-failure) describes how to go on.

If a single document is damaged on the main copy, the backup reports it and keeps its good version. Read it from `backup.Database()` and write it on the main copy again. Do not delete the damaged file: the backup would follow that and delete its good version too.

### When the main copy is another one

`Run` ends with `ErrSafetyStop` and changes nothing if the main copy is a different database than before, for example because its volume is missing and the program started with an empty folder, or if its folder was restored to an earlier state. If the main copy has the wrong folder, correct that and start both programs again. If the backup has the better documents, make it the main copy. Only if the main copy is right, move the folder of the backup away and start the backup with an empty one. Keep the old folder until you have checked the documents.

If the file `.opendivdb-identity` is damaged, `NewServer` or `OpenBackup` returns `ErrIdentity`. On the main copy, move the file away, which makes it a different database. In both cases, move the folder of the backup away then, and start the backup with an empty one. If the main copy is gone, move only the file in the folder of the backup away: `Open` opens it like any database then.

### Making the backup the main copy

Stop the backup and call `Promote` once for its folder:

```go
if err := opendivdb.Promote("backup"); err != nil {
	return err
}
```

After that, `Open` opens it like any database, and it can have a backup itself. Make sure that the old main copy does not run any more. As soon as something was written to the promoted database, the old one is out of date: move its folder away and use it only to look for documents.

If you change over on purpose, nothing has to be lost. In the program with the main copy, stop everything that writes, and call `WaitForBackup` before you end `ListenAndServe` or `Serve`:

```go
if err := server.WaitForBackup(ctx); err != nil {
	return err // Nobody confirmed that the backup has everything.
}
```

It returns nil when a connected backup has stored every change made so far, and an error at the latest when `ctx` ends. Only a backup that has compared all documents since the server was started counts, so check first that `UpToDate` in its `Status` is recent and that `NotCopiedCount` is 0, because documents that could not be copied do not keep `WaitForBackup` from returning nil. If there are several backups, stop all except the one that takes over before you call `WaitForBackup`. One that has everything is enough, and `WaitForBackup` does not say which one it is. `UpToDate` does not show it either, because it can be later than a change that the backup does not have yet. If a backup did not end by itself but its network was cut, wait two minutes until the server has noticed that.

### Containers and Kubernetes

- Put the folder on a volume, and run the program as a user who can write to it.
- Only one program may use a folder at a time. In Kubernetes, use a StatefulSet, or a Deployment with one replica and the strategy `Recreate`, so that the old pod ends before the new one starts.
- Reach the main copy through a Service. An Ingress that decrypts HTTPS does not work.
- `Run` returns an error only if it cannot go on by itself, for example because a volume is missing. Starting it again does no harm, and helps if the volume is back.

### Limits

- The last changes before the main copy breaks can be missing in the backup. `WaitForBackup` prevents that only for a planned end.
- Documents that the main copy loses in a power failure are removed from the backup too. With `FlushWrites`, these are at most the very last ones. To keep them, copy the folder of the backup before the main copy runs again.
- If a single collection of the main copy is restored to an earlier state, the backup follows it.
- If the disk of the backup ignores letter case and that of the main copy does not, only one of `Apple` and `apple` can be copied. The other is reported.
- If the disk of the main copy ignores letter case and a program deletes or replaces `apple` under the name `APPLE`, the backup notices that only with the next comparison.
- Use IDs that are valid UTF-8. Other bytes are replaced in the document, so the backup notices deletions only with the next comparison, and it can have only one of two IDs that differ in nothing else.
- Backups can have 100 connections together, and strangers who have not proven that they have the key another 100, so that they cannot use up the files that the main program may open. If more strangers come, the oldest has to leave, so it takes very many at once to keep a backup out. `Server.Refused` returns how many connections were closed because of this or without the key. Do not offer the port to the internet nevertheless.
- The main copy has a file `.opendivdb-identity` in its folder, by which the backup recognises it. Without the file, it is a different database.
- The server needs to write a little to the drive before it sends documents, so a full drive can also stop the copying.
- On Windows, a power failure just after the first backup connected can lead to `ErrSafetyStop` although nothing is wrong.
- The top folder of a macOS volume cannot be used for a backup, because it has hidden folders. Use a folder inside it.

## Testing

```
go test -race ./...
go test -run '^$' -bench . -benchmem ./...
```

The tests that need Docker are in `test/docker` and `test/standalone`:

```
go test -tags docker -count 1 -timeout 30m ./test/...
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
