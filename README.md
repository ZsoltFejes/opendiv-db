# opendiv-db

A document database in Go. A document is a value in JSON with an ID. A collection is a folder, and each of its files has many documents. Documents can be encrypted.

There are two ways to use it:

- **As a package inside one Go program.** Nothing else has to run. This page describes it.
- **As a server for several programs**, which can run on other computers. The program `opendivdb` has the database, and Go programs use it with an SDK that has the same methods. See [opendiv-db as a server](docs/server.md).

Start with the package if only one program needs the data. The files are the same, so the server can take over the folder later. Decide before the first document whether they should be encrypted: a key cannot be added later, so a folder without encryption stays like that on the server too.

It needs Go 1.27 or newer, and Linux or macOS. [First steps](docs/server.md#first-steps) says how to use the server and the SDK from a checkout of this repository.

More about how it works:

- [Architecture](docs/architecture.md): the parts, the way of a write, a read and a query, and the reasons for the main decisions
- [How data is stored](docs/storage.md): the files, byte by byte
- [Encryption](docs/encryption.md): how it works, and what it protects from
- [How the live backup works](docs/replication.md)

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
- `Close` ends everything that still runs, and brings all changes to the drive. A program that ends without it loses nothing that was confirmed, as long as the computer goes on running, but the next `Open` takes longer.
- Do not change, copy or delete files while a program uses the database. **To copy a database, close it first and copy its whole folder.** Most copies of a folder that is in use cannot be opened.
- The program needs permission to list the folder and to create files in it.
- A document ID can be any text of 1 to 1,024 bytes in UTF-8. IDs that differ in anything, for example in letter case, are different documents.
- A collection name becomes the name of a folder. It must be UTF-8, cannot be empty, `.` or `..`, contain `/`, `\` or a zero byte, or be longer than the disk allows. The name `lost+found` and names that start with `.opendivdb-` are reserved.
- Collection names are unique, and names that differ only in letter case, or in how Unicode builds the letters, count as the same. The first one that is used is right, and creating another one returns `ErrInvalidName`.
- Only the database creates collections, and it keeps a [list](#rebuilding-the-list-of-the-collections) of them. A folder that is not in the list never becomes a collection by itself, whether it is empty or has the files of a collection. If it is empty, a new collection can be created in it. As long as it has files, creating a collection with its name returns `ErrUnavailable`, so move it away. `database.UnlistedFolders()` returns the folders that `Open` found like that.
- A collection can be a link to a folder on another volume. Do not give it two names: only one of them can be used.
- `Documents` reads one document after the other. If others are written in the meantime, the result can contain some of the new ones and not others.
- A program that stops during a write leaves the old document intact. A power failure can undo the writes and deletes of about the last second. With `FlushWrites`, a change that was confirmed is on the drive.
- Damage never gives you a wrong document. The documents that are affected return `ErrUnreadable`, and so does every query of their collection. The others can still be read one by one. If the error names a single document, saving that again repairs it. If it names a part of a collection, the folder has to be replaced, see [Damaged documents](docs/server.md#damaged-documents).
- Errors can be checked with `errors.Is`:

| Error | Meaning |
|---|---|
| `ErrNotFound`, `ErrChanged` | There is no such document or collection. Somebody changed the document |
| `ErrInvalidName`, `ErrInvalidFilter` | The name or the ID is not allowed. The query does not fit the documents |
| `ErrCollectionDeleted` | The collection was deleted, see [Deleting a collection](#deleting-a-collection) |
| `ErrCollectionMissing` | The folder of the collection is gone, although nobody deleted the collection. Bring it back, for example by connecting its volume. If it is lost, delete the collection. It is also an `ErrUnavailable` |
| `ErrUnavailable` | The collection cannot be used at the moment, for example because its folder cannot be read or was not created by the database. After an error of the drive, it can still be read, but takes changes only after the database was opened again. If `Open`, `OpenReplica` or `Promote` returns it, the list of the collections can be damaged or missing, see [Rebuilding the list of the collections](#rebuilding-the-list-of-the-collections) |
| `ErrListReadable` | There is nothing to rebuild, see [Rebuilding the list of the collections](#rebuilding-the-list-of-the-collections) |
| `ErrUnreadable`, `ErrWrongKey` | Something is damaged. The key is not that of the database |
| `ErrInUse`, `ErrClosed`, `ErrSubscriptionClosed` | Another `Database` uses the folder. `Close` was called. The subscription is over |
| `ErrReplica`, `ErrNotReplica`, `ErrReadOnly`, `ErrIdentity`, `ErrOutdated` | See [Live backup](#live-backup) |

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

A database keeps a list of its collections in the files `.opendivdb-collections-1` and `.opendivdb-collections-2`. If one is damaged, the other one repairs it. If both are damaged, or missing although there are collections, `Open`, `OpenReplica` and `Promote` return `ErrUnavailable`. A folder that cannot be read, for example a link to a volume that is away, counts as a collection then, unless its name is `lost+found`, is not valid UTF-8, begins with a dot or ends in `.tmp`. So if only collections with a dot or `.tmp` are left and none of them can be read when the list is lost, nobody notices. `Promote` refuses without collections too. The program `opendivdb` has [a command](docs/server.md#a-damaged-or-missing-list-of-the-collections) that writes the list again from the folders that are there. In Go, `RebuildList` does the same:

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

- Before that, stop the program that uses the database, and put everything in its place, for example mount all volumes. If the database has a live backup, stop that too.
- Compare the names with what you expect. A collection whose folder is missing or empty, for example because its volume is not mounted, is not in the list, and nothing reports it any more. If its folder is lost, it has to come from a backup. Collections that were deleted are in use again if their files are still there.
- `LeftOut` has the folders that are not in the list although they have files of a collection or cannot be read, with the reason. Either the files belong to a collection with another name or key, or the folder cannot be read and its name begins with a dot or ends in `.tmp`, like those of operating systems and other programs. Every other folder that cannot be read is an error, and no list is written.
- Give a renamed folder its old name back. If there is a folder with that name already, the other one can be an old copy, so move it away. Move the folder of another database away too.
- If you put a folder back, or give one its old name back, after the list was written, the database does not use it. `RebuildList` never replaces a list that can be read, but returns `ErrListReadable`. So move both files of the list away, and rebuild it again.
- If your own collections are in `LeftOut` with `ErrWrongKey`, the key or the salt was the wrong one. Move both files away here too before you try again.
- Without encryption, nobody can tell a copied or renamed folder from the original, so it is in the list.
- Start the live backup again only when no collection is missing on the main copy. Otherwise, it can remove documents that only it still has.
- Never put an earlier copy of the two files back instead of rebuilding the list. It can call a collection deleted that is in use now, and then its files are removed when the time for restoring is over.

## Live backup

The package `replication` keeps a copy of a database in a second program, best on another machine. The program `opendivdb` has it built in, see [Live backup](docs/server.md#live-backup) there. Usually a change arrives there within a fraction of a second. It is a copy of the current documents, not a history: what is deleted or overwritten on the main copy is soon deleted or overwritten in the backup too. To go back in time, also keep copies of the backup's folder, made while the backup is stopped.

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
defer backup.Close()
err = backup.Run(ctx) // until ctx ends
```

- **Key:** Both programs need the same random key with at least 26 characters. Create it with `openssl rand -hex 32`. Do not invent one, because a stranger who can reach the port can try out guesses without being noticed. It encrypts the connection and proves to each side who the other one is, so no certificates are needed. Whoever has it can read the whole database. It has nothing to do with `EncryptionKey`, which can be different on both sides.
- **Network:** The backup connects to the main copy. It must reach the port directly, through a VPN or through port forwarding. A proxy that decrypts HTTPS cannot be in between.
- **Reading:** `backup.Database()` can be read and subscribed to at any time. Its methods that change documents return `ErrReadOnly`.
- **Interruptions:** `Run` keeps trying while the main copy cannot be reached, and then copies everything that it missed. If the network goes silent without closing the connection, the backup notices that after 90 seconds. It also compares both copies about every 10 minutes, less often if that takes long, and repairs differences.
- **Cost:** Writes on the main copy never wait for the backup or the network. On a fast network, the backup has a change about 10 ms later. During a comparison, the backup needs memory for a fingerprint of each of its documents.

`backup.Status()` tells whether the main copy answers, when the backup last had every change, why nothing is copied at the moment, and which documents could not be copied. Watch it, because a backup that has not worked for weeks looks like any other folder. Raise an alarm if

- `Run` returned an error, for example `ErrOutdated` because the main copy did not answer for more than 30 days,
- `NotCopiedCount` stays above 0, or
- `UpToDate` is more than an hour old. It stands still until both copies were compared after one of the programs was started. With 200,000 small documents, that took less than 2 seconds on one computer, and a first copy 12 seconds.

### When documents are missing on the main copy

Documents that are deleted with `Delete` while the backup is connected are deleted in the backup too, however many they are. Only if more than 100,000 documents change faster than the backup can follow, it compares both copies instead.

If a comparison finds that documents are missing on the main copy, it looks at each collection. The backup keeps its documents and reports the collection in `Status` if

- the main copy does not have the collection, although nobody deleted it,
- at least 10 documents and more than half of those that the backup had are missing, or
- anything is missing, and a part of the collection is damaged in the backup.

It still copies new and changed documents of this collection, and follows all others. From then on, comparisons delete nothing in this collection, also after a restart, until you decide what happens next:

- **The whole collection was lost:** Stop both programs. If there still is a folder of the collection on the main copy, move it away. Then copy the one of the backup there, and start both again. This works if both use the same `EncryptionKey` and `Salt`.
- **Only some documents were lost:** Write them on the main copy again. [Documents that only the copy has](docs/server.md#documents-that-only-the-copy-has) has a program for that.
- **They were deleted on purpose:** Stop the backup, move its whole folder away, and start it with an empty one, so that it gets a fresh copy. Keep the old folder until you have checked the documents of all collections. If the whole collection is missing and nobody needs it any more, delete it on the main copy with `DeleteCollection` instead. Then the backup needs no fresh copy.

**Smaller losses are followed like any deletion.** So if the main copy may have lost something, for example in a power failure, stop the backup and copy its folder before the main copy runs again. [After a power failure](docs/server.md#after-a-power-failure) describes how to go on.

If documents are damaged on the main copy, the backup reports it and keeps its good versions. If the error names single documents, read them from `backup.Database()` and write them on the main copy again, which repairs them. If it names a part of a collection, that is not enough: replace the folder of the collection by that of the backup, as described in [Damaged documents](docs/server.md#damaged-documents). Never delete a damaged file.

### When a collection is missing in the backup

If the folder of a collection is gone or empty in the backup, although nobody deleted the collection, the same rule applies as on the main copy: it is missing, and using it returns `ErrCollectionMissing`. The backup reports that in `Status`, does not copy the collection again, and follows all others.

- **The folder is only away**, for example with its volume: Bring it back. The backup then copies what changed meanwhile. If the folder went away while the backup was running, start the backup again.
- **The folder is lost:** Make sure that the main copy has the collection. Then stop the backup, move its whole folder away, and start it with an empty one, so that it gets a fresh copy. Keep the old folder until you have checked the documents of all collections, also of deleted ones, because it can have the only copy of some. Never empty the folder of a single collection.

### When a collection is deleted

The backup follows `DeleteCollection` and `RestoreCollection`. It removes the files when the main copy has removed its own.

- If the backup missed the whole deletion, it keeps its files and reports that in `Status`. If you do not need them, move the folder of the backup away and start it with an empty one.
- A backup that starts after a deletion does not get the documents of the deleted collection. Only the main copy can restore it. Then the backup reports the collection as [missing](#when-a-collection-is-missing-in-the-backup), and needs a fresh copy to get it. The same happens if the backup never got a document of the collection, because it was empty.
- What was written shortly before a deletion may never arrive in the backup, if that was behind, and neither `Status` nor `WaitForBackup` says so. If you may need the collection after changing over, restore it on the main copy before that, and look at `Status` afterwards.

### When the backup was away for too long

If the main copy did not answer for more than 30 days, `Run` returns `ErrOutdated` and changes nothing, because the backup cannot know any more what happened meanwhile. Check the clock of the computer, and make sure that the main copy is healthy. Then move the folder of the backup away and start the backup with an empty one, so that it gets a fresh copy. Keep the old folder until you have checked the documents. `Promote` still works, if you need the old documents.

### When the main copy is another one

`Run` ends with `ErrSafetyStop` and changes nothing if the main copy is a different database than before, for example because its volume is missing and the program started with an empty folder, or if its folder was restored to an earlier state. If the main copy has the wrong folder, correct that and start both programs again. If the backup has the better documents, make it the main copy. Only if the main copy is right, move the folder of the backup away and start the backup with an empty one. Keep the old folder until you have checked the documents.

`ErrIdentity` with the text that the folder of the database is no longer in its place means that another folder is there now: put the right one back, and nothing else has to be done. If the file `.opendivdb-identity` is damaged, `NewServer` or `OpenBackup` returns `ErrIdentity` too. If the error says that a newer version of the library wrote it, `Open` returns it too. Use that version then, and leave the file where it is. Otherwise, on the main copy, move the file away, which makes it a different database. In both cases, move the folder of the backup away then, and start the backup with an empty one. If the main copy is gone, move only the file in the folder of the backup away: `Open` opens it like any database then, but nobody tells you what `Promote` would have returned. A collection that was empty can be missing then. Delete it, or go on without the name.

### Making the backup the main copy

Close the backup and call `Promote` once for its folder:

```go
promotion, err := opendivdb.Promote("backup")
if err != nil {
	return err
}
```

`promotion` says what you have to know about collections. Look at it before you open the database: `Deleted` has the deleted collections, and for each how much of its time has passed. `Open` removes those whose time is over, by the `KeepDeleted` that you give it. If `IsMissing` is true, there are no documents here, and restoring the collection brings nothing back. `Missing` and `Kept` are collections that the main copy had lost, completely or in part, and `Blocked` those whose files could not be removed. The database has what is here of the `Missing` ones, which can be nothing, and the documents of the `Kept` ones, unless their folders were lost here and the list of the collections was rebuilt after that.

`NotHere` are collections of which there is nothing here: their folder was moved away or lost, its volume is away, or they were restored on the main copy and the backup never had their files. They stay missing, so reading and writing return `ErrCollectionMissing`. If you have such a folder, put it back before you open the database. If it is lost, delete the collection with `DeleteCollection`. Its name can be used again when the time in `KeepDeleted` is over and nothing is left in the place of the folder. A backup does not hear of every collection without documents, so some of these can be in no list. They do not exist in the database.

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
- If the disk of the backup allows fewer names than that of the main copy, for example shorter ones, it cannot copy the collections with the others. They are reported.
- Backups can have 100 connections together, and strangers who have not proven that they have the key another 100, so that they cannot use up the files that the main program may open. If more strangers come, the oldest has to leave, so it takes very many at once to keep a backup out. `Server.Refused` returns how many connections were closed because of this or without the key. Do not offer the port to the internet nevertheless.
- The main copy has a file `.opendivdb-identity` in its folder, by which the backup recognises it. Without the file, it is a different database.
- The server needs to write a little to the drive before it sends documents, so a full drive can also stop the copying.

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
