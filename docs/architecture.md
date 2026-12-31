# Architecture

This page says which parts opendiv-db has, what each is responsible for, how a write, a read and a query go through them, and why it was built that way. The bytes on the drive are described in [storage.md](storage.md), and encryption in [encryption.md](encryption.md).

Decisions about how it behaves, and the reasons, are in [adr](adr):

- [Collection names are unique](adr/0001-collection-names-are-unique.md)
- [There is one database](adr/0002-one-database.md)

## The parts

```
cmd/opendivdb                    the program: settings, log, signals
   │
   ▼
server                           a database for other programs
   │
   ▼
opendivdb                        the public API: Database, Collection, Query, Subscription
   │
   ▼
internal/folder                  the folder of a database: its lock, and which collections there are
   │           │
   │           ▼
   │        internal/register    the list that says which collections there are, and which were deleted
   ▼
internal/shelf                   one collection: data files and a journal that agree
   │           │
   ▼           ▼
datafile    journal              files with documents, and files with the latest changes
   │           │                 (both use both of the following)
   ▼           ▼
record      disk                 headers and records with checksums, and the operations of the file system
```

Each part knows only those below it. The packages `client` and `server` do not know each other. Both use `internal/protocol`, which has the messages between them. `cmd/opendivdb` uses `client` for the commands that work with a running server.

| Part | Responsible for |
|---|---|
| `opendivdb` (the top folder) | Documents with JSON, queries, subscriptions, change notices, and when work in the background is done |
| `internal/folder` | Which collections exist, opening them, similar names, volumes that come and go, deleting, restoring and removing collections |
| `internal/register` | The list of the collections, in two copies |
| `internal/shelf` | That a confirmed write survives, recovery, splitting, cleaning, and what to do about damage |
| `internal/datafile` | One data file: adding records, and an index that says where each document is |
| `internal/journal` | One journal: adding records, and the list of the data files |
| `internal/record` | The format of headers and records |
| `internal/encryption` | A key for each file, or none |
| `internal/disk` | Files, folders, locks and flushes |
| `internal/part` | Which hash belongs to which data file |
| `internal/names` | Which names are the same for some disks |

`internal/shelf` and everything below it know nothing about the content of documents or the names of collections. They store bytes with an ID and a time.

## The way of a write

`Collection.Write` turns the value into JSON and checks the ID. `internal/folder` finds the open collection, or creates it. Then `internal/shelf` does this:

1. The hash of the ID says which data file has the document.
2. It takes the lock of this data file. Others can write to other data files meanwhile.
3. `WriteIfUnchanged` compares the stored version now, so nobody can change it in between.
4. For a moment, it takes the lock of the journal. The write gets the next number and the current time, and goes to the end of the data file and of the journal. If one of the two fails, both are cut back.
5. The index of the data file points to the new version. From now on, everybody reads it, and those who wait for changes are told.
6. With `FlushWrites`, the writer waits until the journal is on the drive. One flush counts for everybody who waits at that time.

Without `FlushWrites`, a goroutine begins to flush the journal at most about a second later.

A delete goes the same way, with a record that says that the document is gone.

If an error leaves it open what is on the drive, for example after a flush that failed, the collection refuses all changes with `ErrUnavailable` until the database is opened again. Reading goes on. To flush again would not help: an operating system can forget what it could not write, and then report success.

## The way of a read

`Collection.Document` finds the data file by the hash, and in its index the position of the latest version. It reads this one record from the file and checks its checksum. There is no cache of documents, because the operating system keeps files that are used often in memory anyway.

The indexes of all data files may use as much memory as `MemoryLimit` says. The index that was not used for the longest time is dropped, and built again from its file when somebody needs it. So a collection can have more documents than fit into memory, and reading then becomes slower. There is also a limit for open files.

## The way of a query

A query goes through all documents of its collection and keeps those that match, then sorts them and applies `After` and `Limit`. It needs memory for the documents of the collection while it runs. `MemoryLimit` does not count that.

A subscription is a query that runs again after a change in its collection. A notice only says that something changed. `Subscription.Next` then runs the query and returns the result if it differs from the one before. Many changes in a short time therefore need only one new query, and a slow reader never slows down a writer.

## The way of a deletion

`DeleteCollection` first changes the list of the collections on the drive. From then on, everybody who uses the collection gets `ErrCollectionDeleted`. It then waits for the calls that are still running and closes the files. They stay where they are, so `RestoreCollection` only has to change the list and open them again.

The files are removed in the background when the time of `KeepDeleted` is over. [storage.md](storage.md#what-happens-to-a-deleted-collection) says what is checked before that.

A collection that is in the list as in use, but whose folder is not there, is missing. That is an error and not an empty collection, so a lost folder or a volume that is away is noticed.

`Config.CollectionChanged` is called while the collection is locked, so it must not use the database. `Close` waits for it.

## Work in the background

An open database has two goroutines of its own. One sees to it that journals are flushed. Each flush has a goroutine for itself, so a drive that does not answer usually keeps no other collection waiting. The exception is a database with more data files in use than it may have open: to open one, it can have to close one on that drive, and waits for it. The other one starts new journals, splits and cleans data files, and removes the files of deleted collections. It does one collection after another, so if a drive does not answer, this work stops for all of them. No confirmed write is at risk then. If something fails, for example because the drive is full, the second one tries again after a second, and then after twice as long each time, up to a minute. A flush that failed is not tried again, but the next change after it returns the error. If the files of a deleted collection cannot be removed, `Config.CollectionChanged` is called with the reason. Nobody is told of the other errors.

If writers are faster than this work, they do a part of it themselves, so that journals cannot grow without limit. If that fails because the drive is full, their changes return the error until there is space.

`Close` ends the calls that wait and the queries that run, waits for all others, brings everything to the drive and lets go of the locks. If it returns no error, opening needs no recovery. A database that nobody closes is not damaged, but opening it takes longer and needs free space.

## After a crash

Opening a collection that was not closed compares the journal with the data files, and gives each data file the writes that it does not have. What was not written completely is cut off. This starts from the beginning if it is interrupted, and at each moment, everything is in at least one place on the drive.

This needs memory for the changes in the journals, several times as much as their size. For a journal of 67 MB, it was 200 to 250 MB. Up to 8 collections are opened at the same time, and `MemoryLimit` does not count that.

If something is missing that no crash can explain, a file was damaged. Then the documents that can be affected are reported as unreadable, or the whole collection is unavailable if nobody can say which ones these are. The storage never shows an older version of a document as if it were the current one when it can know that a newer one is missing. Damage in one data file leaves the documents in all others usable. But a query or a subscription needs the whole collection, so it returns an error. A single document is repaired by writing it again, but a damaged part of a collection stays damaged. [What survives what](durability.md) says what can be lost, and when that is reported.

## Reasons for the main decisions

**Many documents in one file, and not one file for each document.** A file for each document needs at least one block of the drive, and several operations for each write. Listing a collection has to open every file. With many documents per file, small documents need little more than their own size, and a query reads few files from beginning to end.

**New versions are appended.** Nothing that was confirmed is ever overwritten in place, so an interrupted write can only damage itself, if the drive [leaves alone what is next to it](durability.md#what-is-assumed). The price is that files have old versions in them for a while.

**Data files are split by the hash of the ID.** The hash alone says where a document is, so there is no index that could become wrong. All data files grow at the same speed, whatever the IDs look like.

**A journal for each collection.** Writers to different data files share one flush, and flushing takes far longer than writing. The journal is also a second copy of the latest writes, which repairs most damage from a crash. Because each collection has its own, a collection can be a link to another volume, and a problem of one does not stop writing and reading in the others.

**Data files are limited to about 5,000 documents or 4 MB.** They are replaced as a whole when they are split or cleaned, and small ones need little time and space for that. Damage also affects fewer documents.

**A list of the collections.** The folders alone cannot say whether a collection was deleted, lost, or never there. The list can, so nobody has to guess it from what is missing. Only the database adds a collection to it, when it creates one or when a lost list is written again. So as long as there is a list, files that somebody copied into the database, or that are left of an old collection, are not taken for one in use.

**One program at a time.** The lock of the folder keeps others out. So everything that is in memory is right, and nobody has to look at the drive whether somebody else changed something. Several programs share a database through the server.

**No goroutine of the storage goes on in the background.** The storage says what there is to do, and the database decides when. That makes it possible to test the storage at each single step, with a simulated disk that loses power, runs full or damages files.

## How it is tested

- `internal/shelf` runs random operations on the simulated disk and stops them at random moments. After each stop, it opens the collection and compares it with what was confirmed. A failure prints a number with which it can be repeated.
- `client` runs with its server in one program, with a network in memory that cuts connections. Time is simulated there, so waiting takes none.
- `test/standalone` runs the program `opendivdb` in its container image.
