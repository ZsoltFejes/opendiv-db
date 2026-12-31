# What survives what

This page says which changes are kept after a crash, a power failure, an error of the drive or damage, what can be lost, and when you hear of it. What to do about damage is described in [Damaged documents](operations.md#damaged-documents), and the files in [storage.md](storage.md).

A change is an `Add`, `Write`, `WriteIfUnchanged` or `Delete`. It is confirmed when the method returns `nil`. `FlushWrites` is a [setting](../README.md#configuration), and it is off by default.

## In short

| What happens | With `FlushWrites` | Without `FlushWrites` |
|---|---|---|
| The program is killed, panics, or ends without `Close` | Every confirmed change is kept | The same |
| The operating system crashes, or the power fails | Every confirmed change is kept | The newest changes can be lost, usually those of about the last second |
| The drive is full | The change returns an error and is not saved. Nothing that was confirmed is lost. On some file systems, for example on a Mac, the failed change [sometimes cannot be taken back](#after-an-error-of-the-drive), or only the flush fails. Then the next row is true | The same |
| The drive cannot flush | The change returns `ErrUnavailable`, and the collection takes no more changes | The next change returns `ErrUnavailable`. Confirmed changes since the last flush can be lost, also without a crash |
| A data file is damaged | The documents in the damaged place are unreadable, and that is reported when somebody reads them. What the journal still has is [repaired](#what-repairs-it), often only later | The same |
| The journal is damaged | Usually nothing is lost, because the data files have everything too. If its beginning, its list or the record of a split or cleaned data file cannot be read, the whole collection can be [unavailable](#what-makes-a-whole-collection-unavailable) | The same |

If a crash or a power failure and damage come together, more can be lost, see [What can be lost without an error](#what-can-be-lost-without-an-error) and [What makes a whole collection unavailable](#what-makes-a-whole-collection-unavailable). All of this is only true if the drive and the file system do [what is assumed](#what-is-assumed).

## When a change is confirmed

**With `FlushWrites`**, the change and all earlier ones of its collection are on the drive. The change itself is in the journal.

**Without it**, the operating system has the change, in the data file and in the journal. The program keeps nothing back, so it does not matter how it ends. The flush begins at most about a second later. It takes as long as the drive needs, so with a slow drive, more than the last second can be lost. There is no upper limit.

- After a power failure, the changes of a collection are kept up to one of them, and all later ones are lost. An older one is never missing while a newer one is there. Each collection is flushed on its own, so one can lose more than another.
- Deleting a document that does not exist returns `nil` too.
- Others can read a change before it is confirmed, and subscriptions can show it. This is also true with `FlushWrites`, so a power failure can undo something that somebody has seen already.
- A change that has not returned yet when the program or the computer stops can be there afterwards or not, but never a part of it.

**Creating, deleting and restoring a collection** is on the drive when it is confirmed, also without `FlushWrites`. For the first document of a new collection, the same is true as for every other one.

## When a change returned an error

- **After `ErrUnavailable`, the change can count**, also without a power failure. This happens if the drive could not flush it, or if a change that failed could not be taken back. It can be visible at once, and also after the next opening.
- **After any other error, it does not count** and never will, for example after `no space left on device`. It was taken back on the drive too.

To find out, open the database again and read the document. The same is true for a collection after an error of `DeleteCollection` or `RestoreCollection`: if the program ends soon after it, the collection can be in either state. Only if `DeleteCollection` returns `ErrCollectionDeleted`, it is certainly deleted. Then its files could not be closed without an error, so its latest changes may be missing if it is restored.

With the SDK, an error of the connection, a context that ended, and `Close` during the call leave it open too, see [When the connection breaks](server.md#when-the-connection-breaks).

## After an error of the drive

**If a flush fails**, or a failed change cannot be taken back, nobody knows what is on the drive. The collection then refuses all changes with `ErrUnavailable` until the database is closed and opened again. Reading goes on, and so do the other collections. Trying the flush again would prove nothing, because an operating system can forget what it could not write, and then report success.

Without `FlushWrites`, the flush happens in the background, and nobody is told of its error. The next change of the collection returns it, or `Close`. If the program ends without either, nobody hears of it, although confirmed changes can be lost.

**A full drive** is not such a case, as long as only writing fails. The change returns the error, reading goes on, and changes work again when there is space. New journals and splitting and cleaning of data files wait for space too, and are tried again at least once a minute. Nobody is told of that either, until the journal is too long and changes fail. But some file systems report a full drive only when they flush, and some, such as APFS on a Mac, sometimes cannot take back the failed change when they are full. Then the collection refuses changes as described above.

**If the folder of a collection goes away** while the program runs, for example with its volume, or because somebody renames it, the next flush notices it. Until then, changes are still confirmed without `FlushWrites`. They are in the files that went away, and are lost if these are deleted. After that, the collection refuses changes, also when the folder is back, until the database is opened again. If nobody writes, `Collections` and `Check` notice it.

## After a crash

A collection that was not closed is recovered when it is opened:

1. The journals and the ends of the data files say which changes there are.
2. Everything that counts goes into a new journal. That is every change up to the first one that is missing. Then the old journals are removed.
3. Each data file gets the changes that it does not have, and what was not written completely is cut off.
4. Data files that nobody needs are removed. If one cannot be read completely, or if anything is damaged, it gets a name that ends in `.damaged` instead.
5. If this is interrupted, it starts from the beginning the next time, because everything is in at least one place on the drive at each moment.

This needs time, and memory for [several times the size of the journals](architecture.md#after-a-crash). **It also needs free space.** On a full drive, the collection is `ErrUnavailable` and cannot even be read until there is space. A collection that was closed without an error opens and can be read on a full drive.

[Storage](storage.md#reading-a-collection) says exactly how the state is found.

If `Close` returns `ErrUnavailable`, changes since the last flush that succeeded may not be on the drive. If it only returns that there is no space, everything is there.

## Damage

Each record has a checksum, and with encryption also an authentication tag. So damaged content is not returned as a document. Without encryption, the checksum misses about one in 4 billion random damages.

**Damage is noticed when somebody reads**, not when it happens:

| When | What is checked |
|---|---|
| Opening after `Close` | The whole journal, and that the data files are there with their length. Not what is in them |
| Opening after a crash | Also the ends of the data files |
| The first `Document`, `Delete`, `WriteIfUnchanged` or query that needs a data file, and again when its index was dropped from memory | The heads of all records, also those of old versions |
| `Add` and `Write` | Only that the data file is there with its length, when it has to be opened |
| Reading a document, or a query | The content of what is read |
| A new journal | The heads in the data files that changed, and the content that is new in them |

**A data file that is damaged or gone is not reported at the start.** `Collections` and `Check` only look whether the folder of the collection is there, so they never show it, not even after somebody got `ErrUnreadable`. You hear of it when you read, for example with a query of the whole collection, or from `WriteIfUnchanged`. `Add`, `Write` and `Delete` return no error for it.

**If only the content of a document is damaged**, this document is `ErrUnreadable`. All others can be read.

**If the head of a record is damaged**, or a data file is too short or gone, nobody knows what else was in it. All its documents are `ErrUnreadable` then, except those that a journal still has. The head of an old version is enough. A data file usually has up to about 5,000 documents or 4 MB. An ID that never existed is `ErrUnreadable` in this part too, and not `ErrNotFound`.

**The same damage can first show as one document and later as a whole part**, because the heads are only read when the index is built.

A query and a subscription need the whole collection, so they return only an error as long as anything in it is unreadable. `Document` and `All` still return the other documents.

### What repairs it

- **The journal has the latest changes once more.** A document whose content is damaged in the data file is `ErrUnreadable` at first, even if the journal has it. It is repaired from there when the next journal starts, when its data file is split or cleaned, or by `Close`. `Close` does it only if something was changed since the collection was opened, or since the last journal. Opening after a crash also writes the end of each data file again from the journal.
- **There is a gap in this.** The content of a document is checked once: when a new journal starts, or when its data file is split or cleaned. If it is damaged after that, the next journal does not check it again, although the current one can still have it. Unless the document is written again, or its file is split or cleaned, before the next journal starts, the good copy goes with the current one, and the document stays unreadable. Reading it does not save it.
- **Writing a single damaged document again, or deleting it**, repairs it. `WriteIfUnchanged` cannot do that, because it has to read the document first.
- **A damaged part stays damaged.** Documents in it can be written again and read then, but queries of the collection return the error for ever, even if every document was written again. The way out is a new collection with the documents that `All` still returns.

## What can be lost without an error

In these cases, confirmed changes are gone, also with `FlushWrites`, and nothing reports it. Each needs several mishaps at the same time:

- **The power fails, and changes of the last flush are damaged in the journal, or everything from an earlier change up to the end of the journal.** The data files also have them, but these are not flushed for a confirmation, so the power failure can take them away there. Then the first change that is missing in both is lost, and all later ones with it, also those that could still be read. The documents have their older version, or are not there. One flush can confirm the changes of several writers. If a later record says that a missing change was on the drive, the loss is noticed, and the collection, or sometimes a part of it, cannot be used instead.
- **The power fails, and the journal is damaged from the record of a split or cleaned data file on, up to the end of the journal.** If the data files have lost the later changes too, the collection goes on with the old file, without those changes. If anything still shows them, the collection is unavailable instead.
- **Somebody deletes the journal while the program runs, and the power fails before a new one starts.** Writing goes on without an error, because the open file still exists for the program. If the collection was created since the program started and its data file has nothing on the drive yet, it opens as a new and empty one. Otherwise, it is unavailable.
- **A journal of another collection is in the place of the own one, and the header of the own data file is damaged.** The collection can then take over the foreign journal, and its own documents are lost, also in the file. It returns documents of the other collection, or is empty if that never had any. In other cases, reading returns `ErrUnreadable`. With encryption, this is possible only if the other collection had the same name and the same key.
- **The first copy of the list of the collections is damaged, and the second one is older**, because the drive could not write it at the last change. A collection that was deleted can be in use again then, and a new one can be missing in the list. `UnlistedFolders` returns its folder then.

## What makes a whole collection unavailable

A collection cannot be opened if its files show that something is missing which was on the drive, and nobody can say which documents are affected. It is `ErrUnavailable` then, also for documents that were flushed long ago, and every opening fails again. The other collections are not affected. This happens

- if the power fails, and the journal is damaged further forward, so that a later record shows that something is missing. If the data files still have the missing changes of documents, for example because only the program was killed, nothing is lost. Sometimes only a part of the collection is affected, which is damaged as [described above](#damage);
- if the journal is gone, for example because somebody deleted it, or so damaged that neither copy of its beginning or of its list can be read. This needs no power failure, and also happens to a collection that was closed, although the data files have everything. After a crash, the same is true for the record of a split or cleaned data file, if there are later changes. If somebody deletes the journal while the program runs, `Close` writes a new one if something was changed;
- if there are files of another collection in the folder. When they are gone, the collection opens again.

## What nobody notices

- **An older copy of the whole collection** in the place of the current one.
- **Damage in content that nobody reads.**
- **Damage on the drive while the operating system still has the right content in memory**, because reading is answered from there.
- **Without encryption, also changes on purpose**, if somebody calculates the checksum again, and folders of collections that were exchanged. With encryption, both are noticed. [What it protects from](encryption.md#what-it-protects-from)

## What is assumed

The database cannot check any of this:

- **A flush that reports success has reached the drive.** Files and folders are flushed with `fsync` on Linux and with `F_FULLFSYNC` on macOS, which also empties the cache of the drive. If a file system on a Mac does not support that, for example that of another computer, `fsync` is used. It does not empty the cache of the drive, and nothing reports it.
- **Names of files are on the drive after their folder was flushed.** Some file systems cannot flush folders. That is not reported either, and new files can lose their names in a power failure then.
- **An interrupted write damages nothing that was there before.** Records are appended without regard to the sectors of the drive, so a new one can begin in the same sector as an old one. A drive that destroys the whole sector when the power fails can damage confirmed changes.
- **Renaming a file is atomic**: after a crash, there is either the old one or the new one. The list of the collections relies on it.
- **`flock` keeps other programs out**, also on other computers if the file system is shared. On network file systems, that depends on how they are mounted. If two programs can use the same folder, both damage it.
- **Nobody touches the files while a program uses them.** This includes the lock files. Without `.opendivdb-lock`, the collection refuses changes after the next flush. Without `.opendivdb-database`, a second program can open the database.
- **The names of the folders above a new database are on the drive.** The database flushes them if it may read these folders. Otherwise, a power failure soon after the creation can take away the whole folder.
