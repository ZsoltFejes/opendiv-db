# How the live backup works

This page describes how the package `replication` keeps a copy of a database in another program, and what it does when something is missing or damaged. How to set it up is described in the [README](../README.md#live-backup) for a Go program, and in [server.md](server.md#live-backup) for the program `opendivdb`.

The database that programs write to is the **main copy**. Its program runs a `Server`. The **backup** is a folder that only a `Backup` changes, which connects to the server and asks for everything. Writers on the main copy never wait for a backup.

## The connection

Both sides know the same key. Each derives two key pairs from it, one for the server and one for the backup, and uses its own for TLS 1.3. Each accepts nobody but the other one. So there are no certificates to exchange, and whoever does not have the key can neither read along nor pretend to be one of the two.

Requests are HTTP. The backup asks one question at a time:

| Request | Answer |
|---|---|
| `connect` | The ID of the main copy, whether it was ever at the last position that the backup knows, and the number of the latest change |
| `marks` | What happened to each collection: whether it is in use, deleted, being removed or gone |
| `changes` | The documents that changed after a number, as they are now. If there are none, and the backup is not comparing, the server waits up to 30 seconds for one, or for a new mark |
| `collections` | The names of all collections in use |
| `list` | A part of a collection: the ID and the fingerprint of each document, and what cannot be read |
| `fetch` | The documents with these names, or that they do not exist |

The path has the version of the protocol, now 2. If the versions of the two programs differ, nothing is copied, and `Status` of the backup says why.

## Following changes

Each run of the server is a **session**. In a session, changes have numbers. The server remembers for the latest 100,000 changed documents which number their last change has, but not their content. The backup asks for what came after the last number that it has stored, and gets the current version of each document. If one changes three times in between, it is copied once.

Only `Delete` makes the server say that a document was deleted. If the server cannot read a document, it says that, and the backup keeps its version.

The numbers do not help if

- the server or the backup was started again,
- more documents changed than it remembers,
- or a collection arrived that nobody could use before, for example because its volume was not there.

Then the backup has to compare.

## Deleted collections

The list of the collections on the main copy says what happened to each one. This is called its **mark**. Marks have a number that rises with each deletion, restoration and removal. In each request about documents or collections, the backup says which number it knows. If the main copy has newer marks, it says so instead of telling anything about these collections, and the backup asks for the marks first.

| On the main copy | In the backup |
|---|---|
| The collection is deleted | It is marked as deleted too. Its files stay |
| It is restored | It is restored, and a comparison fetches the documents that are missing. If the backup never had files of the collection, it reports the collection as missing instead |
| Its files are removed for ever | They are removed too, but only if the backup took over exactly this deletion before, and has not carried it out yet |
| Its files are removed, and the backup missed the deletion | It keeps its files and reports that in `Status` |

A deletion is recognised by its time. Two times are only compared for being equal, because clocks can be wrong. That a collection is not in an answer never means that it was deleted.

If the backup cannot remove files, for example because a volume is away, it reports that and tries it again. Nothing new is stored in the collection until then.

There are limits:

- A backup that did not have a collection when it was deleted only has the mark. Nobody can restore the documents from it. If the collection is restored on the main copy, it is missing in the backup, and is only copied after the backup started with an empty folder. That can happen if a backup is new, was away, or gets a fresh copy while the collection is deleted, and with a collection that was empty, so that the backup never got a document of it.
- What was written shortly before a deletion may never have been copied, if the backup was behind. Neither `Status` nor `WaitForBackup` reports that. If the collection is restored on the main copy, the backup gets everything, unless it never had files of the collection.
- If the backup missed a whole deletion, and there is a new collection with the name, it takes both for the same one. A comparison then treats the old documents like others that are missing on the main copy.
- If somebody puts an old list of the collections back in the backup, it does not remove the files of a newer collection. It reports them, and does not copy the collection until its owner decides.
- A collection without documents is not copied.

## A backup that was away for too long

The backup writes down when the main copy last answered. If that is more than 30 days ago, it is outdated, and `Run` ends with `ErrOutdated` before it asks for anything or changes anything. Too much can have happened that it never heard of. A clock that is wrong can be the reason too, so its owner checks that first, then that the main copy is healthy, and then moves the folder of the backup away. After the next start, it gets a fresh copy. The old folder can have something that the main copy lost, so it should stay until the documents were checked.

`Promote` does not look at that time. Old documents can still be useful, and only the owner can decide that. It returns what the owner has to know about collections: which are deleted, how much of their time has passed and which of them have no documents here, which the main copy missed or had lost documents of, which could not be removed, and of which there is nothing here. The last ones stay missing in the promoted database, so nobody can read or write them until the owner puts their folder back, or deletes the collection because the folder is lost. A backup does not hear of every collection without documents, so some of these can be in no list. They do not exist in the promoted database.

## Comparing

A comparison finds every difference, whatever its reason is. The backup starts one after each start, when the numbers do not help, and otherwise about every 10 minutes, or less often if comparing takes long. Changes are copied in between.

1. The backup asks for the marks. Then it reads its own documents and notes a fingerprint of each one. A fingerprint is a SHA-256 hash of the ID, the time and the content.
2. It gets the list of each collection from the main copy, and fetches the documents that it does not have or that have another fingerprint.
3. What it has and what was in no list may be missing on the main copy. The backup asks for each of these documents once more.
4. Before it removes anything, it copies all changes up to then, and decides for each collection whether it looks like a loss.

## When documents are missing

A document that was deleted with `Delete` is deleted in the backup too, however many there are, as long as the server remembers the change. If only a comparison finds that documents are gone, the reason is not known. They were deleted while the backup was not connected, or they were lost.

The backup takes it for a loss, and keeps all of its documents of the collection, if

- the main copy does not have the collection at all, although nobody deleted it,
- at least 10 documents and more than half of those that the backup had are missing,
- anything is missing, and a part of the collection is damaged in the backup, so that it cannot count its documents,
- or it has kept documents of this collection before, and there are still some missing.

Everything else is deleted in the backup.

A collection with a loss is reported in `Status`, and the backup remembers it after a restart. It ends when nothing is missing any more. What the owner has to do depends on what happened, and `Status` says how:

- **The documents were lost.** Bring them back on the main copy, for example from the backup. Then the loss ends by itself.
- **They were deleted on purpose.** Stop the backup, move its whole folder away, and start it with an empty one. Keep the old folder until you have checked the documents of all collections. If the whole collection is missing, delete it on the main copy instead.

If a part of the collection is damaged in the backup, the backup needs a fresh copy in both cases, because it cannot tell whether something is still missing. Move its folder away only when the main copy has everything that is needed, and keep it until you have checked the documents there.

If the main copy misses a collection that is in its list, `Status` has an `ErrCollectionMissing` for it. The backup changes nothing in its copy until the collection is there again, or until somebody deletes it on the main copy.

The same rule applies in the backup. If a collection is in its list, and its folder is gone or empty, for example because the volume is away, `Status` has an `opendivdb.ErrCollectionMissing` for it. The backup does not copy the collection into the empty place, because it would forget which documents it kept there because of a loss. When the folder is there again, the next comparison goes on with it. Only if flushing failed because the folder went away, the backup must be started again first. If the folder is lost, the whole backup needs a fresh copy. The old one can have the only copy of documents of other collections, so it should stay until they were checked.

If the main copy has a collection but cannot use it, for example because the key is wrong for it, the backup leaves its own as it is and reports that.

## Damage

**On the main copy.** The server reports which documents cannot be read. That is a single one or a part of a collection, which is named by its range of hashes. The backup keeps its versions, goes on with everything else, and reports the damage in `Status`.

**In the backup.** A comparison fetches everything that is missing in the damaged part from the main copy. If the main copy could list the whole part and nothing went wrong with any document in it, the backup has everything again that the main copy has. It then ends the damage, and renames the damaged file so that it ends in `.damaged`. Nothing reads that file any more. What the backup does not have now counts as deleted.

There is a limit. If the main copy silently lost documents, and the backup had them only in its damaged part, neither knows of them any more. The `.damaged` file is then the last copy.

The damage stays in `Status`, and the next comparison tries again, if anything speaks against that. For example, the main copy cannot read the same part completely, a document of the part could not be copied, more damage appeared meanwhile, or the drive is full.

If the main copy does not have the collection, or the backup keeps documents of it because of a loss, the damaged file can have the only copy of something that the main copy lost too. Then the backup does not repair it, also not when the main copy has the collection again. `Status` says what to do: when the main copy has everything that is needed, stop the backup, move its whole folder away, and start it with an empty one. Keep the old folder until you have checked the documents.

**A failed flush in the backup.** If the drive reports an error when it should store something for good, nobody knows what it has. The collection then takes no changes until the backup is started again, and `Status` says so.

## Being sure that it is the right main copy

If the backup followed an empty database, or one that was restored to last week, it would lose the good documents. That is what the file `.opendivdb-identity` is for, which both have in their folder.

The main copy has a random ID in it. It also has a random name for each time that it was open and sent documents to a backup, and a counter that rises each time it sends some. The server first reads the documents, then raises the counter, and then sends both. The backup writes the counter to its own file before it stores the documents. So it never has a document from a later time than its file says.

When the backup connects, the server says whether its file ever had this position. If not, or if the ID is another one, `Run` ends with `ErrSafetyStop` and changes nothing. Then the owner has to decide which of the two is right: either make the backup the main copy with `Promote`, or move its folder away and start it with an empty one, so that it follows the main copy as it is now. The main copy remembers its last 10,000 names, so a backup that was away for longer is stopped too.

The server also looks at the file after reading and before each answer. If the volume of the database is gone, there is an error and not a database without documents.

A promoted backup gets a new ID. So other backups of the old main copy do not follow it by mistake.

## Knowing that the backup has everything

`Server.WaitForBackup` returns when a connected backup has stored every change made so far. Its last number alone does not prove that, because a backup that is still comparing already asks for the latest changes. So the server counts only a backup that waits for changes. It never does that while it compares.

If the server had to answer that it does not know a number, a backup counts again only when it has begun to compare on the same connection.

`WaitForBackup` does not say anything about documents that could not be copied. Only `Status` of the backup has them.

## Strangers

Everybody who reaches the port can connect. Until the first request, which needs the key, a connection counts as that of a stranger. There can be 100 of them, next to 100 connections of backups. If there are more, the oldest stranger has to leave, and not the one that comes. So strangers cannot keep a backup out by waiting. `Server.Refused` returns how many connections ended because the other side did not prove that it has the key, or because there were too many, and the address of the latest one.

## What the backup is not

- **It is not a history.** What is deleted or overwritten is soon the same in the backup. To go back in time, keep older copies as well.
- **It is not always complete.** The last changes before the main copy breaks can be missing.
- **It is not another place to write.** Two main copies cannot be put together again.
