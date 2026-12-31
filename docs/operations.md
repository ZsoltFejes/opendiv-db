# Running the database

This page is for whoever runs a database, in an own Go program or with the program `opendivdb`. It says what the database needs, what to watch, and what to do when something went wrong. How to set up the program, its log and containers are described in [opendiv-db as a server](server.md), and what is kept after a crash or damage in [What survives what](durability.md).

- [What it needs](#what-it-needs)
- [What to watch](#what-to-watch)
- [When something went wrong](#when-something-went-wrong)
- [Known behaviour](#known-behaviour)

## What it needs

### System and drive

- **Linux or macOS, and a local drive or block storage.** A network file system is neither refused nor reported, but the database relies on what many of them do not guarantee: that a lock also keeps out programs on other computers, that a flush reports success only when everything is on the drive, and that renaming a file is atomic. [What is assumed](durability.md#what-is-assumed) has the whole list.
- **All permissions in the folder of the database** and in those of the collections: listing, creating, renaming and removing files, and reading and writing the existing ones. A collection with a file that can only be read cannot be used. The program `opendivdb` creates files that only its own user can read, so always run it as the same user.
- **One program at a time.** A second one gets `folder is used by another program`.

### Space on the drive

A collection takes up more space than its documents:

- About twice as much if they change often, and up to three times as much for documents of more than about 4 MB.
- Up to about 8 MB more for each data file, and up to about 150 MB for journals.
- Data files that were replaced stay until the next journal is finished. If nobody writes any more, that is when the database is closed.
- Damaged data files stay for ever.

**Leave some space free.** Opening a collection after a crash writes a new journal before the old ones are removed, which can take up to about 150 MB for each collection. Without that space, the collection cannot even be read.

**Deleting does not free space quickly.** A deleted document stays in its data file until that is [cleaned](storage.md#what-happens-to-the-files), and a deleted collection keeps all its files as long as it can be restored, usually for 90 days.

### Memory

`MemoryLimit`, or `database.memory_limit` in the settings of the program, only limits the memory for finding documents: 56 bytes and the length of the ID for each document. All of this comes on top of it:

- **Queries.** Each needs memory for its whole collection while it runs, and holds the complete result. The server runs at most 8 at the same time, and others wait. That also applies to the first result of a subscription. When many clients connect again after a restart, other queries wait behind these.
- **Subscriptions.** The latest result is kept for each. The results after a change are not limited to 8 at the same time. Measured through TLS, with 100 subscriptions to one collection of 5,000 documents of 1 KB, the server needed about 180 MB while all of them started, which took 0.6 seconds, and about 800 MB for a moment each time one document changed.
- **Documents that clients save at the same moment.** They have no common limit.
- **Opening after a crash.** It needs several times the size of the journals, for example 200 to 250 MB for 67 MB. The journals of one collection can have about 150 MB together. When the database is opened, 8 collections are opened at the same time, so it can be up to about 4 GB (calculated, not measured).

### Open files

The database has these files open: one for itself, two for each collection, also for those that nobody uses, and data files up to a quarter of the limit for open files, but at least 64 and at most 4,096. The server needs one more for each connection. So the limit should be well above twice the number of collections.

Go raises the soft limit to the hard one, so the hard limit counts: `LimitNOFILE` in systemd, `--ulimit nofile` in Docker. At the limit, the error is `too many open files`. A collection that could not be opened is `ErrUnavailable` until there are free files, and a request that needs one fails. Nothing is damaged by that.

### Volumes

A collection can be a link to a folder on another volume. If the volume is away, the collection [is missing](#a-collection-is-missing), and all others work.

**If the volume of the whole database is away and there is an empty folder in its place, the database starts as a new and empty one**, without a warning. New documents then go to the wrong drive. So let the empty folder belong to `root`, and run the program as another user: then it cannot start without the volume.

## What to watch

| In a Go program | With `opendivdb` | What it shows |
|---|---|---|
| `Collections` | `opendivdb collections` | Each collection, and why it cannot be used. Ask regularly: the log only has what was wrong at the start |
| `UnlistedFolders` | The log at the start | Folders that are not used because the database did not create them |
| `Config.CollectionChanged` | The log | A collection was deleted, restored or removed, or its files could not be removed |
| The errors of all methods | The log, at most once a minute for each kind, and the errors at the clients | Everything else |

The log leaves out paths and names of files. `opendivdb collections` shows them.

**Nobody is told of these**, so do not take silence for health:

- **A damaged or missing data file**, until somebody reads its documents. The database starts without an error, and `Collections` shows nothing. To find out, query each collection.
- **A flush that failed in the background**, until the next change of the collection or `Close`.
- **A collection that refuses changes** after an error of the drive, until somebody changes something. `Collections` shows no problem, because it can still be read.
- **Splitting, cleaning or a new journal that failed**, for example because the drive is full. It is tried again at least once a minute. Watch the free space of the drive.

## When something went wrong

**Never delete, change or rename a file of the database, and never put one from another folder into it.** A file under a wrong name can be deleted, or be taken for damaged. The only exceptions are the ones on this page. "Move a folder away" means to give it another name on the same drive, outside of the folder of the database.

In a Go program, compare errors with `errors.Is`. The errors of the settings, certificates and the network are in [Errors](server.md#errors).

| Text or error | Go to |
|---|---|
| `document is unreadable`, `ErrUnreadable` | [Damaged documents](#damaged-documents) |
| `the collection is missing, although nobody deleted it`, `ErrCollectionMissing`, `the folder is no longer in its place` | [A collection is missing](#a-collection-is-missing) |
| `no space left on device` | [The drive is full](#the-drive-is-full) |
| `flushing` or `cutting` and a path, `input/output error` | [The drive had an error](#the-drive-had-an-error) |
| Any other `collection is unavailable`, `ErrUnavailable` | [A collection cannot be used](#a-collection-cannot-be-used) |
| `the file has another encryption key`, `ErrWrongKey` | [Wrong key](#wrong-key) |
| `the list of the collections is damaged` or `is missing` | [The list of the collections is damaged or missing](#the-list-of-the-collections-is-damaged-or-missing) |
| `the collection was deleted`, `ErrCollectionDeleted` | [Restore it](server.md#deleting-and-restoring-collections) if that was a mistake |
| `folder is used by another program`, `ErrInUse` | Stop the other program. If the error names a collection, another program uses its folder, or two names lead to the same one |

### A collection cannot be used

The other collections work. Nothing is changed in a collection that cannot be opened. As soon as you have removed the reason, the next use opens it. The database tries it at most once a second, and needs no restart unless the table says so.

| Text | What to do |
|---|---|
| `permission denied` | Give the user of the program the right to read and write the file or folder |
| `… is in the folder, but it was not found when it was opened`, `no such file or directory` | A file is a link that leads nowhere. Bring back what it leads to |
| `too many open files` | Raise [the limit](#open-files), and restart the program |
| `its folder was not created by this database, so it is not used` | If somebody renamed the folder of your own collection, which is reported as missing then, give it its old name back, see [A collection is missing](#a-collection-is-missing). Otherwise, move the folder away, or use another name. Only if the list was written again while the folder was away, see [The list of the collections is damaged or missing](#the-list-of-the-collections-is-damaged-or-missing) |
| `the files belong to a collection with another name` | Somebody exchanged or renamed folders. Stop the program, and give each its old name back. The text says which one it is. Without encryption, nobody notices such an exchange |
| `there are files of 2 collections in the folder` | See below |
| `the file was written by a newer version of the library` | Run the newer version |
| `it has no journal, and nobody knows whether the encryption key is right until another collection … is open` | Solve the problem of the collection that it names |
| `the file is damaged: no journal has a list of the data files` | The journal is damaged or gone. If somebody moved it, put it back under the same name |
| `the file is damaged: write … is missing` | Files are damaged or gone. If somebody moved one, put it back under the same name |
| `a panic interrupted …`, `panic: …` | A mistake in the program. Please report it. Only a restart helps |

If a file that is damaged or gone cannot be brought back, the documents of the collection are lost. [Delete the collection](server.md#deleting-and-restoring-collections), and use another name until this one is free.

**Files of two collections:** the text names the files of each, with the ID of the collection in front:

```
there are files of 2 collections in the folder: 030275b6… has 0000000004.journal; 35988997… has 0000000001.data
```

1. Stop the program.
2. Find the right ID: `tail -c +49 .opendivdb-collections-1` in the folder of the database shows it as `ID` after the name of the collection. Do not change this file.
3. Move the files with the other ID out of the folder of the database, and keep their names.
4. If one of them had taken the place of a file of this collection, put that one back now. For a data file, that [usually does not help any more](#damaged-documents) once the database was opened without it.
5. Start the program.

### A collection is missing

Its folder is gone, is empty, or has no files of a collection, usually because a volume is away or somebody renamed the folder. Nothing is created in its place.

- **Bring the folder back**, for example by connecting the volume, or give it its old name. The next use finds it.
- **If the folder went away while the program ran**, with its volume or because somebody renamed it, it can also be necessary to close and open the database again, or to restart `serve`. The text is then `… It is there again, but the collection takes no changes until the database is opened again`. Reading works before that, and `Collections` shows no problem. Try it with a change.
- **If the collection is lost**, [delete it](server.md#deleting-and-restoring-collections). Until then, it is reported as missing.

If it is the folder of the whole database that is no longer in its place, bring it back and restart the program.

### The drive is full

A change that returned `no space left on device` was not saved. Only if the error is also `ErrUnavailable`, with the text `collection is unavailable`, it [can count or not](durability.md#when-a-change-returned-an-error). Reading goes on. Deleting can fail too, because it is also written.

**Do not restart the program before there is space.** After that, it can be impossible even to read collections that could not be closed completely.

1. Free space on the drive, or enlarge the volume. **Do not delete files of the database.** Deleting documents or collections does not help [quickly](#space-on-the-drive).
2. Try a change in each collection that was written to while the drive was full. If it is saved, nothing else is necessary for this collection. If you cannot try them all, restart the program now that there is space.
3. If the error is `collection is unavailable` with `flushing` or `cutting`, the collection refuses changes until the program is restarted. On macOS, this is common after a full drive. Go on with [the next section](#the-drive-had-an-error).

If the program crashed or was stopped while the drive was full, collections can be unavailable at the next start. When there is space, the next use opens them.

### The drive had an error

If the drive could not flush a change, the collection can still be read, but refuses changes until the database is opened again. Trying again would prove nothing.

1. Look for the reason: the log of the operating system, the health of the drive, and the free space, because some file systems report a full drive only then.
2. Restart the program.
3. Check the latest changes. The one that returned the error [can count or not](durability.md#when-a-change-returned-an-error), and without `FlushWrites`, confirmed ones since the last flush can be lost.

### Damaged documents

The error names the document, for example `room-42/7` for the document `7` in the collection `room-42`, or a part of a collection if nobody knows which documents were in it. **Never delete a file in the folder of a collection**: it has many other documents.

**If single documents are named, save them again.** That repairs them. If nobody has the content, delete the document. Then the collection can be queried again. No restart is needed.

**If a part of a collection is damaged**, that part cannot be repaired. All other documents can still be read one by one, but queries fail for ever. In a Go program with the package, `All` returns the documents, and an error for what is damaged. So stop `serve`, read them with such a program, and write them to a new collection.

**If a data file is gone because somebody moved it, put it back at once, before the database is opened the next time.** Once the database was opened without the file, or somebody needed the file while it was away, putting it back usually does not help any more, and the part stays damaged.

### Wrong key

`Open` returns `ErrWrongKey`, or `serve` ends, if no collection can be opened and at least one has another key. Nothing was changed. Use the right key and the right salt. The error is the same if a database without encryption is opened with a key, or the other way round.

If only one collection has another key and others can be opened, only this one is `ErrUnavailable`. Usually, somebody put the folder of another database in its place. Move that away, and put the right one back. It can also have been created with a wrong key, and then its documents can only be read with that one.

**A wrong key is not noticed if there is nothing to compare it with**: if the database has no collections yet, or all of them are away. What is written then gets the wrong key. So after a change of the settings, look with `Collections` whether everything is there before anybody writes.

### The list of the collections is damaged or missing

A database keeps a list of its collections in the files `.opendivdb-collections-1` and `.opendivdb-collections-2`. If one is damaged, the other one repairs it. If both are damaged, or missing although there are collections, `Open` returns `ErrUnavailable`, and `serve` ends. The documents are not affected. The list can be written again from the folders that are there.

If the error is `permission denied` or `the list of the collections has a format that this version does not know`, the list is not lost. Correct the permissions, or use the newer version.

1. Stop the program that uses the database.
2. **Put everything in its place**, for example connect all volumes. A collection whose folder is missing or empty does not get into the list, and nothing reports it any more. If the error says `nobody can say whether` and a name, that folder cannot be read. Bring it back, or move it away if it is no collection.
3. Write the list: `./opendivdb rebuild-list --config opendivdb.yml`. In a [container](server.md#containers), it needs the volume with the secrets too. In Go, `RebuildList` does the same:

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

4. **Look at the folders that were left out**, although they have files of a collection or cannot be read. A collection that seems to be missing can be one of them, under another name:
   - Another name: give a renamed folder its old name back. If there is a folder with that name already, the other one can be an old copy, so move it away.
   - Another key: move the folder of another database away. If it is your own collection, the key or the salt was the wrong one.
   - Not readable: the name begins with a dot or ends in `.tmp`, like those of operating systems and other programs. It can usually stay.
5. Compare the names in the list with what you expect. Collections that were deleted are in use again if their files are still there. Without encryption, nobody can tell a copied or renamed folder from the original, so it is in the list.
6. If you changed anything in step 4, write the list once more: a list that can be read is never replaced (`ErrListReadable`), so move both of its files away first, and begin again with step 2. The same is necessary if you put a folder back later.
7. Start the program.

If both files are missing, a folder that cannot be read counts as a collection, unless its name is `lost+found`, is not valid UTF-8, begins with a dot or ends in `.tmp`. So if only collections with a dot or `.tmp` are left and none of them can be read, nobody notices that the list is lost.

## Known behaviour

- **Nearly empty data files can stay after many deletions.** Data files are never merged. One is only cleaned when it has at least 4 MB of old content, and more old than current. So up to about 8 MB can stay for each, and their number never goes down. Only writing the documents to a new collection helps.
- **A very fast writer can wait for more than a second.** If changes come faster than new journals can be started, writers have to wait for the next one. In a large collection, that takes longer, because all data files that changed are flushed and checked.
