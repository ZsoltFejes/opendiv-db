# How data is stored

This page describes the files of a database, byte by byte, and how they change. How the key of a file is made is described in [encryption.md](encryption.md).

## The folder of a database

```
data/
    .opendivdb-database        held by the program that uses the database
    .opendivdb-identity        which database this is, and whether it is a backup
    .opendivdb-collections-1   the list of the collections
    .opendivdb-collections-2   a copy of it
    Orders/                    a collection
    Customers/
```

A collection can also be a link to a folder on another volume. The files that begin with `.opendivdb-` belong to the whole database, so copy them with the collections.

[The list of the collections](#the-list-of-the-collections) and [the identity file](#the-identity-file) are described below. The lock file is empty.

## The folder of a collection

```
Orders/
    .opendivdb-lock          held by the program that uses the collection
    0000000007.data          documents of one part of the collection
    0000000009.data
    0000000010.data
    0000000012.journal       the latest changes, and the list of data files
```

Data files and journals share one sequence of numbers, which can have gaps. New files always get a higher number than all others in the folder. A name has the number with at least 10 digits.

- **Data files** have the documents. Each document belongs to exactly one of them, which depends on the hash of its ID.
- **The journal** has the latest changes once more, and the list of the data files. While a new journal takes the place of an old one, there are two, and after crashes there can be more.
- **The lock file** is empty. It makes sure that only one program uses the collection at a time.
- **Files that end in `.damaged`** are kept in case that they have something that is missing elsewhere. The library never reads them. After a crash, there can be data files that the collection does not need. They are deleted when it is opened, but if one cannot be read completely, or if anything in the collection is damaged, they get this name instead. So does a data file that others took the place of, if it cannot be opened when it should be deleted, or if it turns out to belong to another collection. In a live backup, they are also the damaged files that it has repaired.

Do not copy, change or delete single files of a collection while a program uses it.

## Which data file has a document

The first 8 bytes of the SHA-256 hash of the ID are a number, with the most significant byte first. A data file has a **part** of all these numbers: all those that begin with the same bits. The first data file has all numbers. When a file is split, the next bit decides which half a document belongs to.

| Part | Depth | Prefix | Hashes |
|---|---|---|---|
| Everything | 0 | 0 | `0000…` to `FFFF…` |
| First half | 1 | 0 | `0000…` to `7FFF…` |
| Second half | 1 | 1 | `8000…` to `FFFF…` |
| Second half of the second half | 2 | 3 | `C000…` to `FFFF…` |

The parts never overlap and leave no gap. The journal lists all data files, so a missing one is noticed.

## What happens to the files

**Write.** Every write of a collection has a number, without gaps. Some records that the library writes for itself have numbers from the same sequence. The document is appended to its data file and to the journal. Earlier versions stay where they are. The last record of an ID counts.

**Delete.** A record is appended that says that the document was deleted.

**Flush.** Only the journal has to be on the drive before a write is confirmed with `FlushWrites`. All writers of a collection share these flushes, whichever data files they write to.

**Split.** A data file with more than 5,000 documents, or more than 4 MB of current content, is replaced by two files with one half of its part each. A single large document is not split.

**Clean.** A data file with at least 4 MB of old content, and more old than current content, is replaced by one that has only the last version of each document.

A data file is only looked at after more than 5,000 records or 4 MB were added to it, so it can pass these limits by that much.

Neither changes the old file. The new files are written and flushed, and then one record in the journal puts them in the place of the old one. Reading goes on during that time, and only writes to this one part wait. At the end, all writes wait for one flush of the journal. The old file is deleted together with the journal, because until then it has the second copy of what is in the journal.

**New journal.** A journal has changes of up to a quarter of the size that the data files had when it started, but at least 4 MB and at most 64 MB. Then a new one starts, and all later changes go there. Closing the collection starts a new one too if there were changes. The data files that were changed since the last list are flushed and read once completely, to check them. So with random changes in a large collection, much more is read than written. The operating system can answer this from its memory, so it finds mistakes of programs and not every mistake of the drive. If only the content of some documents is damaged, and the journal has one of them, a new file takes the place of the damaged one, which is deleted like every replaced file. If more is damaged, a new file with what the journal has takes all later writes. The damaged one stays in the folder then, because it can have something that no other file has. After that, the new journal gets the list of data files, and the old journal is deleted. Writers that are faster than this wait when a journal is a quarter over its limit, so the journals do not grow without limit.

A collection can therefore take up more space than its documents: about twice as much if they change often, up to about 8 MB more for each data file, up to about 150 MB for journals, and the replaced data files until the next journal.

## What happens to a deleted collection

Files in a folder that is not in the list, or whose state is `gone`, are not used. The list says for each collection in which state it is:

| State | Meaning |
|---|---|
| `live` | It is in use. If its folder is not there, it is missing. With [`IsNew`](#the-list-of-the-collections), it is still being created |
| `deleted` | Somebody deleted it. All files are still there, and it can be restored |
| `removing` | The time for restoring is over. Some of its files can be there |
| `gone` | Its files are removed. The name is free |

The time for restoring only passes while the database is open. It is written to the list once an hour and when the database is closed, so a crash can make it up to an hour longer.

Before a removal, the state becomes `removing` on the drive. From then on, nobody can restore the collection, and an interrupted removal goes on after the next start. Files are only removed if all of this is true:

- The folder of the database is still the one that was opened.
- The files in the folder have the ID that the list has. If the list has none, only a folder without documents is removed.
- No other program uses the collection, and no other name of the database that is in use or can be restored leads to the same folder.
- The folder is not empty, because then its volume can be away. If there is no folder at all, there is nothing to remove, and the state becomes `gone`.

Only files that the library made are removed, and the folder only if nothing else is in it. When the files are gone, the state becomes `gone`, and the lock file of the collection goes last. If something is in the way, the database tries it again, at first after a second and later once a minute.

**If you put an older list back,** collections that were deleted since then are in use again, and restored ones can be deleted again. Those that were created since then are not in it, so they are not used until the list is [written again](../README.md#rebuilding-the-list-of-the-collections). Look at `DeletedCollections` at once then, because their time goes on.

## Files

All numbers are little-endian unless something else is said. A `uvarint` is a number with 7 bits per byte, the lowest first, where the highest bit says that another byte follows. Checksums are CRC-32C.

### Header

Each file begins with 88 bytes:

| Bytes | Content |
|---|---|
| 0–5 | `ODIVDB` |
| 6 | `D` for a data file, `J` for a journal |
| 7 | Version of the format, `4` |
| 8–15 | Number of the file, the same as in its name |
| 16–47 | Random salt |
| 48–63 | ID of the collection |
| 64 | `1` if the file is encrypted, otherwise `0` |
| 65–67 | Zero |
| 68–75 | A value that shows whether the key is right. Zero if the file is not encrypted |
| 76–83 | A value that shows whether the name of the collection is right. Zero if the file is not encrypted |
| 84–87 | Checksum of bytes 0–83 |

The ID of the collection is random and the same in all its files. So a file that somebody moved here from another collection under the same name is noticed and not read. The collection does not open until that file is gone, and the error names the files of each collection. With another number in its name, it counts as a damaged file of this collection, and a journal is removed then. So never move single files. A copy of a whole folder has the same ID. If the files are encrypted, their key depends on the name of the collection too, so such a copy can be read only under the same name.

In a data file, the first record follows at 88. The salt is also in the list of data files, so the file can be read if its header is damaged.

A journal has the header at 0 and again at 4,096, with zeros in between. Its first record follows at 4,184.

### Records

Records follow each other without gaps, except between the two copies of some records of a journal. Each has three parts:

| Part | Content |
|---|---|
| Frame, 16 bytes | Marker `FF 4F 44 52`, length of the head (4 bytes), length of the body (4), checksum (4) |
| Head | What the record means |
| Body | The data of the document, at most 1 GiB, or JSON in some records of a journal. It can be missing |

The checksum in the frame covers, in this order: `D` or `J`, the number of the file (8 bytes), the position of the record in the file (8), the ID of the collection (16), both lengths, and the head as it is in the file. So a record counts only in the place where it was written.

The head is a sequence of fields in ascending order. Each has its number (1 byte), the length of its content (`uvarint`) and the content. Fields 1 and 2 are always there. The others are left out if they are zero or empty, and field 6 if there is no body.

| Field | Content |
|---|---|
| 1 | Kind of the record, see below |
| 2 | Number of the write, `uvarint` |
| 3 | The last write that was known to be on the drive when this record was written, `uvarint` |
| 4 | ID of the document, UTF-8 |
| 5 | Time of the write: seconds since 1970 (8 bytes, signed) and nanoseconds (4 bytes) |
| 6 | Checksum of `D` or `J`, the number of the file, the position of the record, the ID of the collection, and the body before encryption |

Field 3 is how a crash is told from damage: if a write is missing although a later record says that it was on the drive, something was damaged.

| Kind | Meaning | Where |
|---|---|---|
| 1 | A document. The body is its data | Both |
| 2 | A document was deleted | Both |
| 3 | A document whose data was damaged when its file was replaced. It has no body | Data files |
| 4 | List of all data files | Journal |
| 5 | One data file was replaced by others | Journal |
| 6 | Start of the journal. Repeated later, it says that everything before it is on the drive | Journal |
| 7 | The collection was closed, and everything is on the drive | Journal |

If a file is encrypted, its head and its body are each a random nonce (12 bytes), the encrypted content, and an authentication tag (16 bytes). The head is authenticated with the same bytes that come before it in the checksum of the frame, and the body with these bytes and the encrypted head. The checksum in the frame covers the encrypted head, so damage can be told from a wrong key.

### An example

This is a data file with one document that is not encrypted. Its ID is `apple`, its data `{"Price":3}`, and its time 2026-12-29 08:30:00.0000005 UTC. It is write 2 of the collection, and write 1 was on the drive already.

```
00000000  4f 44 49 56 44 42 44 04  01 00 00 00 00 00 00 00  |ODIVDBD.........|
00000010  61 20 73 61 6c 74 20 69  73 20 72 61 6e 64 6f 6d  |a salt is random|
00000020  20 69 6e 20 61 20 72 65  61 6c 20 66 69 6c 65 2e  | in a real file.|
00000030  61 6e 64 20 73 6f 20 69  73 20 69 74 73 20 49 44  |and so is its ID|
00000040  00 00 00 00 00 00 00 00  00 00 00 00 00 00 00 00  |................|
00000050  00 00 00 00 a4 25 d0 0c  ff 4f 44 52 24 00 00 00  |.....%...ODR$...|
00000060  0b 00 00 00 e0 46 22 2a  01 01 01 02 01 02 03 01  |.....F"*........|
00000070  01 04 05 61 70 70 6c 65  05 0c 88 6f 33 6b 00 00  |...apple...o3k..|
00000080  00 00 f4 01 00 00 06 04  40 63 27 a6 7b 22 50 72  |........@c'.{"Pr|
00000090  69 63 65 22 3a 33 7d                              |ice":3}|
```

| Bytes | Meaning |
|---|---|
| `00`–`57` | Header: data file 1, with a salt and an ID of the collection that would be random in a real file |
| `58`–`67` | Frame: marker, 36 bytes of head, 11 bytes of body, checksum |
| `68`–`6A` | Field 1: a document |
| `6B`–`6D` | Field 2: write 2 |
| `6E`–`70` | Field 3: write 1 is known to be on the drive |
| `71`–`77` | Field 4: the ID, 5 bytes |
| `78`–`85` | Field 5: 1,798,533,000 seconds and 500 nanoseconds |
| `86`–`8B` | Field 6: checksum of the body |
| `8C`–`96` | Body |

### Records of the journal

Records of kind 4, 5 and 6 are there twice, because the whole collection depends on them. There are 4,096 zero bytes between the two, so that one damaged sector cannot hit both. Both have the same number, which is 0 for a start. Their bodies are JSON:

- **List (4):** an array of descriptions of data files.
- **Replaced (5):** `Old`, the number of the replaced file, and `New`, an array of descriptions.
- **Start (6):**
  - `First`: the number of the first write in the journal. All earlier ones were on the drive when it was created.
  - `Files`: the data files at that time. It is missing in a journal that takes the place of another one while the collection is in use. The first list in that journal has them, and until it is there, the old journal is kept.
  - `Damaged`: data files that were found damaged before the journal was written.
  - `Copied`: the last write, except lists, that was copied from older journals after a crash.

A data file is described by:

| Name | Content |
|---|---|
| `Number` | Number of the file |
| `Part` | `Depth` and `Prefix`, see above |
| `Salt` | The salt in its header, in Base64 |
| `Length`, `Records` | How much of the file is known to be on the drive |
| `Last` | A write of the collection. All writes of this part up to it are in the flushed content of the file |
| `Damaged` | The damaged files that this one takes the place of. Older writes can be only in those |

The library refuses names that it does not know, because they come from a newer version.

### The list of the collections

`.opendivdb-collections-1` and `.opendivdb-collections-2` have the same content. For each change, both are written anew under a name that ends in `.new`, flushed, and renamed one after the other. So one of them is complete at any time. If they differ, the one with the higher number counts.

A new database gets an empty list when it is opened, before it can have a collection. So if there are collections and neither file, the list was lost. Then the database does not open until [the list is written again](../README.md#rebuilding-the-list-of-the-collections) from the folders that are there. The same is true if both files are damaged, also without collections. If neither file is there and a folder cannot be read, it can be a collection, for example on a volume that is away. Then the database does not open and the list cannot be written again until the folder is back or was moved away. The README says [which names are an exception](../README.md#rebuilding-the-list-of-the-collections).

| Bytes | Content |
|---|---|
| 0–5 | `ODIVDB` |
| 6 | `L` |
| 7 | Version of the format, `4` |
| 8–15 | Number of the change |
| 16–47 | SHA-256 of all other bytes |
| 48– | JSON: an array with an object for each collection, sorted by name |

| Name | Content |
|---|---|
| `Name`, `State` | The collection, and its state, see [above](#what-happens-to-a-deleted-collection) |
| `IsNew` | `true` if its creation has begun and nobody could write to it yet. A main copy keeps it if the collection is deleted then |
| `DeletedAt` | When it was deleted, by the clock of the main copy |
| `Passed` | How much of the time for restoring has passed, in nanoseconds |
| `ID` | The ID of the collection in hexadecimal, if it is known |
| `FinalDeletedAt` | `DeletedAt` of the last deletion with this name for which the removal of the files began. A new collection with the name keeps it, so that a backup does not take one for the other |
| `Documents` | How many documents it had when it was deleted. It is missing if nobody knows |
| `IsAbsent` | `true` if there were no files when it was deleted |

The list is written twice while a collection is created: with `IsNew` before the collection has its first file, and with its ID and without `IsNew` before the first document is written. If the program ends in between, nothing is lost. If the folder has files of the collection by then, the creation is finished when the collection is opened or created the next time. If it has none, there is no collection until somebody creates it.

The list is not encrypted, and the key does not protect it from being changed. The names of the folders are not encrypted either.

### The identity file

`.opendivdb-identity` has two slots of 40 bytes for the counter of the last of the `Runs`, at 0 and at 4,096. Each has the number (8 bytes, the most significant byte first) and the SHA-256 hash of these 8 bytes. A change overwrites the older slot, so the other one is complete at any time. The higher one counts, and not the counter in `Runs`. At 8,192 follow the SHA-256 hash of the rest in hexadecimal (64 bytes), and the rest in the format of Go's `encoding/gob`: `Version`, which is 1, and `State` with these fields:

| Name | Content |
|---|---|
| `ID` | The random ID of this folder |
| `Role` | `main` or `backup` |
| `Source` | In a backup: the `ID` of its main copy |
| `Runs` | The times for which the main copy was open and sent something to a backup, each with a random ID and a counter. A backup has only the last one that it heard of |
| `Kept` | In a backup: collections in which it keeps documents that the main copy may have lost |
| `Missing` | In a backup: collections that the main copy misses although nobody deleted them |
| `LastContact` | In a backup: when the main copy last answered, at most an hour too early |

[replication.md](replication.md) says what they are for. The file is made when a database first needs it, so one that never had to do with a backup has none.

### Reading a collection

This is how the current state is found if nothing is damaged and no program uses the collection:

1. Read all journals. After a crash, there can be several, and the same record can be in more than one of them. One without a complete header has nothing.
2. Take the data files of the last list, or the `Files` of the start if there is no list. Each later record of kind 5 takes one away and adds others. After a crash, its new files can be in the list already.
3. In each data file, read the records up to `Length`. For each ID, the record with the highest write number counts.
4. Go through the writes in the journals in the order of their numbers, and stop where a number is missing. For each data file, those that belong to its part and have a higher number than its `Last` count too.
