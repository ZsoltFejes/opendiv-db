# Encryption

A database is encrypted if `Config.EncryptionKey` is set. This page says how that works, what it protects from, and what not. The bytes in the files are described in [storage.md](storage.md).

## Setting it up

```
openssl rand -hex 32
```

This creates a good `EncryptionKey`. It needs at least 26 characters, because whoever has the files can try out short ones as fast as a computer can calculate. The library cannot tell whether a long key is a good one, so do not invent it.

`Salt` is optional and becomes part of the key. It is not read from the configuration file, so that the file alone is not enough to read the documents. A `Salt` without an `EncryptionKey` is an error.

**Without the key and the salt, nobody can read the documents, and nobody can help.** Keep a copy of both in another place than the database.

The key of an existing database cannot be changed. Create a new database with the new key and copy the documents.

## How it works

1. The main key of the database is derived from `EncryptionKey` and `Salt` with HKDF-SHA-256.
2. Each file has a random salt of 32 bytes in its header. Its own key is derived from the main key, this salt, and the ID and the name of the collection, again with HKDF-SHA-256. The ID is random too.
3. Each record in a file is encrypted with AES-256-GCM. The head of a record, which has the ID and the time, and the body with the data are encrypted separately, each with a random nonce of 12 bytes, so that the index of a file can be built without the data.

Each file has its own key because random nonces must not repeat with the same key. With a single key for the whole database, that would become too likely after about 2 billion records. A file never has that many.

AES-GCM also notices every change of a record. Records that are missing at the end of a file are noticed because the list of data files has the length of each. The kind and number of the file, the position and the lengths of the record are authenticated with its head, and the head is authenticated with the body. So a record cannot be changed, moved within its file, copied to another file, or combined with the body of another one. Because all files of a collection have its ID, a single file of another collection is not accepted either.

The name is the exact one of the folder in the database, in UTF-8, or that of the link if it is one. So the files can be read only under the name with which the collection was created, and **the folder of an encrypted collection cannot be renamed**. To give a collection another name, copy its documents into a new one. The backup uses the same names, so its folders fit into the main copy if both have the same `EncryptionKey` and `Salt`.

The header of each file has two values that are derived from the same main key, but for other purposes. The first shows whether the key is right, and `Open` returns `ErrWrongKey` because of it. The second shows whether the name is right, so that nobody takes a renamed folder for a wrong key. They say nothing about the key itself. The header also has a checksum, so that a damaged header is not mistaken for a wrong key.

These are the inputs of HKDF-SHA-256:

| Result | Secret | Salt | Info | Bytes |
|---|---|---|---|---|
| Main key | `EncryptionKey` | `Salt` | `opendiv-db 4 database` | 32 |
| Key of a file | Main key | Salt of the file, ID of the collection, name of the collection | `opendiv-db 4 file` | 32 |
| Value for the key | Main key | Salt of the file, ID of the collection | `opendiv-db 4 check` | 8 |
| Value for the name | Main key | Salt of the file, ID of the collection, name of the collection | `opendiv-db 4 name` | 8 |

## What it protects from

- **Somebody reads the files**, for example on a stolen drive, a copy of a volume or a backup. IDs, times and data are encrypted.
- **Somebody changes the files.** Changed records are damage to the library: it returns `ErrUnreadable` and never the changed content.
- **Somebody puts a file without encryption into the database.** It is refused.
- **Somebody exchanges the folders of two collections**, or puts a copy of one in the place of another. A collection with the files of another one is `ErrUnavailable`, and the error names the other one if the list of the collections has it. Everything can be read again when the right folders are back in their places. Without encryption, nobody notices: the documents are read under the other name, and a live backup follows that. So if the collection decides what somebody may do, use encryption or protect the folder from being changed.

## What it does not protect from

- **Names of collections** are names of folders, so everybody can read them.
- **Changing the list of the collections.** The key does not protect it. Whoever can write to the folder of the database can remove a collection from the list, or mark it as deleted. In the second case, its files are removed when the time for restoring is over.
- **Sizes and times.** The files show about how many documents there are, how long each one is, and when something was written.
- **An older state.** Whoever can write to the folder can replace a whole collection by an older copy of it. The library cannot tell that from restoring a backup. A live backup notices it if the whole database was replaced.
- **Deleting files.** That is noticed as damage or as a missing collection, but the documents are gone.
- **The running program.** The key and documents are in its memory, and also in the swap space of the system if that is not encrypted.
- **Old content on the drive.** A deleted document stays in its file, encrypted, until the file is cleaned, and afterwards wherever the drive keeps old blocks. The key is needed to read it.

The live backup encrypts its connection with a key of its own, which has nothing to do with this one. See [replication.md](replication.md).
