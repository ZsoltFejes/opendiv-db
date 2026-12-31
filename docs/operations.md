# Running the database

This page is for whoever runs a database, in an own Go program or with the program `opendivdb`. It says what the database needs, what to watch, and what to do when something went wrong. How to set up the program is described in [opendiv-db as a server](server.md), and what is kept after a crash or damage in [What survives what](durability.md).

- [What it needs](#what-it-needs)
- [Containers](#containers)
- [Kubernetes](#kubernetes)
- [What to watch](#what-to-watch)
- [The log](#the-log)
- [When something went wrong](#when-something-went-wrong)
- [Errors of the program](#errors-of-the-program)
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
- Data files that were replaced stay until the next journal is finished. If nobody writes any more, that is usually when the database is closed. Sometimes they stay until there are new changes.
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

## Containers

The repository has a `Dockerfile`. No image is published, so build it in the folder `opendiv-db`:

```sh
docker build -f cmd/opendivdb/Dockerfile --build-arg VERSION=1.0.0 -t opendivdb .
```

The image has only the program and the licenses of what it contains (`/LICENSES.txt`), no shell. It runs as user 1000 and keeps everything in `/data`.

In an empty folder, create the secrets and a folder for the settings:

```sh
mkdir secrets settings
(umask 077; for name in password encryption_key salt; do openssl rand -hex 32 > secrets/$name; done)
```

Only the owner can read the secrets then, but the program runs as user 1000. **On Linux**, make that user the owner:

```sh
sudo chown 1000:1000 secrets/*
```

If you are another user yourself, give your programs their own copy of `secrets/password`. **With Docker Desktop**, leave `chown` out: containers can read what you can read.

Save this as `settings/opendivdb.yml`:

```yaml
address: ":7500"
password_file: "/run/secrets/password"
self_signed_folder: "/data/certificate"
server_names: ["db.example"]
database:
  path: "/data/database"
  encryption_key_file: "/run/secrets/encryption_key"
  salt_file: "/run/secrets/salt"
  flush_writes: true
```

Start it:

```sh
docker network create opendivdb
docker run --detach --name opendivdb --stop-timeout 15 \
  --network opendivdb --network-alias db.example --publish 127.0.0.1:7500:7500 \
  --read-only --cap-drop ALL --security-opt no-new-privileges \
  --volume opendivdb:/data --volume "$PWD/settings:/etc/opendivdb:ro" --volume "$PWD/secrets:/run/secrets:ro" \
  opendivdb serve --config /etc/opendivdb/opendivdb.yml
```

Copy the certificate to this folder for the clients, and look at the log:

```sh
docker cp opendivdb:/data/certificate/server.crt server.crt
docker logs opendivdb
```

Clients on this computer can connect to `localhost:7500` now, with `server.crt` as `CAFile`. To let others connect, use `--publish 7500:7500`, and put the name that they use into `server_names` before the first start. On Linux, ports that Docker publishes usually bypass a firewall on the same computer, such as `ufw`. So check from another computer who can reach them, or publish them only on an address of your private network, such as `--publish 10.0.0.5:7500:7500`.

To remove everything of this example, **with all documents**:

```sh
docker rm --force opendivdb
docker volume rm opendivdb
docker network rm opendivdb
```

What to look out for:

- **`collections`, `delete-collection` and `restore-collection` run in the same container**, for example `docker exec opendivdb /opendivdb collections --config /etc/opendivdb/opendivdb.yml`.
- **`rebuild-list` needs a container of its own**, after `docker stop opendivdb`:

  ```sh
  docker run --rm --volume opendivdb:/data --volume "$PWD/settings:/etc/opendivdb:ro" --volume "$PWD/secrets:/run/secrets:ro" \
    opendivdb rebuild-list --config /etc/opendivdb/opendivdb.yml
  ```

- **Always use `--stop-timeout 15`**, or `stop_grace_period: 15s` in Compose. `serve` needs up to 9 seconds to stop, and longer only while it still opens the database after a crash. If it is killed then, nothing is lost, and the next start begins with that again. Docker usually waits for 10, but Docker Desktop kills a container after 3. Then the last line of the log is `stopping`, the exit code is 137, and the next start can take longer.
- **Always give the volume a name.** Without `--volume NAME:/data`, Docker creates a volume with a random name. The next container does not find it and starts with an empty database, and `--rm` or `docker rm -v` deletes it together with the documents. While the container exists, this shows the name: `docker inspect --format '{{range .Mounts}}{{.Name}} {{end}}' CONTAINER`
- **Only one container may use a volume**, see `database.path` under [Settings](server.md#settings).
- **`address` must be `":7500"`.** With `"localhost:7500"`, nobody outside the container can connect. Limit it with `--publish 127.0.0.1:7500:7500` instead.
- **Publish a fixed port.** One that Docker chooses can be another one after each start.
- **The user 1000 needs access.** If you mount a folder at `/data` instead of a volume, it must belong to that user too. A volume that another program used before can belong to root; the error is `permission denied` then.
- **`self_signed_folder` must be on the volume**, but outside of `database.path`. Otherwise, each new container has another certificate, and no client trusts it. To delete a certificate, use a container with a shell: `docker run --rm --volume opendivdb:/data ubuntu:24.04 rm /data/certificate/server.crt /data/certificate/server.key`

## Kubernetes

The repository has neither a manifest nor a test for Kubernetes. This list says what to set and why. The settings file and the options of the program are those of [Containers](#containers).

- **A StatefulSet with `replicas: 1`, and a volume with the access mode `ReadWriteOncePod`.** Kubernetes then gives the volume to only one pod in the whole cluster. It needs a storage driver (CSI) that supports this. More replicas are never right: with a volume for each, they are separate databases.
- **If the pod never became ready and you correct the StatefulSet**, delete the pod too, for example `kubectl delete pod opendivdb-0`. Otherwise, Kubernetes goes on waiting for the old one.
- **If the node fails, Kubernetes usually starts no other pod by itself**, because the old one could still run. First make sure that the node is switched off. Then remove it from the cluster with `kubectl delete node NAME`. Never remove the pod by force while its node may still run: Kubernetes can give the volume to another node after some minutes, although the old program still writes.
- **A Deployment** needs one replica, the strategy `Recreate`, and the same volume with `ReadWriteOncePod`. Kubernetes waits for the end of the old pod only in an update. If somebody deletes the pod or its node fails, it creates another one while the old one can still run, and only the volume keeps that one waiting. Without `ReadWriteOncePod`, two pods can run at the same time. On the same node, the database refuses the second one, which ends with `the folder in database.path is used by another program` until the first one is gone. On two nodes, the lock of the database may not work, and both can write to the same files if the storage allows that.
- **Block storage, and no network file system**, see [System and drive](#system-and-drive).
- **The user 1000:** `runAsUser: 1000`, `runAsGroup: 1000` and `runAsNonRoot: true`. A new volume usually belongs to root, and the error is `permission denied` then. `fsGroup: 1000` gives the program access. Set `fsGroupChangePolicy: OnRootMismatch` too. Otherwise, Kubernetes changes the permissions of all files at each start, and the log warns that others can read the key of the certificate.
- **`readOnlyRootFilesystem: true`** is possible, because the program writes only to the volume. It needs no capabilities either (`drop: ["ALL"]`).
- **Secrets are readable for everybody in the container by default**, so the log warns with `other users of this computer can read …`. Nobody else is in the container, so that is only a hint there. With `defaultMode: 0440` and `fsGroup: 1000`, only the group of the program can read them, but the warning stays. If the secrets come from [variables](server.md#secrets) instead of files, there is none.
- **The certificate:** `self_signed_folder` must be on the volume, but outside of `database.path`. Write the name of the Service that clients use into `server_names` before the first start, for example `opendivdb.default.svc.cluster.local`. `kubectl cp` does not work, because the image has no `tar`. This gets `server.crt` for the clients, while `kubectl port-forward pod/opendivdb-0 7500:7500` runs in another terminal:

  ```sh
  openssl s_client -connect localhost:7500 </dev/null | openssl x509 > server.crt
  ```

  Or put [your own certificate](server.md#certificates) into a Secret.
- **A startup probe with `tcpSocket` on the port 7500 and a lot of time**, for example `periodSeconds: 10` and `failureThreshold: 60` for 10 minutes. The port opens only after the database has recovered from a crash. If Kubernetes ends the program before that, the next start begins from the beginning.
- **A readiness probe with `tcpSocket`** on the same port. Do not use an HTTP probe: every request needs the password, so it fails, and the log counts each attempt as a connection that ended before or as a request without the right password. `opendivdb collections` is no probe either, because its exit code is 0 also if a collection cannot be used.
- **`terminationGracePeriodSeconds`** is 30 by default, which is enough. Do not set less than 10.
- **The limit for memory** must have room for queries and for the start after a crash, see [Memory](#memory).

## What to watch

| In a Go program | With `opendivdb` | What it shows |
|---|---|---|
| `Collections` | `opendivdb collections` | Each collection, and why it cannot be used. Ask regularly: the log only has what was wrong at the start |
| `UnlistedFolders` | [The log](#the-log) at the start | Folders that are not used because the database did not create them |
| `Config.CollectionChanged` | The log | A collection was deleted, restored or removed, or its files could not be removed |
| The errors of all methods | The log, at most once a minute for each kind, and the errors at the clients | Everything else |

In errors of the operating system, such as `permission denied`, the log leaves out which file it is. `opendivdb collections` shows it.

**Nobody is told of these**, so do not take silence for health:

- **A damaged or missing data file**, until somebody reads its documents. The database starts without an error, and `Collections` shows nothing. To find out, query each collection.
- **A flush that failed in the background**, until the next change of the collection or `Close`.
- **A collection that refuses changes** after an error of the drive, until somebody changes something. `Collections` shows no problem, because it can still be read.
- **Splitting, cleaning or a new journal that failed**, for example because the drive is full. It is tried again at least once a minute. Watch the free space of the drive.

## The log

The log goes to standard error. It never contains secrets or the content of documents, but names of collections and documents. If the program cannot start, the error follows after all lines of the log and starts with `opendivdb:`, see [Errors of the program](#errors-of-the-program). Later, the error is in the log.

Look at every line with `ERROR` at once, and at those with `WARN` soon. What the log does not say is under [What to watch](#what-to-watch).

Lines of `serve`:

| `level` | `msg` | Meaning |
|---|---|---|
| INFO | `starting the database` | With the `version` |
| WARN | `other users of this computer can read the password, …` | Use `chmod 600` for the file that the line names, unless it is on purpose, for example in [Kubernetes](#kubernetes). The same line exists for the other secrets and the key of the certificate |
| WARN | `the certificate expired on 2026-01-15, so clients refuse it` | Renew it, see [Certificates](server.md#certificates) |
| INFO | `clients need this file to trust the server, as their CA file` | Where the self-signed certificate is |
| WARN or ERROR | `a collection cannot be used` | The `reason` says why, see [A collection cannot be used](#a-collection-cannot-be-used). All others work. Only written at the start. With `ERROR`, [the collection is missing](#a-collection-is-missing): its folder is gone or empty, although nobody deleted the collection. Bring the folder back, for example by connecting its volume. If it is lost, [delete the collection](server.md#deleting-and-restoring-collections) |
| WARN | `a folder is not in the list of the collections, so it is not used` | Only the database creates collections, and the `folder` is usually from somebody else, for example a copy. Move it away. An empty one can be left from a creation that failed, and does no harm. If somebody renamed the folder of your own collection, give it its old name back. If the list was written again while the folder was away, see [The list of the collections is damaged or missing](#the-list-of-the-collections-is-damaged-or-missing) |
| INFO | `clients can connect` | Everything is ready |
| INFO | `a collection was deleted`, `a deleted collection was restored`, `a deleted collection was removed for ever` | With the `collection`. After the last one, nothing can bring it back |
| WARN | `the files of a deleted collection could not be removed. The database goes on trying` | Solve the `reason`. Until then, nobody can use the name |
| WARN | `refused requests without the right password` | With their `count` and the `latest_address`. Like the next four, at most one line a minute for each kind |
| WARN | `connections ended before they sent the password` | Clients that refused the certificate, or strangers |
| WARN | `closed connections that did not send the password in time` | Strangers, or a very slow network. The limit is 10 seconds |
| WARN | `closed connections because there were too many` | See `max_connections` |
| ERROR | `could not answer requests because of errors on this side` | `code` and `cause` say why, for example `unreadable` for a damaged file, or `no space left on device`. The line does not name the collection. The error at the client does, and also names the document if there is one |
| INFO or ERROR | `stopping` | With the `reason`. With `ERROR`, it is not a signal but an error of the server |
| WARN | `cut off requests that took too long to stop` | They did not end within 5 seconds |
| ERROR | `a request ended with a panic, which is a mistake in the program` | Please report it with the whole line |
| WARN | `closing the database takes too long, so the program ends before that is done. …` | Nothing that was confirmed is lost. The next start can take longer |
| ERROR | `closing the database failed. Some of the latest changes may not be on the drive` | The `reason` says what is wrong with the drive. The exit code is 1 |
| ERROR | `something else failed while the program stopped` | The `reason` says what, in addition to the error with which the program ended |

To check from outside whether the server runs, open a connection to the port and close it. That leaves nothing in the log.

## When something went wrong

**Never delete, change or rename a file of the database, and never put one from another folder into it.** A file under a wrong name can be deleted, or be taken for damaged. The only exceptions are the ones on this page. "Move a folder away" means to give it another name on the same drive, outside of the folder of the database.

In a Go program, compare errors with `errors.Is`. The errors of the settings and certificates are in [Errors of the program](#errors-of-the-program), and those of the network in [Errors of the SDK](server.md#errors-of-the-sdk).

| Text or error | Go to |
|---|---|
| `document is unreadable`, `ErrUnreadable` | [Damaged documents](#damaged-documents) |
| `the collection is missing, although nobody deleted it`, `ErrCollectionMissing`, `the folder is no longer in its place`, `the folder of the database is no longer in its place` | [A collection is missing](#a-collection-is-missing) |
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
3. Write the list: `./opendivdb rebuild-list --config opendivdb.yml`. [Containers](#containers) has the command for Docker. In Go, `RebuildList` does the same:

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

## Errors of the program

If something is wrong at the start, the last line begins with `opendivdb:`, and the exit code is 1. If the command itself is wrong, that is the first line, and an explanation of the commands follows. Errors name the setting and do not show its value, because that could be a secret in the wrong place. Only addresses that have the right form are shown, and where the settings file is.

| Text | What to do |
|---|---|
| `unknown key "adress"` | Correct the name of the setting in the line that the error shows |
| `unknown key. A key such as database.path must be written as "path" below "database:"` | Write it like in the example under [Settings](server.md#settings) |
| `this is not valid YAML at or after line 14` | Often a tab instead of spaces, or missing quotes |
| `the password is missing`, `the encryption key is missing` | Set the file or the variable that the error names |
| `the password comes from both password_file and the variable OPENDIVDB_PASSWORD, and only one is allowed` | Remove one of them. The same can happen with the other secrets |
| `the file named in password_file is empty`, `the variable OPENDIVDB_PASSWORD is empty` | Write the secret into it. The same can happen with the other secrets |
| `the password has 5 characters and needs at least 16`, `the encryption key from … has 5 characters and needs at least 26` | Create one with `openssl rand -hex 32` |
| `the password has 1100 bytes and must not have more than 1024` | Use a shorter one |
| `there is a salt (…) without an encryption key (…)` | Set the encryption key too. If the database is not encrypted, remove the salt |
| `address is missing`, `database.path (path below "database:") is missing` | Add the setting |
| `reading the file named in password_file, where a relative path starts at the folder of the settings: no such file or directory` | Correct the path. With `permission denied`, the user who runs the program may not read the file |
| `database.encrypted is false, but there is an encryption key` | Remove the line `encrypted: false`, or the key if the database is not encrypted |
| `the encryption key from …, or the salt from …, is not the one of the database in database.path` | Nothing was changed. Bring the right one back. `rebuild-list` also names a collection. If that comes from another database, move its folder away instead |
| `the folder in database.path is used by another program` | Maybe a second `serve`. Stop it first |
| `there is no certificate` | Set `self_signed_folder`, or `certificate` and `certificate_key` |
| `only one of certificate and certificate_key is set` | Set both |
| `self_signed_folder is in the folder of the database` | Choose a folder outside of `database.path` |
| `it expired on 2026-01-15` | The self-signed certificate is too old. Delete `server.crt` and `server.key`, start again, and give the other `server.crt` to all clients |
| `it is not valid for name 1 in server_names` | You added a name. Delete `server.crt` and `server.key`, start again, and give the other `server.crt` to all clients |
| `server.key is missing and server.crt is there` | Bring the file back, or delete the other one and give the clients the certificate that is created then |
| `the files named in certificate and certificate_key cannot be used` | They do not belong together, or the certificate of the server is not the first one in its file |
| `the key in the file named in certificate_key has a passphrase` | Use the command in the error to write a copy without one |
| `address: listen tcp :7500: bind: address already in use` | Another program has the port, maybe a second `serve` |
| `the folder in database.path cannot be used`, with `permission denied` at the end | The user who runs the program needs to read and write there |
| `certificate in self_signed_folder: …`, with `permission denied` at the end | The user who runs the program needs to read and write in that folder, and to read `server.crt` and `server.key` in it. If the folder does not exist yet, the user needs to write in the one above it. Do not delete the certificate because of this, even if the error suggests it |
| `database.path leads through a link that cannot be followed` | Usually, a volume is away. Connect it, or correct the link |
| `the list of the collections is damaged` or `is missing` | See [The list of the collections is damaged or missing](#the-list-of-the-collections-is-damaged-or-missing) |
| `the list of the collections has a format that this version does not know` | A newer version wrote it. Use that one, and do not write the list again |
| `the folder in database.path was not changed`, with `the list of the collections can be read, so there is nothing to rebuild` | `rebuild-list` is not needed. The error says what to do if you have to run it again, for example after a wrong key |

`collections`, `delete-collection` and `restore-collection` have these errors too:

| Text | What to do |
|---|---|
| `the database does not run with these settings` | Start `serve` with the same file |
| `the password from … is not the one of the server` | The password was changed, and `serve` was not started again since |
| `The certificate must be valid for the name in address, or for localhost if there is none` | Your certificate is only for another name. Use a certificate that also has this one, or the functions of the SDK |
| `there is no collection "room-7"` | The name is wrong, or the collection was removed already. When restoring, the text goes on with `, or it cannot be restored any more` |
| `"opendivdb collections" shows whether it was done` | The text before it says what went wrong. The change may have been made nevertheless |

## Known behaviour

- **Nearly empty data files can stay after many deletions.** Data files are never merged. One is only cleaned when it has at least 4 MB of old content, and more old than current. So up to about 8 MB can stay for each, and their number never goes down. Only writing the documents to a new collection helps.
- **A very fast writer can wait for more than a second.** If changes come faster than new journals can be started, writers have to wait for the next one. In a large collection, that takes longer, because all data files that changed are flushed and checked.
