# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Standards (mandatory)

Every change to this project follows the SOLID principles and the Go standards (Effective Go and Go Code Review Comments).

- **One responsibility per type and package.** If describing it needs "and", split it.
- **Depend on small interfaces, defined by the package that uses them.** Add one only when there is a second real implementation.
- **Extend by adding an implementation**, not by adding cases to existing code. Implementations are interchangeable without the caller knowing which it has.
- **Go naming:** `MixedCaps`, no underscores; descriptive names; every exported name has a comment that starts with it.
- **Errors** are returned and wrapped with `%w`. The library never panics, prints or exits.
- **Every goroutine has an owner that ends it.**
- **Before a change is finished:** `gofmt -l .` prints nothing, and `go vet ./...`, `go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 -checks all ./...` and `go test -race ./...` pass.

## What this is

A Go library (package `opendivdb`, module `github.com/ZsoltFejes/opendiv-db/v4`) for Linux and macOS that stores JSON documents on disk: a collection is a folder with data files that have many documents each, and a journal, optionally encrypted. The package `server` offers a database to other programs, the package `client` is their SDK, and `cmd/opendivdb` is a program that does all of it with a settings file. `README.md` describes the public API and its behaviour, `docs/server.md` the program and the SDK, `docs/operations.md` what the database needs, containers, the log and what to do when something went wrong, `docs/architecture.md` the parts and the reasons for them, `docs/storage.md` the files byte by byte, `docs/durability.md` what survives a crash, a power failure and damage, and `docs/encryption.md` the keys.

Linux and macOS only. Collections of versions 1 to 3 cannot be used: they are `ErrUnavailable`.

## Commands

```
go test ./...                                                   # needs no configuration, uses temporary folders
go test -race -run '^TestWhere$' .                              # single test
go test -run '^$' -bench . -benchmem                            # all benchmarks
go test -run '^$' -bench '^BenchmarkWriteSerial$/^encrypted$' -benchmem
go run golang.org/x/vuln/cmd/govulncheck@latest ./...           # known vulnerabilities
go test -tags docker -count 1 -v ./test/standalone              # the program in its image, about 25 s; the first time with -timeout 30m
go test ./client -run TestRandomChangesArrive -seeds 200        # more random changes and interruptions of subscriptions
cmd/opendivdb/build.sh 1.2.3 FOLDER                             # the program for all systems, with licenses and checksums; from a clean checkout
docker build -f cmd/opendivdb/Dockerfile --build-arg VERSION=1.2.3 -t opendivdb .
```

Some tests need a disk that tells letter case apart next to one that does not. On a Mac:

```
hdiutil create -size 200m -fs "Case-sensitive APFS" -volname case .tmp/case.dmg
hdiutil attach .tmp/case.dmg -mountpoint .tmp/test-disk
OPENDIVDB_TEST_DISK="$PWD/.tmp/test-disk" go test ./...
```

Run staticcheck with `go run` and the version given above. An installed binary built with an older Go version fails on this module. After a change in `test/`, run `go vet` and staticcheck with `-tags docker` too, because they skip those files otherwise.

## Architecture

Dependencies point one way: `cmd/opendivdb` → `server` and `client` → the public API → `internal/folder` → `internal/shelf` → `internal/datafile` and `internal/journal` → `internal/record` and `internal/disk`. `server` and `client` do not know each other; both use the public API and `internal/protocol`. `Open` in `database.go` chooses the keys and puts the parts together. `docs/architecture.md` has the way of a write, a read and a query.

- **`deletion.go`** deletes and restores collections and decides when their files go.
- **`repository.go`** gives access to the documents until the database is closed, and sends change notices. `lifetime.go` is what `Close` waits for, `background.go` the two goroutines that flush journals (each flush in one of its own) and maintain data files, and `damage.go` turns errors of the storage into those of the API.
- **`query.go`** runs a query with a `matcher`: `everything` or `filter` (`filter.go`). `Collection.Documents` and `Collection.Subscribe` are queries that match everything. A new kind of condition is a new `matcher`. `order.go` sorts what matched and applies `After` and the limit.
- **`internal/folder`** has the lock of the database and its collections: which exist, similar names, volumes that come and go, removing (`deletion.go`), what happens without a list (`list.go`), and writing a lost one again (`rebuild.go`). **`internal/register`** is the list of the collections, in two files.
- **`internal/shelf`** is one collection, and the only place that decides what is confirmed, what recovery does, and which file takes the place of another. It has no goroutine: it calls `NeedsFlush` and `NeedsWork`, and the owner calls `Flush` and `Maintain`. It works with bytes, IDs and times.
- **`internal/datafile`** and **`internal/journal`** are single files. **`internal/record`** has their format, and defines the interfaces `Keys` and `Cipher`, which `internal/encryption` implements (`Keys` and `Plain`).
- **`internal/disk`** has every operation on files. `internal/disk/simulated` can lose power, fail in any operation, run full, and stop a program after any operation.
- **`internal/names`** has the key by which similar names are recognised, and **`internal/part`** which hashes belong to a data file.

### `server`, `client` and `internal/protocol`

JSON over HTTPS. Only our SDK uses it, so it is not documented as stable. `internal/protocol` has everything that both sides must agree on: messages, codes of errors, values of filters with their type, the version of a document, and the difference between two results of a query.

- A run of the server is a `session`. `connection.go` limits what strangers can do before they send the password, `exchange.go` answers one request, `subscribe.go` sends results, and `summary.go` puts events that others cause into one line a minute.
- In the client, a `Subscription` has one goroutine that reads all the time and connects again. Everything else runs in the goroutine of the caller.

### `cmd/opendivdb`

The only part that prints, exits, or knows about settings, signals and environment variables. `settings.go` reads the file, `options.go` checks what a command needs, and `serve.go` and `rebuildlist.go` are the commands. `closing.go` closes the database within the time that is left when the program stops. `collections.go` has the three commands that ask a running server, and `deletionlog.go` the lines about deleted collections.

## Rules that are easy to break

- **Locks** are always taken in this order. In `internal/folder`: `creating`, `collection.opening`, the lock of the list (`internal/register`), `mutex`. In `internal/shelf`: `structure`, `member.gate`, `flushing`, `writing`. `Budget.update` can write to other files, so never call it with `writing` or `flushing` held.
- **The numbers of writes have no gaps**, and each record says in `Proven` which write was known to be on the drive. Recovery relies on both to tell damage from what a crash takes away. A number may only be used again when the old record is gone from every file, and that is on the drive.
- **Never show an older version** when a newer one can be missing. If in doubt, the documents are unreadable, which is an error and no loss.
- **A file that a journal names must be on the drive before the journal**, with its name in the folder. An old file goes only after everything that needs it is on the drive somewhere else, also if a removed journal comes back after a power failure.
- **After a flush that failed, nothing is flushed again.** An operating system can forget what it could not write and then report success. The collection refuses changes until it is opened again (`Shelf.fail`).
- **Data files are never changed except at their end.** If more than the content of single documents is damaged, a file gets a follower that takes all new writes, and the damaged file stays.
- **Change notices** are sent in the order of the writes, while the lock of the journal is held, so a callback must not use the collection. A notice only sets a flag (a channel with room for one value). `Subscription.Next` runs the query itself and compares the result with the previous one.
- **Similar names** can be the same folder, depending on the disk: names that differ only in letter case or in how Unicode builds the letters. Collections are found by their exact name. Before one is created, `names.Key` (`internal/names`) finds similar ones, which is an `OccupiedError`. IDs of documents are compared byte by byte and never become names of files.
- **The exact name of a collection is a part of the key of its files** (`Keys.ForCollection`), never `names.Key`, because an update of the Unicode tables could change that and make files unreadable. The header shows separately whether the key and the name are right. A file with another name is `shelf.ErrOtherName` and never `ErrWrongKey`, or a renamed folder would look like a wrong key for the whole database.
- **An empty folder is no collection**, because it can be the place of a volume that is not mounted. A folder with files that cannot be used is reported as `ErrUnavailable` and never replaced by a new collection. If the list says that the collection is in use, a folder that is gone or empty is `ErrMissing`, and nothing creates the collection there again.
- **Only what is in the list is used.** A folder with files that is not in it, or that has files of a collection although the list says `gone`, is `errUnlisted` (`openShelf`). An empty one can get a new collection, but only through `create`. Only `create` and `RebuildList` add a name to the list. Such a folder says nothing about the key (`canHaveFiles`). `Folder.Unlisted` names it for the owner.
- **A collection is in the list before its first file**, with `Entry.IsNew`. Before anybody can write to it, the list has it without `IsNew`, and that is on the drive. So whether a collection must be there is `Entry.IsExpected`, and never only the state `live`.
- **A missing list of the collections is a lost one**, because every new database gets an empty list when it is opened, before it can have a collection. If there are collections and no list, `OpenCollections` returns `ErrListMissing`. A folder that cannot be read is an error too, because it can be a collection on a volume that is away, except if its name looks like that of another program (`mayBelongToOthers`). Only `RebuildList` replaces a lost list by what the folders show. If opening did, deleted collections would be in use again, and nobody would hear of missing ones.
- **Collection names are unique** (`docs/adr/0001-collection-names-are-unique.md`). Add no mechanism that works around that.
- **There is one database** (`docs/adr/0002-one-database.md`). Never design, build or review for several ones, and do not suggest it.
- **Only `shelf.Remove` removes the files of a collection.** The list says `removing` before the first file goes, and `gone` before the lock file does. The ID in the folder must be the one in the list.
- **`Config.CollectionChanged` is called with the collection locked**, so it must not use the database.
- **The order of `knownErrors`** (`internal/protocol/problem.go`) matters: the first that matches decides the code, and an error can be several of them.
- **A changed message or meaning** needs a new version in the paths of `internal/protocol`, because server and client are not updated at the same time. The comment there says which additions keep the version.
- **`OrderBy` and `Where` must agree on which documents have a field.** `fieldOf` (`order.go`) finds it in the same way as `filter.matches`.
- **The version of a document** (`protocol.VersionOf`) is a hash of its bytes, so everything on the way must keep them as they are. That is why the messages have their own encoder: `encoding/json` can write `<` or a raw message in another way.
- **The server decodes strictly and the client does not.** An older server must refuse a query that it does not understand instead of answering another one, but an older client can ignore what is added to an answer.
- **The client closes idle connections before the server does**: `longestIdle` is 90 seconds in `client` and 2 minutes in `server`. Otherwise, a change could be sent on a connection that the server is just closing, and nobody knows whether it was saved. `requestsPerConnection` in `server` must not be below 100, because Go's client sends that many before it knows the limit.
- **The client never repeats a change**, because the server can have saved it. A subscription tries again after everything except what trying cannot change (`staysRefused`).
- **What a stranger can make the server do has a limit**, in memory and time (`connection.go`, the constants in `server.go`). `net/http` alone has gaps, for example it keeps closed HTTP/2 connections until its `IdleTimeout`, so that is not set.
- **A query of the server runs in `session.calculate`**, because each needs memory for its whole collection. Nothing in it may wait for a client or a change, or it blocks the places of all others. A single query is a subscription for its first result, because only `Subscription.Next` ends when nobody waits for the answer any more. Later results of a subscription are not limited, because `Subscription.Next` waits and calculates in one step.
- **`serve` stops in a fixed order** (`service.serve`): first the server for clients, and the database last. All of it must end within 9 seconds, because whoever stops the program has to give it 10. Docker does by default, but Docker Desktop kills after 3, so the documentation asks for a longer time.
- **No secret in an error or a log**, also not one that somebody wrote in the wrong place. Errors about settings show keys and lines but no values, errors of files go through `withoutPath`, and secrets in options are functions (`hidden`), because `fmt` prints everything else.
- **A certificate that exists is never changed**, because the clients trust exactly that one.
- **The program creates files that only its user can read** (`keepFilesPrivate`), because a database may be without encryption. What others may read, such as the certificate and its folder, needs an explicit `Chmod`.
- **`cmd/opendivdb/Dockerfile.dockerignore` lets only `go.mod`, `go.sum`, `*.go` and `LICENSES.txt` through**, so that no key or database gets into the image. A file for `go:embed` must be added there.
- **`cmd/opendivdb/LICENSES.txt` has the unchanged licenses of everything in the program.** After a module was added or updated, or a newer Go has other texts, `TestLicences` says which text is wrong. It does not find new files of Go or of a module that have a notice of their own only in their source, so look for those after such an update, and add those of Go to `goNotices`.
- **Numbers in filters** (`number.go`): integers are compared exactly, because `float64` confuses large ones. Floats are compared as `float64`, because the file holds their shortest text and not their exact value.

## File format

`docs/storage.md` has the format byte by byte. Each file has its version. A newer data file or journal is `record.ErrNewerVersion`, and a newer list `register.ErrNewerVersion`: the file is left alone, because it is not damaged. The messages between server and client have a type of their own, `protocol.Document`.

`testdata/` is for databases in the formats of version 4 and later, which prove that existing files stay readable. There is none yet. Never regenerate or edit one. If the format changes, add a new one.

## Tests

- The public API is tested from outside, in package `opendivdb_test`; each internal package has its own tests.
- Anything that depends on time, or on nothing happening, runs in a `testing/synctest` bubble instead of sleeping. Time stands still in a bubble until everything waits, so two writes get the same `UpdatedAt` unless the test waits in between.
- `client` and `server` run in one bubble, connected in memory by `internal/testnetwork` with the real encryption. It can cut or slow down connections. Tests of `server` and `client` set its `SendBuffer`, because two sides that say goodbye at the same moment block each other without one.
- `client/same_behaviour_test.go` runs the same tests against the package and the SDK. What both offer is tested there.
- The tests of `cmd/opendivdb` build the program and run it, and search everything that it writes for secrets.
- `TestCrashes`, `TestCrashesWithManyWriters` and `TestDamage` in `internal/shelf` run random operations on the simulated disk. A failure prints its seed: `go test ./internal/shelf -run 'TestDamage$' -seed N`. After a change in `internal/shelf` or below, run each with `-duration 10m -timeout 60m`.
- A new operation of `internal/shelf` belongs into this simulation, and has to be stopped after each single operation of the disk once.
- `internal/testdamage` changes a real database without opening it: it damages files, and `List` changes the list of the collections. A test that puts the folder of a collection into a database lists it, unless the test is about folders that are not in the list.
