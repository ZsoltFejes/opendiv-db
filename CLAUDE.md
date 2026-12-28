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

A Go library (package `opendivdb`, module `github.com/ZsoltFejes/opendiv-db/v3`; the only `main` is the test program in `test/docker`) that stores JSON documents on disk: a collection is a folder, a document is one file, optionally encrypted. The package `replication` keeps a live backup of a database in a second program. `README.md` describes the public API and its behaviour.

## Commands

```
go test ./...                                                   # needs no configuration, uses temporary folders
go test -race -run '^TestWhere$' .                              # single test
go test -run '^$' -bench . -benchmem                            # all benchmarks
go test -run '^$' -bench '^BenchmarkWriteSerial$/^encrypted$' -benchmem
go run golang.org/x/vuln/cmd/govulncheck@latest ./...           # known vulnerabilities
go test -tags docker -count 1 -v ./test/docker                  # main copy and backup in containers, needs Docker, about 2 minutes
go test ./replication -run TestRandomInterruptions -seeds 200   # more random interruptions of the backup
```

Some tests need a disk that tells letter case apart next to one that does not. On a Mac:

```
hdiutil create -size 200m -fs "Case-sensitive APFS" -volname case .tmp/case.dmg
hdiutil attach .tmp/case.dmg -mountpoint .tmp/test-disk
OPENDIVDB_TEST_DISK="$PWD/.tmp/test-disk" go test ./...
```

Run staticcheck with `go run` and the version given above. An installed binary built with an older Go version fails on this module.

## Architecture

Dependencies point one way: `replication` → the public API → `repository` → `internal/storage` and `internal/cache`. `Open` in `database.go` chooses the cipher and puts the parts together. The internal packages do not know each other or documents.

- **`repository.go`** coordinates files, cache and change notices. Everything that has to stay consistent between them belongs here.
- **`query.go`** runs a query with a `matcher`: `everything` or `filter` (`filter.go`). `Collection.Documents` and `Collection.Subscribe` are queries that match everything. A new kind of condition is a new `matcher`.
- **`internal/storage`** maps names to files and checks the names. It works with bytes and defines the `Cipher` interface.
- **`internal/encryption`** has the two implementations of `Cipher`: `AESGCM` and `None`.
- **`internal/cache`** is a generic least-recently-used cache. It has no goroutine: expired values are dropped when the cache is used.
- **`internal/names`** has the key by which similar names are recognised.
- **`internal/identity`** is the file `.opendivdb-identity`, which says which database a folder belongs to, whether it is a main copy or a backup, how far copying got, and in which collections a backup keeps lost documents.
- **`source.go`, `replica.go`, `stored.go`, `watch.go`** are what the core offers for copying: `Source` for the main copy, `Replica` for the backup, reading past the cache, and what was written or deleted. They know nothing about networks.

The core starts no goroutines, so there is no `Close`.

### `replication`

`Server` (`server.go`, `answers.go`, `changelog.go`, `arrivals.go`) answers questions, and `Backup` (`backup.go`, `follower.go`, `comparison.go`, `status.go`, `client.go`) asks them, one at a time and in one goroutine. The messages are in `protocol.go`.

- A backup follows the numbered changes of a **session**, which is one run of the server. After a new session or too many changes, only a **comparison** finds what it missed.
- `ListenAndServe` ends everything that it started before it returns. `Run` closes its connection, but the goroutines of Go's HTTP client for it can end a moment later.

## Rules that are easy to break

- **Document locks** are a fixed set, shared between documents by a hash of the name. Never take a second one while holding one: both names can share a lock. The file and the cache entry of a document change only while its lock is held.
- **Change notices** are sent after the lock is released. A notice only sets a flag (a channel with room for one value). `Subscription.Next` runs the query itself and compares the result with the previous one.
- **Similar names** can be the same file, depending on the disk: names that differ only in letter case or in how Unicode builds the letters. Everything kept per document or collection is found by `names.Key` (`internal/names`), never by the plain name, and a cached document counts only if its names match exactly.
- **Writes** go to a temporary file in `<collection>/.opendivdb`, which is then renamed into place, so readers never see half a document. With `Config.FlushWrites`, the file is flushed before the rename; the folder is not, so a power failure can undo the last writes but not damage a document. The folder is inside the collection because a collection can be a link to another volume. `Open` removes temporary files older than an hour; younger ones can belong to a program that is still running.
- **Files that may not be documents** (`mayBeOtherFile`: names that start with `.` or end in `.tmp`) are skipped unless they contain a document with that ID. If one is readable, `Open` takes the key as right, but unreadable ones do not make it wrong. Any other file that is not the document its name says is reported as `ErrUnreadable`.
- **The counter in the identity file** recognises a main copy that was restored to an earlier state. The server reads the documents of an answer first and then calls `Source.Advance`; the backup calls `Replica.Follow` before it stores them. In any other order, a restored main copy could go unnoticed.
- **Two things delete documents in a backup, and nothing else.** One is a change with `Change.Deleted`, which only a call of `Delete` sets; a changed document without a file was lost. The other is `comparison.removeMissing`. It asks about each document again, because one that is not in a list may only have been missed, waits until all changes were copied, and then decides for the whole collection whether it is a loss. A collection with a loss is recorded with `Replica.Keep` until nothing is missing in it any more.
- **The server checks the identity file after reading**, so that an empty folder in the place of the database is an error and not a database without documents.
- **`Server.WaitForBackup` must never say too early** that a backup has everything. A number in `changesRequest.After` is not enough for that: during a comparison, a backup already asks for the latest changes although documents are missing. So the server counts it only after a request with `Wait`, which a backup never sends while it compares, and after an answer with `Known` false only once it has begun to compare on the same connection. What a backup has stored counts only while its connection is open, because another one may take its place (`arrivals.go`). While somebody waits, `changeLog.hold` keeps documents that change again from moving past the backup.
- **A changed message or meaning** needs a new version in `pathPrefix` (`protocol.go`), because both programs are not updated at the same time.
- **Numbers in filters** (`number.go`): integers are compared exactly, because `float64` confuses large ones. Floats are compared as `float64`, because the file holds their shortest text and not their exact value.

## File format

The JSON tags of `Document` are the keys in the files, so renaming one breaks existing databases. Version 1 files have `Id` instead of `ID` (the JSON decoder ignores case) and no `Collection`, which is filled in from the folder.

Encrypted files start with the header `ODIVDB\x00\x01`. Files without it are read as the format of versions 1 and 2 (`old_format.go`): AES in ECB mode, padded with zero bytes. Those versions also removed zero bytes that belonged to the content, so reading tries to put them back until the result is valid JSON.

`testdata/` holds databases written by each version, including this one. Never regenerate or edit them; they prove that existing files stay readable. If the format changes, add a new one.

## Tests

- The public API is tested from outside, in package `opendivdb_test`; each internal package has its own tests.
- Anything that depends on time, or on nothing happening, runs in a `testing/synctest` bubble instead of sleeping. Time stands still in a bubble until everything waits, so two writes get the same `UpdatedAt` unless the test waits in between.
- Both sides of `replication` run in one bubble, connected in memory by `network` (`network_test.go`) with the real encryption. It can cut or slow down connections. Changes that are noticed together have no order, so a test that needs one waits after each write.
