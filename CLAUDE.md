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

A Go library (package `opendivdb`, module `github.com/ZsoltFejes/opendiv-db/v3`, no `main`) that stores JSON documents on disk: a collection is a folder, a document is one file, optionally encrypted. `README.md` describes the public API and its behaviour.

## Commands

```
go test ./...                                                   # needs no configuration, uses temporary folders
go test -race -run '^TestWhere$' .                              # single test
go test -run '^$' -bench . -benchmem                            # all benchmarks
go test -run '^$' -bench '^BenchmarkWriteSerial$/^encrypted$' -benchmem
go run golang.org/x/vuln/cmd/govulncheck@latest ./...           # known vulnerabilities
```

Run staticcheck with `go run` and the version given above. An installed binary built with an older Go version fails on this module.

## Architecture

Dependencies point one way: `Collection` and `Query` → `repository` → `internal/storage` and `internal/cache`. `Open` in `database.go` chooses the cipher and puts the parts together. The internal packages do not know each other or documents.

- **`repository.go`** coordinates files, cache and change notices. Everything that has to stay consistent between them belongs here.
- **`query.go`** runs a query with a `matcher`: `everything` or `filter` (`filter.go`). `Collection.Documents` and `Collection.Subscribe` are queries that match everything. A new kind of condition is a new `matcher`.
- **`internal/storage`** maps names to files and checks the names. It works with bytes and defines the `Cipher` interface.
- **`internal/encryption`** has the two implementations of `Cipher`: `AESGCM` and `None`.
- **`internal/cache`** is a generic least-recently-used cache. It has no goroutine: expired values are dropped when the cache is used.

The library starts no goroutines, so there is no `Close`.

## Rules that are easy to break

- **Document locks** are a fixed set, shared between documents by a hash of the name. Never take a second one while holding one: both names can share a lock. The file and the cache entry of a document change only while its lock is held.
- **Change notices** are sent after the lock is released. A notice only sets a flag (a channel with room for one value). `Subscription.Next` runs the query itself and compares the result with the previous one.
- **Similar names** can be the same file, depending on the disk: names that differ only in letter case or in how Unicode builds the letters. Everything kept per document or collection is found by `nameKey` (`names.go`), never by the plain name, and a cached document counts only if its names match exactly.
- **Writes** go to a temporary file in `<collection>/.opendivdb`, which is then renamed into place, so readers never see half a document. With `Config.FlushWrites`, the file is flushed before the rename; the folder is not, so a power failure can undo the last writes but not damage a document. The folder is inside the collection because a collection can be a link to another volume. `Open` removes temporary files older than an hour; younger ones can belong to a program that is still running.
- **Files that may not be documents** (`mayBeOtherFile`: names that start with `.` or end in `.tmp`) are skipped unless they contain a document with that ID. If one is readable, `Open` takes the key as right, but unreadable ones do not make it wrong. Any other file that is not the document its name says is reported as `ErrUnreadable`.
- **Numbers in filters** (`number.go`): integers are compared exactly, because `float64` confuses large ones. Floats are compared as `float64`, because the file holds their shortest text and not their exact value.

## File format

The JSON tags of `Document` are the keys in the files, so renaming one breaks existing databases. Version 1 files have `Id` instead of `ID` (the JSON decoder ignores case) and no `Collection`, which is filled in from the folder.

Encrypted files start with the header `ODIVDB\x00\x01`. Files without it are read as the format of versions 1 and 2 (`old_format.go`): AES in ECB mode, padded with zero bytes. Those versions also removed zero bytes that belonged to the content, so reading tries to put them back until the result is valid JSON.

`testdata/` holds databases written by each version, including this one. Never regenerate or edit them; they prove that existing files stay readable. If the format changes, add a new one.

## Tests

- The public API is tested from outside, in package `opendivdb_test`; each internal package has its own tests.
- Anything that depends on time, or on nothing happening, runs in a `testing/synctest` bubble instead of sleeping. Time stands still in a bubble until everything waits, so two writes get the same `UpdatedAt` unless the test waits in between.

## Replication

`replication.go` is commented out, because its protocol is unfinished. It is the reference for a separate package that will build on the change notices, and it does not compile when uncommented.
