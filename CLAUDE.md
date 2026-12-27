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

A Go library (package `opendivdb`, no `main`) that stores JSON documents on disk: a collection is a directory, a document is one file. Consumers call `LoadConfig` (optional) and `NewDB(config)`, then work through `driver.Collection("name")`.

## Commands

```
go build ./...
go vet ./...
gofmt -l .
go test -v                                                      # full suite, about 18 s, nearly all of it sleeps in Test_Cache
go test -v -run '^Test_Filter$'                                 # single test
go test -race -v                                                # fails: the code has data races, see "Concurrency"
go test -run '^$' -benchmem -bench . -benchtime 10s             # all benchmarks
go test -run '^$' -benchmem -bench '^Benchmark_Encrypted_Serial$'
```

If a test binary aborts with `dyld: missing LC_UUID load command`, the Go toolchain is too old for the macOS version (Go 1.22.3 on macOS 27 does this). Prefix the command with a newer toolchain, for example `GOTOOLCHAIN=go1.24.13`, or pass `-ldflags=-linkmode=external`.

### Test prerequisites

- Tests and benchmarks load `db_config.yml` from the repo root. It is gitignored, so a fresh clone or worktree has none and every test fails with `config file not found`. The minimum is `path: "db"` and an `encryption_key`.
- `Test_CRUD` and `Benchmark_NonEncrypted_Serial` delete the whole directory that `path` points to. Never point it at real data.
- Everything shares that one directory, so do not run two test processes from the same checkout, and do not add `t.Parallel()`.
- `Test_Encryption` writes to collection `Test` but reads the path `test`, so it passes only on a case-insensitive filesystem.

## Architecture

`Driver` (`core.go`) owns all state. `NewDB` reads every document on disk to build `doc_state`, then starts two goroutines that run for the life of the process: the cache purge and the replication HTTP server. There is no `Close`. One unreadable document makes `NewDB` return an error.

**Write path** (`db-functions.go`): `Add`/`Write` wrap the value in a `Document` envelope (ID, collection, timestamp, MD5 of the data) and call the internal `write`, which encrypts, writes `<id>.tmp`, renames it into place, then updates the cache and `doc_state` and notifies subscribers. Only the public `Write` broadcasts to replication nodes. Documents received from a node go straight to `write`, which is what stops them from being broadcast again.

**Read path**: cache first, then disk. `Documents()` reads every file in the collection and applies the filter in memory; there are no indexes.

**Filters** (`filter.go`): `Where` sets the one filter a `Collection` holds, so chained calls replace each other rather than combine. It filters top-level fields only. Supported operators depend on the type: strings and bools `==` `!=`, times `<` `>` `==` (pass a `time.Time`), numbers all six. A document without the field is skipped.

**Subscriptions** (`subscription.go`): each matching change re-runs the whole query and sends a full `Snapshot` on an unbuffered channel, so a push goroutine blocks until the consumer calls `Next()`. `Next()` busy-waits.

**Encryption** (`crypt.go`): the whole envelope is encrypted with AES-256, one 16-byte block at a time (ECB), padded with zero bytes that are trimmed afterwards. The key is `SHA-256(Encryption_key + Salt)`; leaving both empty turns encryption off. `Salt` cannot come from the YAML file, so the caller sets it on `Config`. Limits of this scheme:
- About 1 in 256 documents cannot be read back, because trimming also removes a leading zero byte from the ciphertext.
- A document over 1 MiB panics.

**Replication** (`replication.go`) is unfinished. The comment at the top of the file describes the intended sync protocol; the comments at the end of `runReplication` list the steps that are not written.
- Nodes start `OFFLINE` and nothing in this code announces a node as `ONLINE`, so writes are not sent anywhere until a peer calls the sync endpoint with `state=ONLINE`.
- Deletes are not replicated.
- The server always starts, on all interfaces, even with no nodes configured. With no `replication_port` it takes a random port.
- The handlers are registered on the root router, not on the `/api/sync` group. They answer at `/` and `/doc` without the password check, while the client functions call `/api/sync/doc`.

## Concurrency

- `Driver.mutex` guards the driver's maps, `getOrCreateMutex` gives one lock per `collection/document`, and `cache.mutex` guards the cache.
- `cache.getDoc` and `cache.delete` do not lock. `add` calls `delete` while holding `cache.mutex`, so locking inside `delete` would deadlock.
- `checkSubscriptionPush` and `sendDocToAllNodes` iterate driver maps without the lock.

## Conventions

Struct fields and local variables use `snake_case` (exported fields `Snake_case`, such as `Cache_timeout`), not Go's usual camel case. Exported `Document` field names are also the on-disk JSON keys, so renaming one breaks existing databases.
