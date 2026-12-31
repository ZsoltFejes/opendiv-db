# 1. Collection names are unique

Status: accepted, 29 December 2026

## Context

A collection is found by its name, like a table in an SQL database. Collections can be deleted and, for a grace period, restored.

So it has to be clear what a name means at any time.

## Decision

**A name stands for exactly one collection. That is intended, and nothing works around it.**

| The collection is | Using the name | What can be done |
|---|---|---|
| in use | works | delete it |
| deleted, within the grace period | returns `ErrCollectionDeleted`. Nobody can create another collection with the name | restore it, or correct the program that still uses it |
| deleted, the grace period is over, but its files could not be removed yet | returns `ErrCollectionDeleted` | nobody can restore it. If something keeps the files from being removed, for example a volume that is away, correct that |
| deleted, and its files are removed | works as if it had never existed: writing creates a new collection | nothing brings the old one back |

- The setting `Config.KeepDeleted` (`keep_deleted` in a configuration file) alone decides how long the grace period is. It is 90 days by default, and one day at least. Only time in which the database is open counts. With `never`, the files stay, and the name stays taken. A changed setting also counts for collections that are deleted already. No call and no command removes a collection at once.
- Names that differ only in letter case, or in how Unicode builds the letters, count as the same name. Another spelling of a name that is taken is refused with `ErrInvalidName`.

## Alternatives

- **Never free a name again.** Rejected: when the data is gone for good, there is no reason to keep the name.

## Consequences

- During the grace period, a program that uses a deleted collection fails with a clear error, and does not silently begin an empty one. After that, its next write creates a new collection.
- Whoever wants to use the name again has to wait until the grace period is over and the files are removed.
