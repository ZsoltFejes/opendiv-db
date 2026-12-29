# 1. Collection names are unique

Status: accepted, 29 December 2026

## Context

A collection is found by its name, like a table in an SQL database. Collections can be deleted and, for a grace period, restored. A live backup follows the main copy, but it can be disconnected while collections are deleted, removed and created there.

So it has to be clear what a name means at any time, and what a backup does if it missed something.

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

**A live backup follows this, and does not reconstruct what it missed.**

- It removes the files of a collection only if it has received the deletion itself, and the main copy says that exactly this deletion is final. If it missed the deletion, it keeps them and reports that.
- If it had no contact with the main copy for more than 30 days, it is outdated. It stops following, changes nothing, and asks its owner to make sure that the main copy is healthy, and then to delete the data of the backup for a fresh copy.
- A backup that is built after a deletion only learns that the collection is deleted. It does not get the documents, so nobody can restore them from it. `Promote` returns for which collections that is so.
- Promoting a backup is not following. It works whatever the age of the backup is, because it is for the operator to decide whether old data is useful, for example to find something that was deleted by mistake.

## Alternatives

- **Count the removals of each name**, so that a backup can tell an old collection from a new one with the same name, however long it was away. Rejected: it is much machinery for a rare case, it is fragile, and a wrong count can make a backup delete the only good copy. A backup that was away for so long cannot be trusted anyway, and building it again is simple.
- **Never free a name again.** Rejected: when the data is gone for good, there is no reason to keep the name.
- **Copy deleted collections to a new backup.** Rejected: the main copy can restore them during the grace period, and it would need a second way to read collections that are not in use.

## Consequences

- During the grace period, a program that uses a deleted collection fails with a clear error, and does not silently begin an empty one. After that, its next write creates a new collection.
- Whoever wants to use the name again has to wait until the grace period is over and the files are removed.
- If the main copy breaks, and the backup was built after a deletion, the deleted collection is lost.
- If the grace period is shorter than the time for which a backup was away, the backup can miss a whole deletion. If there is no new collection with the name, it keeps the old documents and reports them. If there is one, it takes both for the same collection: like after any other absence, it removes the old documents, or keeps and reports them if so many are missing that it looks like a loss. Deleting its data for a fresh copy ends that.
- A backup that was away for more than 30 days has to copy everything again, even if little has changed. That is also so if the main copy was off for that long.
