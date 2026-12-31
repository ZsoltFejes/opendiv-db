# 2. There is one database

Status: accepted, 31 December 2026

## Context

A database is one folder with its collections, its list of the collections and its identity file. The program `opendivdb` has one `database.path`.

Whether several databases should be supported can come up in many places: in settings, in commands, or as a special case in code that handles the folder of a collection. Each time, it would add cases that nobody has asked for.

## Decision

**This solution supports one database. Several databases are not supported, and nothing is designed, built or prepared for them.**

- A backup can and must only back up one database at a time.
- No setting, command, message or file format gets a part whose only purpose is a second database.
- Several databases are no argument for or against a design, and no case that a review has to cover.

## Alternatives

- **Support several databases, or prepare for them.** Rejected: it is not part of what this solution is for now. Only the owner of the project can take it up again, with a new decision that replaces this one.

## Consequences

- The checks that keep the wrong files out stay, because they protect the one database. For example, files in a folder that is not in the list of the collections are not used.
