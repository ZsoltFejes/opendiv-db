# Sample databases

Databases written by each version of the library, used to test that their files stay readable. They must never be written again: a test with files written by the current code would not notice that older files became unreadable.

- `v1/` was written by release v1.0.3.
- `v2/` was written by commit `9ada629`, which has the last code before v3.
- `v3/` was written by version 3.

Each folder has a `plain` and an `encrypted` database and a `manifest.json` with the expected content. The key in the manifest exists only for these tests.

Entries marked `damaged` were written by the old encryption, which dropped zero bytes at the start of a file. The version that wrote them cannot read them.
