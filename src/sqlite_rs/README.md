# sqlite_rs

SQLite for every target under one set of types: rows, parameters, transactions and migrations. Natively it is a pool or an
inline connection, in the browser it is SQLite compiled to Wasm, and in a guest it goes through the `townframe:sqlite`
component interface. Start with `lib.rs`; `handle.rs` has the `SqliteDb` trait that stores are written against.

## Queries live in files

A directory with `sqlite/migrations/` in it is a *unit*. A crate can have several, one per module that owns tables.

```text
<unit>/sqlite/migrations/NNN_name.sql   applied in order
<unit>/sqlite/queries/<name>.sql        one or more named queries
<unit>/sqlite/gen.rs                    generated from both, and checked in
```

```sh
cargo x sql gen <unit>          # or --all
cargo x sql check <unit>        # prepares every query against a freshly migrated database
cargo x sql gen --check --all   # what the pre-commit hook runs
cargo x sql migrate <unit> <database> --status
```

The head of `src/xtask/sql.rs` describes the query headers and what is checked. `src/keyline_sqlite` is an example to
copy, with the `mod sqlite` that includes `gen.rs` in its `lib.rs`.

- SQL in a string literal is rejected (`ERROR_INLINE_SQL`), except in the tests of a driver.
- Each unit keeps its own history table, so several units can share one database.
- **Never edit or renumber a migration that has been applied,** even to resolve a merge. Add another. The hash of each one is recorded in the crate's `guardrails.toml`.

## SQL style

Commas first, one clause or item per line, keywords aligned to the right:

```sql
SELECT c.seq
     , c.kind
     , c.digest
  FROM keyline_certificates AS c
 WHERE c.seq > :after
 ORDER BY c.seq
 LIMIT :limit
```

Nothing formats SQL for you. Leave the queries you aren't changing as they are.
