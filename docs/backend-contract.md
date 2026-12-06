# Backend contract

QDB currently has one concrete backend: SQLite. The modules under
`src/backend/` are an internal separation of SQLite queries, not a
multi-backend abstraction. This document records the boundary to implement
when PostgreSQL is introduced; it does not claim that PostgreSQL is already
supported.

## Facade and backend boundary

Keep `Database` as the stable public facade. Its methods should describe QDB
operations in domain terms and should not expose SQLx pools, connections,
transactions, row types, SQL fragments, or driver-specific configuration.

When a second backend is implemented, use an internal asynchronous
`DatabaseBackend` contract behind the facade. The contract should cover the
domain operations currently exposed by `Database`:

- experiment creation, lookup, listing, and search;
- run creation, lookup, listing, and status filtering;
- event append and ordered retrieval, including atomic run finalization;
- result and report persistence and retrieval;
- artifact persistence, metadata search, byte retrieval, and integrity checks;
- consistent snapshots, export, and transactional import;
- backend-neutral health reporting where the backend can provide it.

The backend owns each operation's transaction. In particular, run status
transitions and their lifecycle events must remain atomic, as must an entire
experiment import. Snapshot and export reads must retain their documented
consistent-view guarantees. Do not expose a transaction handle to callers or
attempt to share a SQLx transaction between different database drivers.

An async trait object (with `async-trait`) is a reasonable implementation
once SQLite and PostgreSQL both exist. Until then, do not add a trait that has
only one implementation merely to create an appearance of pluggability. The
current `SqliteBackend` and its operation modules are the migration seam.

## Driver-specific capabilities

WAL checkpointing, SQLite integrity pragmas, and `VACUUM INTO` backup/restore
are SQLite capabilities, not universal database operations. Keep them out of
the common backend contract. When another backend is added, expose its
maintenance features through backend-specific capabilities rather than
inventing misleading cross-database equivalents.

The current public SQLite maintenance methods are part of the initial API.
Preserve their behavior for SQLite. Before adding a non-SQLite backend, decide
how those methods behave for that backend (for example, an explicit
unsupported-capability error or a backend-specific maintenance API); do not
silently emulate SQLite semantics.

## Configuration and migrations

Represent backend selection explicitly in `DatabaseConfig`. SQLite settings
remain a file path and pool limit. PostgreSQL settings should be a connection
URL or structured connection options plus a pool limit. Never include
credentials in `Debug` output or error messages.

Keep migrations backend-specific, with equivalent logical schema and
constraints rather than trying to share dialect-specific SQL files. Preserve
the domain invariants across both schemas:

- foreign-key ownership from runs to experiments and records to runs;
- stable IDs and timestamps across export/import;
- ordered event history;
- append-oriented result, report, and event records;
- artifact byte length and optional checksum integrity;
- transactionally complete imports and atomic run finalization.

SQLite's integer and timestamp representations must not dictate PostgreSQL's
physical column types. Normalize values at the backend boundary into the
existing QDB domain types.

## PostgreSQL schema baseline

The initial PostgreSQL DDL is kept separately from the SQLite SQLx migration
directory in `migrations/postgres/`. It is a schema baseline only; the current
SQLite-only `Database::connect` path does not apply these files.

The PostgreSQL migrations preserve the same logical tables, identifiers,
foreign-key ownership, status constraints, and lookup indexes as SQLite:

| Logical value | SQLite representation | PostgreSQL representation |
| --- | --- | --- |
| QDB identifiers | `TEXT` UUID strings | `TEXT` UUID strings |
| JSON documents and payloads | `TEXT` containing JSON | `JSONB` |
| UTC timestamps | RFC 3339 `TEXT` | `TIMESTAMPTZ` |
| Event sequence | `INTEGER AUTOINCREMENT` | `BIGINT GENERATED ALWAYS AS IDENTITY` |
| Artifact bytes | `BLOB` | `BYTEA` |
| Artifact size | non-negative `INTEGER` | non-negative `BIGINT` |

The PostgreSQL adapter must bind JSON values as JSONB and decode them into
`serde_json::Value`; it must not assume JSONB has SQLite's textual storage
representation. Bind timestamps as UTC `DateTime<Utc>` values and normalize
decoded values to UTC. Event sequence values are database-local ordering keys
and are regenerated during import, just as they are in SQLite.

The PostgreSQL migration set is versioned independently but currently mirrors
the logical two-step SQLite history: `0001_initial.sql` creates the core
tables, and `0002_artifact_size.sql` adds and backfills artifact byte lengths.
The CI workflow provisions PostgreSQL 16 and runs
`tests/postgres_migrations.rs` against an isolated pair of schemas. The
fresh-install test uses SQLx's runtime `Migrator` loaded from
`migrations/postgres/` and verifies that migration versions 1 and 2 are
recorded. The upgrade test separately starts from the version-one DDL and
checks the version-two backfill and non-negative size constraint. This
validates the fresh-install migration path. An internal PostgreSQL connection
adapter now also opens a pool, applies these migrations through SQLx, and
reports the applied schema version; its integration test uses an isolated
schema. The public Database facade still uses SQLite only, and PostgreSQL
domain CRUD operations and facade dispatch are not yet implemented.

## Shared backend contract tests

`tests/backend_contract.rs` exercises the public QDB API without reaching
into the SQLite pool or issuing driver-specific SQL. It currently runs against
SQLite through a small connection helper. When PostgreSQL support is added,
extend the helper into a backend matrix and run these same assertions against
each configured backend; keep backend-specific maintenance and backup tests
outside this suite.

The shared suite currently checks ordered event history, append-only result /
report / artifact retrieval, run finalization behavior, artifact integrity,
experiment queries and status filtering, and export/import round trips. Add
new domain-level behavior here before implementing it in a second backend.

## PostgreSQL implementation acceptance criteria

A PostgreSQL backend is ready only when:

1. it implements the same domain contract without leaking driver types;
2. the full shared behavior test suite runs against both SQLite and
   PostgreSQL;
3. transaction and ordering guarantees above are covered by tests;
4. migrations are tested from an empty database and from the previous schema
   version;
5. export/import interoperability is tested in both directions;
6. SQLite-only maintenance APIs have explicit, documented behavior when
   PostgreSQL is selected.

Until these conditions are met, SQLite remains the only supported backend.
