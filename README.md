# QDB

QDB is Quosep's persistence layer for quantum-computing experiments, execution history, results, artifacts, and generated reports.

QDB stores and retrieves data. It does not execute circuits, optimize workloads, verify proofs, or render reports; those responsibilities remain with the corresponding Quosep components.

## Status

QDB's public asynchronous API is implemented on local SQLite. PostgreSQL migrations and an internal connection/migration bootstrap exist, but PostgreSQL is not yet a supported selectable backend: the public `Database` facade remains SQLite-only and PostgreSQL domain CRUD/facade dispatch are not implemented. MySQL is outside the current scope.

## Design

- **SQLite first:** a database file is sufficient for local research and development.
- **Server backend later:** PostgreSQL is the planned first server backend. The internal backend module now owns SQLite connection setup and migration initialization; backend-specific query execution is still being separated before a second backend is introduced.
- **Append-oriented history:** events, results, and reports are retained as separate records.
- **Structured records:** experiments, runs, events, results, reports, and artifacts are distinct records.
- **QReport integration:** QDB stores serialized QReport output and its schema metadata; it does not generate reports.

## Data model

| Record | Purpose |
| --- | --- |
| Experiment | A named research effort and descriptive metadata |
| Run | One execution attempt belonging to an experiment |
| Event | An ordered record associated with a run |
| Result | A named JSON payload produced by a Quosep component |
| Report | A serialized report document with stable schema identifier and producer component SemVer |
| Artifact | An opaque byte payload with media type and optional checksum |

## Usage

```rust
use quosep_qdb::{Database, DatabaseConfig};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db = Database::connect(DatabaseConfig::sqlite("./quosep.db")).await?;
    let experiment = db.create_experiment("Bell-state study", None).await?;
    let run = db.create_run(&experiment.id, None).await?;

    db.append_event(&run.id, "execution.started", None).await?;
    db.store_result(
        &run.id,
        "measurement",
        &serde_json::json!({"00": 0.5, "11": 0.5}),
    ).await?;
    db.complete_run(&run.id).await?;

    let saved_run = db.run(&run.id).await?;
    let saved_results = db.results(&saved_run.id).await?;
    println!("{} result record(s)", saved_results.len());

    db.close().await;
    Ok(())
}
```

## API overview

- **Experiments:** create, retrieve by ID, list with limit/offset pagination, search names by case-insensitive substring, retrieve a consistent experiment-level snapshot, and export a QDB-SemVer-governed self-contained document as JSON.
- **Runs:** create, retrieve by ID, list by experiment, filter by status, and transition from running to completed, failed, or cancelled.
- **Events:** append events and retrieve a run's ordered event history.
- **Results:** append JSON result records, retrieve all results for a run, or retrieve records by exact name.
- **Reports:** append serialized report documents with schema ID, producer component SemVer, and format; retrieve them by run, or search across runs by schema ID and/or format.
- **Artifacts:** store binary payloads (with optional automatic SHA-256 calculation), list metadata without loading bytes, retrieve bytes by artifact ID, search metadata across runs by optional name substring and media type, and verify persisted byte length plus optional SHA-256 checksums.
- **Database health:** run SQLite's integrity check and inspect the highest successfully applied migration ID.
- **WAL maintenance:** checkpoint the write-ahead log using passive, full, restart, or truncate modes and inspect the checkpoint result.
- **SQLite backup and restore:** create consistent standalone snapshots and restore validated backups into a new database file without overwriting existing files.

List methods use a minimum page size of one when `limit` is zero. Results are ordered newest-first for experiments and runs, and oldest-first for per-run records. Experiment name search uses a case-insensitive substring match; result-name lookup uses an exact match. Report search accepts optional exact-match schema ID and format filters. Artifact search treats the name as a case-insensitive literal substring and media type as an exact match. Artifact checksum verification recognizes the `sha256:<lowercase-hex>` format; checksums in other formats are reported as unverifiable rather than mismatched. Artifact payloads larger than SQLite's signed 64-bit size range are rejected before insertion.

The `experiment_snapshot` API gathers each run's events, results, reports, and artifact metadata under its experiment. Artifact bytes are deliberately excluded and remain available through `artifact_data`, avoiding eager loading of potentially large binary data. The aggregate reads all records inside one SQLite transaction, providing a consistent point-in-time view while concurrent writers are active. For portable archival, `export_experiment` returns a `quosep.qdb.experiment` document carrying QDB SemVer; `export_experiment_json` returns its pretty-printed JSON representation. Unlike snapshots, exports include every artifact's original bytes encoded with standard base64, so the document is self-contained. Export metadata and artifact bytes are read within the same SQLite transaction, preserving a consistent point-in-time view. `import_experiment` and `import_experiment_json` restore an export in one transaction, preserve record identifiers and timestamps, regenerate database-local event sequence numbers in their original order, and validate artifact byte lengths and SHA-256 checksums. Identifier conflicts or invalid data roll back the entire import. The export envelope carries `qdb_version`, the QDB component SemVer; there is no independent export-format version. The `health_check` API runs SQLite's full integrity check and reports the latest successfully applied migration ID; `DatabaseHealth::is_ok` is true only when SQLite returns exactly `ok`. The `checkpoint_wal` API exposes SQLite's passive, full, restart, and truncate checkpoint modes and reports busy state plus WAL/checkpointed frame counts. Passive mode is non-blocking; the other modes may wait for database readers or writers. The API is asynchronous. `backup_to` creates a consistent standalone SQLite snapshot through `VACUUM INTO`; it is safe with WAL mode and refuses to overwrite an existing destination. `restore_from_backup` validates SQLite integrity and the latest applied migration ID, then restores through SQLite into a new file and returns the opened database. It rejects invalid or incompatible backups and does not overwrite existing destinations. The initial release focuses on SQLite; PostgreSQL is planned as the first server backend.

## Backend architecture

SQLite connection setup, migration initialization, integrity checks, WAL
checkpointing, and snapshot creation are implemented by the internal
`SqliteBackend` adapter in `src/backend/sqlite.rs`. The public `Database`
API delegates these maintenance operations to that adapter while retaining
QDB-level validation and error types.

Backup validation, schema-version checks, and the SQLite `VACUUM INTO` restore
operation are also handled by the SQLite adapter. Transaction creation is
routed through the adapter, and SQLite row decoding lives in
`src/backend/rows.rs` rather than in the public API module. Experiment queries, run queries, event persistence, run lifecycle transitions,
result/report persistence, and artifact storage/search/integrity checks are
separated into backend modules: `experiments.rs`, `runs.rs`, `events.rs`,
`records.rs`, and `artifacts.rs`. The public `Database` methods delegate to
these modules. Completing a run and appending its lifecycle event remain one
SQLite transaction.

The planned contract and PostgreSQL acceptance criteria are documented in
[`docs/backend-contract.md`](docs/backend-contract.md). The internal
`PostgresBackend` currently opens a pool, applies its migrations, and reports
the latest applied migration ID for integration testing; it is not wired into the
public `Database` facade. See the [platform QDB specification](https://github.com/quosep/docs/blob/main/specifications/qdb.md)
for the current supported-backend boundary.

This is an incremental internal boundary, not yet a pluggable multi-backend
interface: SQL dialect, transaction, and connection details remain SQLite-specific. PostgreSQL support will
require a deliberate query/transaction abstraction rather than treating the
SQLite adapter as interchangeable today.

## Development

```sh
cargo fmt --all -- --check
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
```

## License

Apache-2.0
