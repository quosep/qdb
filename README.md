# QDB

QDB is Quosep's persistence layer for quantum-computing experiments, execution history, results, artifacts, and generated reports.

QDB stores and retrieves data. It does not execute circuits, optimize workloads, verify proofs, or render reports; those responsibilities remain with the corresponding Quosep components.

## Status

QDB is under initial development. The first implementation targets local SQLite storage. PostgreSQL is the planned first server backend; MySQL is intentionally outside the initial scope.

## Design

- **SQLite first:** a database file is sufficient for local research and development.
- **Server backend later:** PostgreSQL will be added behind the same public API for shared and remote deployments.
- **Append-oriented history:** runs and events preserve execution history.
- **Structured records:** experiments, runs, events, results, reports, and artifacts are distinct records.
- **QReport integration:** QDB stores serialized QReport output and its schema metadata; it does not generate reports.

## Initial data model

- **Experiment:** a named research effort and descriptive metadata.
- **Run:** one execution attempt belonging to an experiment.
- **Event:** an ordered record associated with a run.
- **Result:** a named JSON payload produced by a Quosep component.
- **Report:** a serialized QReport document, including schema identifier and version.
- **Artifact:** an opaque byte payload with media type and optional checksum.

## Planned API

The Rust API will be asynchronous. The initial release focuses on SQLite; the public configuration API will be kept backend-neutral so PostgreSQL can be added without changing data-access concepts.

## Development

```sh
cargo fmt --all -- --check
cargo test --all-features
```

## License

Apache-2.0
