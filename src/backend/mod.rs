//! Internal database backend adapters.
mod artifacts;
mod events;
mod experiments;
mod imports;
mod records;
mod rows;
mod runs;
mod snapshots;
mod sqlite;

pub(crate) use sqlite::SqliteBackend;

/// SQLx transaction type owned by the SQLite backend boundary.
pub(crate) type SqliteTransaction<'a> = sqlx::Transaction<'a, sqlx::Sqlite>;

pub(crate) use rows::{
    parse_timestamp,
    artifact_from_row, experiment_from_row, report_from_row, result_from_row, run_from_row,
};
