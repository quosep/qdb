//! Internal database backend adapters.
mod sqlite;

pub(crate) use sqlite::SqliteBackend;

/// SQLx transaction type owned by the SQLite backend boundary.
pub(crate) type SqliteTransaction<'a> = sqlx::Transaction<'a, sqlx::Sqlite>;
