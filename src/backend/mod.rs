//! Internal database backend adapters.
mod sqlite;

pub(crate) use sqlite::SqliteBackend;
