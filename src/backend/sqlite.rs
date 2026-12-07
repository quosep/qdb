//! SQLite connection and lifecycle adapter.
use std::path::Path;

use sqlx::{
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    SqlitePool,
};

use crate::{Result, WalCheckpointMode, WalCheckpointResult};

/// Owns the SQLite pool and backend-specific initialization.
#[derive(Debug, Clone)]
pub(crate) struct SqliteBackend {
    pool: SqlitePool,
}

impl SqliteBackend {
    pub(crate) async fn connect(path: &str, max_connections: u32) -> Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);

        let pool = SqlitePoolOptions::new()
            .max_connections(max_connections.max(1))
            .connect_with(options)
            .await?;

        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self { pool })
    }

    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub(crate) async fn begin(&self) -> sqlx::Result<sqlx::Transaction<'_, sqlx::Sqlite>> {
        self.pool.begin().await
    }

    pub(crate) async fn close(&self) {
        self.pool.close().await;
    }

    pub(crate) async fn health_check(&self) -> sqlx::Result<(i64, Vec<String>)> {
        let integrity_messages: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_all(&self.pool)
            .await?;
        let latest_migration_id: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version), 0) FROM _sqlx_migrations WHERE success = 1",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok((latest_migration_id, integrity_messages))
    }

    pub(crate) async fn checkpoint_wal(
        &self,
        mode: WalCheckpointMode,
    ) -> sqlx::Result<WalCheckpointResult> {
        use sqlx::Row as _;
        let statement = format!("PRAGMA wal_checkpoint({})", mode.as_sql());
        let row = sqlx::query(&statement).fetch_one(&self.pool).await?;
        Ok(WalCheckpointResult {
            busy: row.try_get::<i64, _>("busy")? != 0,
            log_frames: row.try_get("log")?,
            checkpointed_frames: row.try_get("checkpointed")?,
        })
    }

    pub(crate) async fn backup_to(&self, destination: &Path) -> sqlx::Result<()> {
        let destination = destination.to_string_lossy().into_owned();
        sqlx::query("VACUUM INTO ?")
            .bind(destination)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
    pub(crate) async fn validate_backup(source: &Path) -> std::result::Result<i64, String> {
        let options = SqliteConnectOptions::new()
            .filename(source)
            .read_only(true)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(|error| error.to_string())?;

        let integrity_messages: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_all(&pool)
            .await
            .map_err(|error| error.to_string())?;
        if integrity_messages != ["ok"] {
            pool.close().await;
            return Err(format!(
                "SQLite integrity check failed: {}",
                integrity_messages.join("; ")
            ));
        }

        let latest_migration_id: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version), 0) FROM _sqlx_migrations WHERE success = 1",
        )
        .fetch_one(&pool)
        .await
        .map_err(|error| format!("missing QDB migration metadata: {error}"))?;
        pool.close().await;
        Ok(latest_migration_id)
    }

    pub(crate) fn latest_latest_migration_id() -> i64 {
        sqlx::migrate!("./migrations")
            .iter()
            .last()
            .map(|migration| migration.version)
            .unwrap_or(0)
    }

    pub(crate) async fn restore_backup(source: &Path, destination: &Path) -> sqlx::Result<()> {
        let options = SqliteConnectOptions::new()
            .filename(source)
            .create_if_missing(false)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        let destination = destination.to_string_lossy().into_owned();
        let result = sqlx::query("VACUUM INTO ?")
            .bind(destination)
            .execute(&pool)
            .await;
        pool.close().await;
        result?;
        Ok(())
    }
}
