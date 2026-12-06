//! PostgreSQL connection and lifecycle adapter.
//!
//! This adapter establishes the runtime connection and schema-migration
//! boundary. Domain operations are added here as the public facade is moved
//! from its initial SQLite-only implementation.

use std::path::Path;
use std::str::FromStr;

use sqlx::{
    postgres::{PgConnectOptions, PgPoolOptions},
    PgPool,
};

use crate::{DatabaseHealth, Result};

/// Owns the PostgreSQL pool and backend-specific initialization.
///
/// The type is internal until the shared Database facade can dispatch the
/// complete domain API to both backends.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct PostgresBackend {
    pool: PgPool,
}

#[allow(dead_code)]
impl PostgresBackend {
    pub(crate) async fn connect(url: &str, max_connections: u32) -> Result<Self> {
        let options = PgConnectOptions::from_str(url)
            .map_err(sqlx::Error::Configuration)?;
        Self::connect_with(options, max_connections).await
    }

    async fn connect_with(
        options: PgConnectOptions,
        max_connections: u32,
    ) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections.max(1))
            .connect_with(options)
            .await?;

        let migrator = sqlx::migrate::Migrator::new(Path::new("./migrations/postgres"))
            .await?;
        migrator.run(&pool).await?;

        Ok(Self { pool })
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub(crate) async fn close(&self) {
        self.pool.close().await;
    }

    pub(crate) async fn health_check(&self) -> Result<DatabaseHealth> {
        let schema_version: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version), 0) FROM _sqlx_migrations WHERE success = TRUE",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(DatabaseHealth {
            schema_version,
            // PostgreSQL does not expose SQLite's integrity_check pragma.
            // A successful query and migration lookup are the health signal.
            integrity_messages: vec!["ok".to_owned()],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::{Connection, Executor};

    #[tokio::test]
    async fn postgres_backend_connects_and_applies_runtime_migrations() {
        let Ok(url) = std::env::var("QDB_TEST_POSTGRES_URL") else {
            return;
        };

        let admin_options = PgConnectOptions::from_str(&url).expect("parse test URL");
        let schema = format!("qdb_runtime_{}", uuid::Uuid::new_v4().simple());
        let mut admin = sqlx::PgConnection::connect_with(&admin_options)
            .await
            .expect("connect PostgreSQL test service");
        admin
            .execute(format!("CREATE SCHEMA {schema}").as_str())
            .await
            .expect("create isolated runtime schema");

        let options = admin_options.options([("search_path", schema.as_str())]);
        let backend = PostgresBackend::connect_with(options, 2)
            .await
            .expect("connect backend and apply migrations");

        let health = backend.health_check().await.expect("check PostgreSQL health");
        assert_eq!(health.schema_version, 2);
        assert!(health.is_ok());

        backend.close().await;
        let mut admin = sqlx::PgConnection::connect_with(&admin_options)
            .await
            .expect("reconnect PostgreSQL test service");
        admin
            .execute(format!("DROP SCHEMA {schema} CASCADE").as_str())
            .await
            .expect("drop isolated runtime schema");
    }
}
