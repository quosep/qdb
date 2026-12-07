//! PostgreSQL DDL migration tests.
//!
//! These tests are enabled in CI through QDB_TEST_POSTGRES_URL. They use
//! isolated schemas so they never modify the database's public schema.

use std::str::FromStr;

use sqlx::{
    postgres::{PgConnectOptions, PgConnection, PgPoolOptions},
    Connection, Executor, PgPool,
};
use std::path::Path;

const INITIAL: &str = include_str!("../migrations/postgres/0001_initial.sql");
const ARTIFACT_SIZE: &str = include_str!("../migrations/postgres/0002_artifact_size.sql");
const REPORT_COMPONENT_VERSION: &str =
    include_str!("../migrations/postgres/0003_report_component_version.sql");

async fn create_schema(pool: &PgPool, schema: &str) {
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(pool)
        .await
        .expect("drop prior test schema");
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(pool)
        .await
        .expect("create test schema");
}

async fn connect_schema(url: &str, schema: &str) -> PgConnection {
    let options = PgConnectOptions::from_str(url)
        .expect("parse PostgreSQL test URL")
        .options([("search_path", schema)]);
    PgConnection::connect_with(&options)
        .await
        .expect("connect to isolated PostgreSQL schema")
}

#[tokio::test]
async fn postgres_migrations_support_fresh_install_and_legacy_upgrade() {
    let Ok(url) = std::env::var("QDB_TEST_POSTGRES_URL") else {
        // Local SQLite-only development does not require a PostgreSQL server.
        return;
    };
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .expect("connect PostgreSQL migration test service");

    create_schema(&admin, "qdb_migration_fresh").await;
    let fresh_options = PgConnectOptions::from_str(&url)
        .expect("parse PostgreSQL test URL")
        .options([("search_path", "qdb_migration_fresh")]);
    let fresh_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(fresh_options)
        .await
        .expect("connect fresh-install pool");
    let migrator = sqlx::migrate::Migrator::new(Path::new("./migrations/postgres"))
        .await
        .expect("load PostgreSQL migrations");
    migrator
        .run(&fresh_pool)
        .await
        .expect("run PostgreSQL SQLx migrations");
    let fresh_has_size: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'artifacts' AND column_name = 'size_bytes')",
    )
    .fetch_one(&fresh_pool)
    .await
    .expect("inspect fresh schema");
    assert!(fresh_has_size, "fresh install must include artifact size");
    let applied_versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&fresh_pool)
            .await
            .expect("read applied migration versions");
    assert_eq!(applied_versions, vec![1, 2, 3]);
    fresh_pool.close().await;

    create_schema(&admin, "qdb_migration_upgrade").await;
    let mut upgrade = connect_schema(&url, "qdb_migration_upgrade").await;
    sqlx::raw_sql(INITIAL)
        .execute(&mut upgrade)
        .await
        .expect("apply version-one schema");
    upgrade
        .execute(
            "INSERT INTO experiments (id, name, metadata_json, created_at, updated_at) VALUES ('exp', 'upgrade', '{}'::jsonb, NOW(), NOW())",
        )
        .await
        .expect("insert upgrade fixture experiment");
    upgrade
        .execute(
            "INSERT INTO runs (id, experiment_id, status, config_json, started_at) VALUES ('run', 'exp', 'completed', '{}'::jsonb, NOW())",
        )
        .await
        .expect("insert upgrade fixture run");
    upgrade
        .execute(
            "INSERT INTO reports (id, run_id, schema_id, schema_version, format, document_json, created_at) VALUES ('report', 'run', 'quosep.qreport', 1, 'json', '{}'::jsonb, NOW())",
        )
        .await
        .expect("insert pre-upgrade report");
    upgrade
        .execute(
            "INSERT INTO artifacts (id, run_id, name, media_type, data, created_at) VALUES ('artifact', 'run', 'fixture', 'application/octet-stream', decode('01020304', 'hex'), NOW())",
        )
        .await
        .expect("insert pre-upgrade artifact");
    sqlx::raw_sql(ARTIFACT_SIZE)
        .execute(&mut upgrade)
        .await
        .expect("apply version-two migration");

    let size: i64 = sqlx::query_scalar("SELECT size_bytes FROM artifacts WHERE id = 'artifact'")
        .fetch_one(&mut upgrade)
        .await
        .expect("read backfilled artifact size");
    assert_eq!(size, 4, "upgrade must backfill existing artifact bytes");

    upgrade
        .execute(REPORT_COMPONENT_VERSION)
        .await
        .expect("apply report component-version migration");
    let component_version: String =
        sqlx::query_scalar("SELECT component_version FROM reports WHERE id = 'report'")
            .fetch_one(&mut upgrade)
            .await
            .expect("read report component version after migration");
    assert_eq!(component_version, "0.0.0+legacy-schema.1");

    let non_negative_constraint: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM information_schema.check_constraints WHERE constraint_schema = current_schema() AND constraint_name LIKE '%size_bytes%')",
    )
    .fetch_one(&mut upgrade)
    .await
    .expect("inspect artifact size constraint");
    assert!(non_negative_constraint, "size_bytes must be constrained");
    upgrade.close().await.expect("close upgrade connection");

    sqlx::query("DROP SCHEMA qdb_migration_fresh CASCADE")
        .execute(&admin)
        .await
        .expect("clean fresh schema");
    sqlx::query("DROP SCHEMA qdb_migration_upgrade CASCADE")
        .execute(&admin)
        .await
        .expect("clean upgrade schema");
    admin.close().await;
}
