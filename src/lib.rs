//! Quosep's experiment and research-data persistence layer.
//!
//! The initial backend is SQLite. Data-access methods are asynchronous and
//! preserve run history through append-only event, result, report, and artifact
//! records.

use std::path::Path;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
    Sqlite, SqlitePool, Transaction,
};
use uuid::Uuid;

pub use sqlx::Error as SqlxError;

#[derive(Debug, thiserror::Error)]
pub enum QdbError {
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    #[error("migration error: {0}")]
    Migration(#[from] sqlx::migrate::MigrateError),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("experiment not found: {0}")]
    ExperimentNotFound(String),
    #[error("run not found: {0}")]
    RunNotFound(String),
    #[error("run is not in the running state: {0}")]
    RunNotRunning(String),
    #[error("invalid QDB export: {0}")]
    InvalidExport(String),
    #[error("artifact payload is too large for SQLite: {0} bytes")]
    ArtifactTooLarge(usize),
    #[error("invalid backup destination: {0}")]
    InvalidBackupPath(String),
    #[error("invalid QDB backup: {0}")]
    InvalidBackup(String),
}

pub type Result<T> = std::result::Result<T, QdbError>;

/// Backend configuration. SQLite is the only enabled backend in this release.
#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    path: String,
    max_connections: u32,
}

impl DatabaseConfig {
    /// Open or create a local SQLite database file.
    pub fn sqlite(path: impl AsRef<Path>) -> Self {
        Self {
            path: path.as_ref().to_string_lossy().into_owned(),
            max_connections: 5,
        }
    }

    /// Set the maximum number of pooled SQLite connections.
    pub fn max_connections(mut self, max: u32) -> Self {
        self.max_connections = max.max(1);
        self
    }
}

#[derive(Debug, Clone)]
pub struct Database {
    pool: SqlitePool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Experiment {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Run {
    pub id: String,
    pub experiment_id: String,
    pub status: RunStatus,
    pub config: Value,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Event {
    pub id: String,
    pub run_id: String,
    pub sequence: i64,
    pub event_type: String,
    pub payload: Value,
    pub occurred_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ResultRecord {
    pub id: String,
    pub run_id: String,
    pub name: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReportRecord {
    pub id: String,
    pub run_id: String,
    pub schema_id: String,
    pub schema_version: u32,
    pub format: String,
    pub document: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactRecord {
    pub id: String,
    pub run_id: String,
    pub name: String,
    pub media_type: String,
    pub checksum: Option<String>,
    pub size_bytes: usize,
    pub created_at: DateTime<Utc>,
}

/// WAL checkpoint strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalCheckpointMode {
    /// Checkpoint as many frames as possible without waiting for readers/writers.
    Passive,
    /// Wait for readers and writers to finish before checkpointing.
    Full,
    /// Wait for readers and writers, then prevent new readers during checkpoint.
    Restart,
    /// Wait for readers and writers, then truncate the WAL file.
    Truncate,
}

impl WalCheckpointMode {
    fn as_sql(self) -> &'static str {
        match self {
            Self::Passive => "PASSIVE",
            Self::Full => "FULL",
            Self::Restart => "RESTART",
            Self::Truncate => "TRUNCATE",
        }
    }
}

/// Outcome of a SQLite WAL checkpoint.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct WalCheckpointResult {
    /// Whether SQLite could not complete the requested checkpoint.
    pub busy: bool,
    /// Number of frames currently in the WAL.
    pub log_frames: i64,
    /// Number of frames successfully checkpointed.
    pub checkpointed_frames: i64,
}

/// Result of checking the SQLite database and its applied migrations.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DatabaseHealth {
    /// Highest successfully applied SQLx migration version.
    pub schema_version: i64,
    /// Messages returned by SQLite's integrity_check pragma.
    /// A healthy database returns exactly ["ok"].
    pub integrity_messages: Vec<String>,
}

impl DatabaseHealth {
    pub fn is_ok(&self) -> bool {
        self.integrity_messages.len() == 1 && self.integrity_messages[0] == "ok"
    }
}

/// Integrity checks for an artifact's stored bytes and optional SHA-256 checksum.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactIntegrity {
    pub artifact_id: String,
    pub size_matches: bool,
    /// `None` when no `sha256:<hex>` checksum was stored.
    pub checksum_matches: Option<bool>,
}

/// A complete research-data view of one experiment.
///
/// Artifact metadata is included, but artifact bytes remain available through
/// the artifact_data method so large binary payloads are not loaded eagerly.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExperimentSnapshot {
    pub experiment: Experiment,
    /// Runs are ordered newest first.
    pub runs: Vec<RunSnapshot>,
}

/// All persisted records associated with one run.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunSnapshot {
    pub run: Run,
    /// Events, results, reports, and artifacts are ordered oldest first.
    pub events: Vec<Event>,
    pub results: Vec<ResultRecord>,
    pub reports: Vec<ReportRecord>,
    /// Metadata only; retrieve bytes separately with artifact_data.
    pub artifacts: Vec<ArtifactRecord>,
}

/// Versioned, portable representation of one experiment and all its data.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ExperimentExport {
    pub format: String,
    pub version: u32,
    pub exported_at: DateTime<Utc>,
    pub experiment: Experiment,
    /// Runs are newest first.
    pub runs: Vec<RunExport>,
}

/// Portable representation of one run and its associated records.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunExport {
    pub run: Run,
    pub events: Vec<Event>,
    pub results: Vec<ResultRecord>,
    pub reports: Vec<ReportRecord>,
    pub artifacts: Vec<ArtifactExport>,
}

/// Artifact metadata plus its base64-encoded original bytes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ArtifactExport {
    pub artifact: ArtifactRecord,
    /// Standard RFC 4648 base64 without line breaks.
    pub data_base64: String,
}

impl Database {
    /// Connect to SQLite and apply pending schema migrations.
    pub async fn connect(config: DatabaseConfig) -> Result<Self> {
        let options = SqliteConnectOptions::new()
            .filename(&config.path)
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal);

        let pool = SqlitePoolOptions::new()
            .max_connections(config.max_connections)
            .connect_with(options)
            .await?;

        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self { pool })
    }

    /// Close all pooled connections.
    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Check SQLite page/index integrity and report the current migration version.
    ///
    /// This runs SQLite's full integrity_check pragma, which may take time on
    /// large databases. It does not modify stored records.
    pub async fn health_check(&self) -> Result<DatabaseHealth> {
        let integrity_messages: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_all(&self.pool)
            .await?;
        let schema_version: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version), 0) FROM _sqlx_migrations WHERE success = 1",
        )
        .fetch_one(&self.pool)
        .await?;

        Ok(DatabaseHealth {
            schema_version,
            integrity_messages,
        })
    }

    /// Checkpoint the SQLite write-ahead log.
    ///
    /// Passive mode never waits for readers or writers. Full, Restart, and
    /// Truncate modes may wait for other connections to release their locks.
    pub async fn checkpoint_wal(
        &self,
        mode: WalCheckpointMode,
    ) -> Result<WalCheckpointResult> {
        let statement = format!("PRAGMA wal_checkpoint({})", mode.as_sql());
        let row = sqlx::query(&statement).fetch_one(&self.pool).await?;
        Ok(WalCheckpointResult {
            busy: sqlx::Row::try_get::<i64, _>(&row, "busy")? != 0,
            log_frames: sqlx::Row::try_get(&row, "log")?,
            checkpointed_frames: sqlx::Row::try_get(&row, "checkpointed")?,
        })
    }

    /// Create a consistent SQLite snapshot at a new database file.
    ///
    /// SQLite's VACUUM INTO command includes committed WAL contents and creates
    /// a standalone backup. The destination must not already exist.
    pub async fn backup_to(&self, destination: impl AsRef<Path>) -> Result<()> {
        let destination = destination.as_ref();
        validate_new_backup_destination(destination)?;
        let destination = destination.to_string_lossy().into_owned();

        sqlx::query("VACUUM INTO ?")
            .bind(destination)
            .execute(&self.pool)
            .await?;

        Ok(())
    }

    /// Restore a standalone QDB backup into a new database file.
    ///
    /// The source is checked for SQLite integrity and the current QDB schema
    /// before it is copied through SQLite's VACUUM INTO mechanism. The source
    /// remains unchanged, and an existing destination is never overwritten.
    /// The returned database is ready for use.
    pub async fn restore_from_backup(
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
    ) -> Result<Self> {
        let source = source.as_ref();
        let destination = destination.as_ref();
        validate_new_backup_destination(destination)?;

        if !source.is_file() {
            return Err(QdbError::InvalidBackup(format!(
                "{} is not a readable backup file",
                source.display()
            )));
        }
        let source = source.canonicalize().map_err(|error| {
            QdbError::InvalidBackup(format!("cannot resolve {}: {error}", source.display()))
        })?;

        let validation_options = SqliteConnectOptions::new()
            .filename(&source)
            .read_only(true)
            .foreign_keys(true);
        let validation_pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(validation_options)
            .await
            .map_err(|error| QdbError::InvalidBackup(error.to_string()))?;

        let integrity_messages: Vec<String> = sqlx::query_scalar("PRAGMA integrity_check")
            .fetch_all(&validation_pool)
            .await
            .map_err(|error| QdbError::InvalidBackup(error.to_string()))?;
        if integrity_messages != ["ok"] {
            validation_pool.close().await;
            return Err(QdbError::InvalidBackup(format!(
                "SQLite integrity check failed: {}",
                integrity_messages.join("; ")
            )));
        }

        let schema_version: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version), 0) FROM _sqlx_migrations WHERE success = 1",
        )
        .fetch_one(&validation_pool)
        .await
        .map_err(|error| {
            QdbError::InvalidBackup(format!("missing QDB migration metadata: {error}"))
        })?;
        validation_pool.close().await;

        let expected_schema_version = sqlx::migrate!("./migrations")
            .iter()
            .last()
            .map(|migration| migration.version)
            .unwrap_or(0);
        if schema_version != expected_schema_version {
            return Err(QdbError::InvalidBackup(format!(
                "schema version {schema_version} does not match required version {expected_schema_version}"
            )));
        }

        let source_options = SqliteConnectOptions::new()
            .filename(&source)
            .create_if_missing(false)
            .foreign_keys(true);
        let source_pool = match SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(source_options)
            .await
        {
            Ok(pool) => pool,
            Err(error) => return Err(QdbError::InvalidBackup(error.to_string())),
        };

        let destination_string = destination.to_string_lossy().into_owned();
        let restore_result = sqlx::query("VACUUM INTO ?")
            .bind(destination_string)
            .execute(&source_pool)
            .await;
        source_pool.close().await;
        restore_result?;

        let restored = match Self::connect(DatabaseConfig::sqlite(destination)).await {
            Ok(database) => database,
            Err(error) => {
                let _ = std::fs::remove_file(destination);
                return Err(error);
            }
        };

        match restored.health_check().await {
            Ok(health) if health.is_ok() && health.schema_version == expected_schema_version => {
                Ok(restored)
            }
            Ok(health) => {
                restored.close().await;
                let _ = std::fs::remove_file(destination);
                Err(QdbError::InvalidBackup(format!(
                    "restored database failed validation: schema version {}, integrity {:?}",
                    health.schema_version, health.integrity_messages
                )))
            }
            Err(error) => {
                restored.close().await;
                let _ = std::fs::remove_file(destination);
                Err(error)
            }
        }
    }

    /// Create a research experiment.
    pub async fn create_experiment(
        &self,
        name: &str,
        description: Option<&str>,
    ) -> Result<Experiment> {
        let now = Utc::now();
        let experiment = Experiment {
            id: Uuid::new_v4().to_string(),
            name: name.to_owned(),
            description: description.map(str::to_owned),
            metadata: Value::Object(Default::default()),
            created_at: now,
            updated_at: now,
        };

        sqlx::query(
            "INSERT INTO experiments (id, name, description, metadata_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&experiment.id)
        .bind(&experiment.name)
        .bind(&experiment.description)
        .bind(serde_json::to_string(&experiment.metadata)?)
        .bind(now.to_rfc3339())
        .bind(now.to_rfc3339())
        .execute(&self.pool)
        .await?;

        Ok(experiment)
    }

    /// Create a new execution run under an existing experiment.
    pub async fn create_run(&self, experiment_id: &str, config: Option<&Value>) -> Result<Run> {
        let now = Utc::now();
        let config = config
            .cloned()
            .unwrap_or_else(|| Value::Object(Default::default()));
        let run = Run {
            id: Uuid::new_v4().to_string(),
            experiment_id: experiment_id.to_owned(),
            status: RunStatus::Running,
            config: config.clone(),
            started_at: now,
            completed_at: None,
        };

        sqlx::query(
            "INSERT INTO runs (id, experiment_id, status, config_json, started_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&run.id)
        .bind(&run.experiment_id)
        .bind(run.status.as_str())
        .bind(serde_json::to_string(&config)?)
        .bind(now.to_rfc3339())
        .execute(&self.pool)
        .await?;

        Ok(run)
    }

    /// Append an event to a run's ordered history.
    pub async fn append_event(
        &self,
        run_id: &str,
        event_type: &str,
        payload: Option<&Value>,
    ) -> Result<Event> {
        let id = Uuid::new_v4().to_string();
        let now = Utc::now();
        let payload = payload.cloned().unwrap_or(Value::Null);
        let encoded = serde_json::to_string(&payload)?;
        let mut tx = self.pool.begin().await?;

        let row = sqlx::query(
            "INSERT INTO events (id, run_id, event_type, payload_json, occurred_at) VALUES (?, ?, ?, ?, ?) RETURNING sequence",
        )
        .bind(&id)
        .bind(run_id)
        .bind(event_type)
        .bind(encoded)
        .bind(now.to_rfc3339())
        .fetch_one(&mut *tx)
        .await?;

        let sequence: i64 = sqlx::Row::try_get(&row, "sequence")?;
        tx.commit().await?;

        Ok(Event {
            id,
            run_id: run_id.to_owned(),
            sequence,
            event_type: event_type.to_owned(),
            payload,
            occurred_at: now,
        })
    }

    /// Store a named JSON result. Existing records are never overwritten.
    pub async fn store_result(
        &self,
        run_id: &str,
        name: &str,
        payload: &Value,
    ) -> Result<ResultRecord> {
        let record = ResultRecord {
            id: Uuid::new_v4().to_string(),
            run_id: run_id.to_owned(),
            name: name.to_owned(),
            payload: payload.clone(),
            created_at: Utc::now(),
        };
        sqlx::query(
            "INSERT INTO results (id, run_id, name, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&record.id)
        .bind(run_id)
        .bind(name)
        .bind(serde_json::to_string(payload)?)
        .bind(record.created_at.to_rfc3339())
        .execute(&self.pool)
        .await?;
        Ok(record)
    }

    /// Store a QReport document without interpreting or rendering it.
    pub async fn store_report(
        &self,
        run_id: &str,
        schema_id: &str,
        schema_version: u32,
        format: &str,
        document: &Value,
    ) -> Result<ReportRecord> {
        let record = ReportRecord {
            id: Uuid::new_v4().to_string(),
            run_id: run_id.to_owned(),
            schema_id: schema_id.to_owned(),
            schema_version,
            format: format.to_owned(),
            document: document.clone(),
            created_at: Utc::now(),
        };
        sqlx::query(
            "INSERT INTO reports (id, run_id, schema_id, schema_version, format, document_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&record.id)
        .bind(run_id)
        .bind(schema_id)
        .bind(i64::from(schema_version))
        .bind(format)
        .bind(serde_json::to_string(document)?)
        .bind(record.created_at.to_rfc3339())
        .execute(&self.pool)
        .await?;
        Ok(record)
    }

    /// Store an opaque artifact payload and return its metadata.
    pub async fn store_artifact(
        &self,
        run_id: &str,
        name: &str,
        media_type: &str,
        checksum: Option<&str>,
        data: &[u8],
    ) -> Result<ArtifactRecord> {
        let size_bytes =
            i64::try_from(data.len()).map_err(|_| QdbError::ArtifactTooLarge(data.len()))?;
        let record = ArtifactRecord {
            id: Uuid::new_v4().to_string(),
            run_id: run_id.to_owned(),
            name: name.to_owned(),
            media_type: media_type.to_owned(),
            checksum: checksum.map(str::to_owned),
            size_bytes: data.len(),
            created_at: Utc::now(),
        };
        sqlx::query(
            "INSERT INTO artifacts (id, run_id, name, media_type, checksum, data, size_bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&record.id)
        .bind(run_id)
        .bind(name)
        .bind(media_type)
        .bind(&record.checksum)
        .bind(data)
        .bind(size_bytes)
        .bind(record.created_at.to_rfc3339())
        .execute(&self.pool)
        .await?;
        Ok(record)
    }

    /// Store an artifact and calculate its canonical SHA-256 checksum.
    pub async fn store_artifact_with_sha256(
        &self,
        run_id: &str,
        name: &str,
        media_type: &str,
        data: &[u8],
    ) -> Result<ArtifactRecord> {
        let checksum = format!("sha256:{:x}", Sha256::digest(data));
        self.store_artifact(run_id, name, media_type, Some(&checksum), data)
            .await
    }

    /// Mark a run as completed without changing its previously stored records.
    pub async fn complete_run(&self, run_id: &str) -> Result<()> {
        self.finish_run(run_id, RunStatus::Completed).await
    }

    /// Mark a run as failed.
    pub async fn fail_run(&self, run_id: &str) -> Result<()> {
        self.finish_run(run_id, RunStatus::Failed).await
    }

    async fn finish_run(&self, run_id: &str, status: RunStatus) -> Result<()> {
        let now = Utc::now();
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "UPDATE runs SET status = ?, completed_at = ? WHERE id = ? AND status = 'running'",
        )
        .bind(status.as_str())
        .bind(now.to_rfc3339())
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

        if result.rows_affected() == 0 {
            let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM runs WHERE id = ?")
                .bind(run_id)
                .fetch_one(&mut *tx)
                .await?;
            return if exists == 0 {
                Err(QdbError::RunNotFound(run_id.to_owned()))
            } else {
                Err(QdbError::RunNotRunning(run_id.to_owned()))
            };
        }

        let event_type = format!("run.{}", status.as_str());
        let payload = serde_json::json!({ "status": status });
        sqlx::query(
            "INSERT INTO events (id, run_id, event_type, payload_json, occurred_at) VALUES (?, ?, ?, ?, ?)",
        )
        .bind(Uuid::new_v4().to_string())
        .bind(run_id)
        .bind(event_type)
        .bind(serde_json::to_string(&payload)?)
        .bind(now.to_rfc3339())
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Retrieve the ordered event history for a run.
    pub async fn events(&self, run_id: &str) -> Result<Vec<Event>> {
        let rows = sqlx::query(
            "SELECT id, run_id, sequence, event_type, payload_json, occurred_at FROM events WHERE run_id = ? ORDER BY sequence",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await?;

        rows.into_iter()
            .map(|row| {
                let occurred_at: String = sqlx::Row::try_get(&row, "occurred_at")?;
                let payload: String = sqlx::Row::try_get(&row, "payload_json")?;
                Ok(Event {
                    id: sqlx::Row::try_get(&row, "id")?,
                    run_id: sqlx::Row::try_get(&row, "run_id")?,
                    sequence: sqlx::Row::try_get(&row, "sequence")?,
                    event_type: sqlx::Row::try_get(&row, "event_type")?,
                    payload: serde_json::from_str(&payload)?,
                    occurred_at: DateTime::parse_from_rfc3339(&occurred_at)
                        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?
                        .with_timezone(&Utc),
                })
            })
            .collect::<std::result::Result<Vec<_>, QdbError>>()
    }

    /// Import a versioned experiment export atomically.
    ///
    /// Existing identifiers are preserved. Importing into a database that
    /// already contains any of those identifiers fails and rolls back entirely.
    /// Event sequence numbers are regenerated in exported order because they
    /// are database-local ordering keys.
    pub async fn import_experiment(&self, export: &ExperimentExport) -> Result<Experiment> {
        if export.format != "quosep.qdb.experiment" {
            return Err(QdbError::InvalidExport(format!(
                "unsupported format '{}'",
                export.format
            )));
        }
        if export.version != 1 {
            return Err(QdbError::InvalidExport(format!(
                "unsupported version {}",
                export.version
            )));
        }

        let mut tx = self.pool.begin().await?;
        let experiment = &export.experiment;
        sqlx::query(
            "INSERT INTO experiments (id, name, description, metadata_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&experiment.id)
        .bind(&experiment.name)
        .bind(&experiment.description)
        .bind(serde_json::to_string(&experiment.metadata)?)
        .bind(experiment.created_at.to_rfc3339())
        .bind(experiment.updated_at.to_rfc3339())
        .execute(&mut *tx)
        .await?;

        for run_export in &export.runs {
            let run = &run_export.run;
            if run.experiment_id != experiment.id {
                return Err(QdbError::InvalidExport(format!(
                    "run '{}' references a different experiment",
                    run.id
                )));
            }
            sqlx::query(
                "INSERT INTO runs (id, experiment_id, status, config_json, started_at, completed_at) VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(&run.id)
            .bind(&run.experiment_id)
            .bind(run.status.as_str())
            .bind(serde_json::to_string(&run.config)?)
            .bind(run.started_at.to_rfc3339())
            .bind(run.completed_at.map(|value| value.to_rfc3339()))
            .execute(&mut *tx)
            .await?;

            for event in &run_export.events {
                if event.run_id != run.id {
                    return Err(QdbError::InvalidExport(format!(
                        "event '{}' references a different run",
                        event.id
                    )));
                }
                sqlx::query(
                    "INSERT INTO events (id, run_id, event_type, payload_json, occurred_at) VALUES (?, ?, ?, ?, ?)",
                )
                .bind(&event.id)
                .bind(&event.run_id)
                .bind(&event.event_type)
                .bind(serde_json::to_string(&event.payload)?)
                .bind(event.occurred_at.to_rfc3339())
                .execute(&mut *tx)
                .await?;
            }

            for result in &run_export.results {
                if result.run_id != run.id {
                    return Err(QdbError::InvalidExport(format!(
                        "result '{}' references a different run",
                        result.id
                    )));
                }
                sqlx::query(
                    "INSERT INTO results (id, run_id, name, payload_json, created_at) VALUES (?, ?, ?, ?, ?)",
                )
                .bind(&result.id)
                .bind(&result.run_id)
                .bind(&result.name)
                .bind(serde_json::to_string(&result.payload)?)
                .bind(result.created_at.to_rfc3339())
                .execute(&mut *tx)
                .await?;
            }

            for report in &run_export.reports {
                if report.run_id != run.id {
                    return Err(QdbError::InvalidExport(format!(
                        "report '{}' references a different run",
                        report.id
                    )));
                }
                sqlx::query(
                    "INSERT INTO reports (id, run_id, schema_id, schema_version, format, document_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(&report.id)
                .bind(&report.run_id)
                .bind(&report.schema_id)
                .bind(i64::from(report.schema_version))
                .bind(&report.format)
                .bind(serde_json::to_string(&report.document)?)
                .bind(report.created_at.to_rfc3339())
                .execute(&mut *tx)
                .await?;
            }

            for artifact_export in &run_export.artifacts {
                let artifact = &artifact_export.artifact;
                if artifact.run_id != run.id {
                    return Err(QdbError::InvalidExport(format!(
                        "artifact '{}' references a different run",
                        artifact.id
                    )));
                }
                let data = BASE64
                    .decode(&artifact_export.data_base64)
                    .map_err(|error| {
                        QdbError::InvalidExport(format!(
                            "artifact '{}' has invalid base64 data: {error}",
                            artifact.id
                        ))
                    })?;
                if data.len() != artifact.size_bytes {
                    return Err(QdbError::InvalidExport(format!(
                        "artifact '{}' byte length does not match its metadata",
                        artifact.id
                    )));
                }
                let size_bytes = i64::try_from(artifact.size_bytes).map_err(|_| {
                    QdbError::InvalidExport(format!(
                        "artifact '{}' is too large for the database",
                        artifact.id
                    ))
                })?;
                if let Some(expected) = artifact
                    .checksum
                    .as_deref()
                    .and_then(|value| value.strip_prefix("sha256:"))
                {
                    if format!("{:x}", Sha256::digest(&data)) != expected {
                        return Err(QdbError::InvalidExport(format!(
                            "artifact '{}' SHA-256 checksum mismatch",
                            artifact.id
                        )));
                    }
                }
                sqlx::query(
                    "INSERT INTO artifacts (id, run_id, name, media_type, checksum, data, size_bytes, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(&artifact.id)
                .bind(&artifact.run_id)
                .bind(&artifact.name)
                .bind(&artifact.media_type)
                .bind(&artifact.checksum)
                .bind(data)
                .bind(size_bytes)
                .bind(artifact.created_at.to_rfc3339())
                .execute(&mut *tx)
                .await?;
            }
        }

        tx.commit().await?;
        Ok(experiment.clone())
    }

    /// Parse and import a JSON-encoded experiment export atomically.
    pub async fn import_experiment_json(&self, json: &str) -> Result<Experiment> {
        let export: ExperimentExport = serde_json::from_str(json)?;
        self.import_experiment(&export).await
    }

    /// Export an experiment as a versioned, JSON-compatible document.
    ///
    /// Unlike an ExperimentSnapshot, this includes artifact bytes encoded as
    /// standard base64 so the export is self-contained and portable. Metadata
    /// and artifact bytes are read in one transaction.
    pub async fn export_experiment(&self, experiment_id: &str) -> Result<ExperimentExport> {
        let mut tx = self.pool.begin().await?;
        let snapshot = Self::load_experiment_snapshot(&mut tx, experiment_id).await?;
        let mut runs = Vec::with_capacity(snapshot.runs.len());

        for run_snapshot in snapshot.runs {
            let mut artifacts = Vec::with_capacity(run_snapshot.artifacts.len());
            for artifact in run_snapshot.artifacts {
                let data: Vec<u8> = sqlx::query_scalar("SELECT data FROM artifacts WHERE id = ?")
                    .bind(&artifact.id)
                    .fetch_one(&mut *tx)
                    .await?;
                artifacts.push(ArtifactExport {
                    artifact,
                    data_base64: BASE64.encode(data),
                });
            }

            runs.push(RunExport {
                run: run_snapshot.run,
                events: run_snapshot.events,
                results: run_snapshot.results,
                reports: run_snapshot.reports,
                artifacts,
            });
        }

        tx.commit().await?;
        Ok(ExperimentExport {
            format: "quosep.qdb.experiment".to_owned(),
            version: 1,
            exported_at: Utc::now(),
            experiment: snapshot.experiment,
            runs,
        })
    }

    /// Export an experiment as pretty-printed JSON.
    pub async fn export_experiment_json(&self, experiment_id: &str) -> Result<String> {
        Ok(serde_json::to_string_pretty(
            &self.export_experiment(experiment_id).await?,
        )?)
    }

    /// Retrieve an experiment and all records belonging to its runs.
    ///
    /// All reads use one SQLite transaction for a consistent point-in-time view.
    /// Runs are newest first; records within each run retain their normal
    /// chronological ordering. Artifact bytes are not loaded.
    pub async fn experiment_snapshot(&self, experiment_id: &str) -> Result<ExperimentSnapshot> {
        let mut tx = self.pool.begin().await?;
        let snapshot = Self::load_experiment_snapshot(&mut tx, experiment_id).await?;
        tx.commit().await?;
        Ok(snapshot)
    }

    async fn load_experiment_snapshot(
        tx: &mut Transaction<'_, Sqlite>,
        experiment_id: &str,
    ) -> Result<ExperimentSnapshot> {
        let experiment_row = sqlx::query(
            "SELECT id, name, description, metadata_json, created_at, updated_at FROM experiments WHERE id = ?",
        )
        .bind(experiment_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| QdbError::ExperimentNotFound(experiment_id.to_owned()))?;
        let experiment = experiment_from_row(&experiment_row)?;

        let run_rows = sqlx::query(
            "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE experiment_id = ? ORDER BY started_at DESC, id",
        )
        .bind(experiment_id)
        .fetch_all(&mut **tx)
        .await?;
        let runs = run_rows
            .iter()
            .map(run_from_row)
            .collect::<Result<Vec<_>>>()?;
        let mut run_snapshots = Vec::with_capacity(runs.len());

        for run in runs {
            let event_rows = sqlx::query(
                "SELECT id, run_id, sequence, event_type, payload_json, occurred_at FROM events WHERE run_id = ? ORDER BY sequence",
            )
            .bind(&run.id)
            .fetch_all(&mut **tx)
            .await?;
            let events = event_rows
                .iter()
                .map(|row| {
                    let occurred_at: String = sqlx::Row::try_get(row, "occurred_at")?;
                    let payload: String = sqlx::Row::try_get(row, "payload_json")?;
                    Ok(Event {
                        id: sqlx::Row::try_get(row, "id")?,
                        run_id: sqlx::Row::try_get(row, "run_id")?,
                        sequence: sqlx::Row::try_get(row, "sequence")?,
                        event_type: sqlx::Row::try_get(row, "event_type")?,
                        payload: serde_json::from_str(&payload)?,
                        occurred_at: parse_timestamp(&occurred_at)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;

            let result_rows = sqlx::query(
                "SELECT id, run_id, name, payload_json, created_at FROM results WHERE run_id = ? ORDER BY created_at, id",
            )
            .bind(&run.id)
            .fetch_all(&mut **tx)
            .await?;
            let results = result_rows
                .iter()
                .map(result_from_row)
                .collect::<Result<Vec<_>>>()?;

            let report_rows = sqlx::query(
                "SELECT id, run_id, schema_id, schema_version, format, document_json, created_at FROM reports WHERE run_id = ? ORDER BY created_at, id",
            )
            .bind(&run.id)
            .fetch_all(&mut **tx)
            .await?;
            let reports = report_rows
                .iter()
                .map(report_from_row)
                .collect::<Result<Vec<_>>>()?;

            let artifact_rows = sqlx::query(
                "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE run_id = ? ORDER BY created_at, id",
            )
            .bind(&run.id)
            .fetch_all(&mut **tx)
            .await?;
            let artifacts = artifact_rows
                .iter()
                .map(artifact_from_row)
                .collect::<Result<Vec<_>>>()?;

            run_snapshots.push(RunSnapshot {
                run,
                events,
                results,
                reports,
                artifacts,
            });
        }

        Ok(ExperimentSnapshot {
            experiment,
            runs: run_snapshots,
        })
    }

    /// Retrieve an experiment by its identifier.
    pub async fn experiment(&self, experiment_id: &str) -> Result<Experiment> {
        let row = sqlx::query(
            "SELECT id, name, description, metadata_json, created_at, updated_at FROM experiments WHERE id = ?",
        )
        .bind(experiment_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| QdbError::ExperimentNotFound(experiment_id.to_owned()))?;
        experiment_from_row(&row)
    }

    /// List experiments in creation order, newest first.
    pub async fn experiments(&self, limit: u32, offset: u32) -> Result<Vec<Experiment>> {
        let rows = sqlx::query(
            "SELECT id, name, description, metadata_json, created_at, updated_at FROM experiments ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
        )
        .bind(i64::from(limit.max(1)))
        .bind(i64::from(offset))
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(experiment_from_row).collect()
    }

    /// Search experiments by a case-insensitive substring of their name.
    ///
    /// An empty query matches every experiment. Results are newest first.
    pub async fn search_experiments(
        &self,
        name_query: &str,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<Experiment>> {
        let escaped = name_query
            .replace('!', "!!")
            .replace('%', "!%")
            .replace('_', "!_");
        let pattern = format!("%{}%", escaped);
        let rows = sqlx::query(
            "SELECT id, name, description, metadata_json, created_at, updated_at FROM experiments WHERE name LIKE ? ESCAPE '!' COLLATE NOCASE ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
        )
        .bind(pattern)
        .bind(i64::from(limit.max(1)))
        .bind(i64::from(offset))
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(experiment_from_row).collect()
    }

    /// Retrieve a run by its identifier.
    pub async fn run(&self, run_id: &str) -> Result<Run> {
        let row = sqlx::query(
            "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE id = ?",
        )
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| QdbError::RunNotFound(run_id.to_owned()))?;
        run_from_row(&row)
    }

    /// List runs belonging to an experiment, newest first.
    pub async fn runs(&self, experiment_id: &str, limit: u32, offset: u32) -> Result<Vec<Run>> {
        let rows = sqlx::query(
            "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE experiment_id = ? ORDER BY started_at DESC, id LIMIT ? OFFSET ?",
        )
        .bind(experiment_id)
        .bind(i64::from(limit.max(1)))
        .bind(i64::from(offset))
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(run_from_row).collect()
    }

    /// List runs for an experiment, optionally restricted to one status.
    ///
    /// Results are newest first. Pass `None` to include every status.
    pub async fn runs_with_status(
        &self,
        experiment_id: &str,
        status: Option<RunStatus>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<Run>> {
        let rows = match status {
            Some(status) => {
                sqlx::query(
                    "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE experiment_id = ? AND status = ? ORDER BY started_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(experiment_id)
                .bind(status.as_str())
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE experiment_id = ? ORDER BY started_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(experiment_id)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
        };

        rows.iter().map(run_from_row).collect()
    }

    /// Retrieve all JSON results for a run, oldest first.
    pub async fn results(&self, run_id: &str) -> Result<Vec<ResultRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, name, payload_json, created_at FROM results WHERE run_id = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(result_from_row).collect()
    }

    /// Retrieve result records with an exact name match, oldest first.
    pub async fn results_named(&self, run_id: &str, name: &str) -> Result<Vec<ResultRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, name, payload_json, created_at FROM results WHERE run_id = ? AND name = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .bind(name)
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(result_from_row).collect()
    }

    /// Retrieve all report documents for a run, oldest first.
    pub async fn reports(&self, run_id: &str) -> Result<Vec<ReportRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, schema_id, schema_version, format, document_json, created_at FROM reports WHERE run_id = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(report_from_row).collect()
    }

    /// Search reports across all runs by optional schema ID and format.
    ///
    /// Results are newest first. Pass `None` for either filter to ignore it.
    pub async fn search_reports(
        &self,
        schema_id: Option<&str>,
        format: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ReportRecord>> {
        let rows = match (schema_id, format) {
            (Some(schema_id), Some(format)) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, schema_version, format, document_json, created_at FROM reports WHERE schema_id = ? AND format = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(schema_id)
                .bind(format)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            (Some(schema_id), None) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, schema_version, format, document_json, created_at FROM reports WHERE schema_id = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(schema_id)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            (None, Some(format)) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, schema_version, format, document_json, created_at FROM reports WHERE format = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(format)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            (None, None) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, schema_version, format, document_json, created_at FROM reports ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
        };

        rows.iter().map(report_from_row).collect()
    }

    /// List artifact metadata for a run without loading artifact bytes.
    pub async fn artifacts(&self, run_id: &str) -> Result<Vec<ArtifactRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE run_id = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(artifact_from_row).collect()
    }

    /// Search artifact metadata across all runs.
    ///
    /// The name filter is a case-insensitive literal substring; media type is an
    /// exact match. Results are newest first. Pass `None` to ignore a filter.
    pub async fn search_artifacts(
        &self,
        name_query: Option<&str>,
        media_type: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ArtifactRecord>> {
        let escaped = name_query.map(|query| {
            query
                .replace('!', "!!")
                .replace('%', "!%")
                .replace('_', "!_")
        });
        let pattern = escaped.map(|query| format!("%{query}%"));
        let rows = match (pattern, media_type) {
            (Some(pattern), Some(media_type)) => {
                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE name LIKE ? ESCAPE '!' COLLATE NOCASE AND media_type = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(pattern)
                .bind(media_type)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            (Some(pattern), None) => {
                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE name LIKE ? ESCAPE '!' COLLATE NOCASE ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(pattern)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            (None, Some(media_type)) => {
                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE media_type = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(media_type)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
            (None, None) => {                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(&self.pool)
                .await?
            }
        };

        rows.iter().map(artifact_from_row).collect()
    }

    /// Check an artifact's byte length and, when available, its SHA-256 checksum.
    ///
    /// Checksums use the canonical `sha256:<lowercase-hex>` representation.
    /// A missing or non-SHA-256 checksum is reported as `None`, not as a failure.
    pub async fn verify_artifact(&self, artifact_id: &str) -> Result<ArtifactIntegrity> {
        let row = sqlx::query("SELECT checksum, size_bytes, data FROM artifacts WHERE id = ?")
            .bind(artifact_id)
            .fetch_one(&self.pool)
            .await?;
        let checksum: Option<String> = sqlx::Row::try_get(&row, "checksum")?;
        let stored_size: i64 = sqlx::Row::try_get(&row, "size_bytes")?;
        let data: Vec<u8> = sqlx::Row::try_get(&row, "data")?;
        let checksum_matches = checksum
            .as_deref()
            .and_then(|value| value.strip_prefix("sha256:"))
            .map(|expected| format!("{:x}", Sha256::digest(&data)) == expected);

        Ok(ArtifactIntegrity {
            artifact_id: artifact_id.to_owned(),
            size_matches: usize::try_from(stored_size).ok() == Some(data.len()),
            checksum_matches,
        })
    }
    /// Mark a running run as cancelled.
    pub async fn cancel_run(&self, run_id: &str) -> Result<()> {
        self.finish_run(run_id, RunStatus::Cancelled).await
    }

    /// Retrieve the JSON payload of a stored artifact.
    pub async fn artifact_data(&self, artifact_id: &str) -> Result<Vec<u8>> {
        let row = sqlx::query("SELECT data FROM artifacts WHERE id = ?")
            .bind(artifact_id)
            .fetch_one(&self.pool)
            .await?;
        Ok(sqlx::Row::try_get(&row, "data")?)
    }
}

fn validate_new_backup_destination(destination: &Path) -> Result<()> {
    if destination.as_os_str().is_empty() || destination.file_name().is_none() {
        return Err(QdbError::InvalidBackupPath(
            "destination must name a file".to_owned(),
        ));
    }

    match std::fs::symlink_metadata(destination) {
        Ok(_) => Err(QdbError::InvalidBackupPath(format!(
            "{} already exists",
            destination.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(QdbError::InvalidBackupPath(format!(
            "cannot inspect {}: {error}",
            destination.display()
        ))),
    }
}

fn parse_timestamp(value: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(value)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?
        .with_timezone(&Utc))
}

fn experiment_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<Experiment> {
    Ok(Experiment {
        id: sqlx::Row::try_get(row, "id")?,
        name: sqlx::Row::try_get(row, "name")?,
        description: sqlx::Row::try_get(row, "description")?,
        metadata: serde_json::from_str(&sqlx::Row::try_get::<String, _>(row, "metadata_json")?)?,
        created_at: parse_timestamp(&sqlx::Row::try_get::<String, _>(row, "created_at")?)?,
        updated_at: parse_timestamp(&sqlx::Row::try_get::<String, _>(row, "updated_at")?)?,
    })
}

fn run_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<Run> {
    let status: String = sqlx::Row::try_get(row, "status")?;
    let status = match status.as_str() {
        "running" => RunStatus::Running,
        "completed" => RunStatus::Completed,
        "failed" => RunStatus::Failed,
        "cancelled" => RunStatus::Cancelled,
        _ => {
            return Err(QdbError::Database(sqlx::Error::Decode(Box::new(
                std::io::Error::other("unknown run status"),
            ))))
        }
    };
    let completed_at: Option<String> = sqlx::Row::try_get(row, "completed_at")?;
    Ok(Run {
        id: sqlx::Row::try_get(row, "id")?,
        experiment_id: sqlx::Row::try_get(row, "experiment_id")?,
        status,
        config: serde_json::from_str(&sqlx::Row::try_get::<String, _>(row, "config_json")?)?,
        started_at: parse_timestamp(&sqlx::Row::try_get::<String, _>(row, "started_at")?)?,
        completed_at: completed_at.as_deref().map(parse_timestamp).transpose()?,
    })
}

fn result_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ResultRecord> {
    Ok(ResultRecord {
        id: sqlx::Row::try_get(row, "id")?,
        run_id: sqlx::Row::try_get(row, "run_id")?,
        name: sqlx::Row::try_get(row, "name")?,
        payload: serde_json::from_str(&sqlx::Row::try_get::<String, _>(row, "payload_json")?)?,
        created_at: parse_timestamp(&sqlx::Row::try_get::<String, _>(row, "created_at")?)?,
    })
}

fn report_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ReportRecord> {
    Ok(ReportRecord {
        id: sqlx::Row::try_get(row, "id")?,
        run_id: sqlx::Row::try_get(row, "run_id")?,
        schema_id: sqlx::Row::try_get(row, "schema_id")?,
        schema_version: u32::try_from(sqlx::Row::try_get::<i64, _>(row, "schema_version")?)
            .map_err(|error| QdbError::Database(sqlx::Error::Decode(Box::new(error))))?,
        format: sqlx::Row::try_get(row, "format")?,
        document: serde_json::from_str(&sqlx::Row::try_get::<String, _>(row, "document_json")?)?,
        created_at: parse_timestamp(&sqlx::Row::try_get::<String, _>(row, "created_at")?)?,
    })
}

fn artifact_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<ArtifactRecord> {
    Ok(ArtifactRecord {
        id: sqlx::Row::try_get(row, "id")?,
        run_id: sqlx::Row::try_get(row, "run_id")?,
        name: sqlx::Row::try_get(row, "name")?,
        media_type: sqlx::Row::try_get(row, "media_type")?,
        checksum: sqlx::Row::try_get(row, "checksum")?,
        size_bytes: usize::try_from(sqlx::Row::try_get::<i64, _>(row, "size_bytes")?)
            .map_err(|error| QdbError::Database(sqlx::Error::Decode(Box::new(error))))?,
        created_at: parse_timestamp(&sqlx::Row::try_get::<String, _>(row, "created_at")?)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn creates_consistent_sqlite_backup_and_rejects_existing_destination() {
        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("source.db");
        let backup_path = directory.path().join("backup.db");
        let db = Database::connect(DatabaseConfig::sqlite(&database_path))
            .await
            .unwrap();

        let experiment = db
            .create_experiment("Backup test", Some("WAL snapshot"))
            .await
            .unwrap();
        let run = db.create_run(&experiment.id, None).await.unwrap();
        db.store_result(&run.id, "answer", &serde_json::json!({"value": 42}))
            .await
            .unwrap();
        db.store_artifact_with_sha256(
            &run.id,
            "payload.bin",
            "application/octet-stream",
            b"backup payload",
        )
        .await
        .unwrap();

        db.backup_to(&backup_path).await.unwrap();

        let backup = Database::connect(DatabaseConfig::sqlite(&backup_path))
            .await
            .unwrap();
        let restored_experiment = backup.experiment(&experiment.id).await.unwrap();
        assert_eq!(restored_experiment, experiment);
        assert_eq!(
            backup.results(&run.id).await.unwrap()[0].payload["value"],
            42
        );
        let artifact = backup.artifacts(&run.id).await.unwrap().remove(0);
        assert_eq!(
            backup.artifact_data(&artifact.id).await.unwrap(),
            b"backup payload"
        );
        assert!(backup.health_check().await.unwrap().is_ok());

        assert!(matches!(
            db.backup_to(&backup_path).await,
            Err(QdbError::InvalidBackupPath(_))
        ));
        assert!(matches!(
            db.backup_to(&database_path).await,
            Err(QdbError::InvalidBackupPath(_))
        ));

        backup.close().await;
        db.close().await;
    }

    #[tokio::test]
    async fn restores_valid_backup_and_rejects_invalid_or_existing_destinations() {
        let directory = tempfile::tempdir().unwrap();
        let source_path = directory.path().join("source.db");
        let backup_path = directory.path().join("backup.db");
        let restored_path = directory.path().join("restored.db");
        let invalid_path = directory.path().join("invalid.db");
        let invalid_destination = directory.path().join("must-not-exist.db");

        let db = Database::connect(DatabaseConfig::sqlite(&source_path))
            .await
            .unwrap();
        let experiment = db
            .create_experiment("Restore test", Some("Validate backup restore"))
            .await
            .unwrap();
        let run = db.create_run(&experiment.id, None).await.unwrap();
        db.append_event(&run.id, "restore.test", None)
            .await
            .unwrap();
        db.store_result(&run.id, "answer", &serde_json::json!({"value": 42}))
            .await
            .unwrap();
        db.store_artifact_with_sha256(
            &run.id,
            "payload.bin",
            "application/octet-stream",
            b"restored payload",
        )
        .await
        .unwrap();
        db.backup_to(&backup_path).await.unwrap();
        db.close().await;

        let restored = Database::restore_from_backup(&backup_path, &restored_path)
            .await
            .unwrap();
        assert_eq!(
            restored.experiment(&experiment.id).await.unwrap(),
            experiment
        );
        assert_eq!(restored.events(&run.id).await.unwrap().len(), 1);
        assert_eq!(
            restored.results(&run.id).await.unwrap()[0].payload["value"],
            42
        );
        let artifact = restored.artifacts(&run.id).await.unwrap().remove(0);
        assert_eq!(
            restored.artifact_data(&artifact.id).await.unwrap(),
            b"restored payload"
        );
        assert!(restored.health_check().await.unwrap().is_ok());

        assert!(matches!(
            Database::restore_from_backup(&backup_path, &restored_path).await,
            Err(QdbError::InvalidBackupPath(_))
        ));

        std::fs::write(&invalid_path, b"not a SQLite database").unwrap();
        assert!(matches!(
            Database::restore_from_backup(&invalid_path, &invalid_destination).await,
            Err(QdbError::InvalidBackup(_))
        ));
        assert!(!invalid_destination.exists());

        restored.close().await;
    }

    #[tokio::test]
    async fn checkpoints_wal_and_keeps_database_healthy() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(DatabaseConfig::sqlite(directory.path().join("checkpoint.db")))
            .await
            .unwrap();

        let experiment = db
            .create_experiment("Checkpoint test", None)
            .await
            .unwrap();
        let run = db.create_run(&experiment.id, None).await.unwrap();
        db.append_event(&run.id, "checkpoint.test", None)
            .await
            .unwrap();

        let result = db
            .checkpoint_wal(WalCheckpointMode::Passive)
            .await
            .unwrap();
        assert!(result.log_frames >= 0);
        assert!(result.checkpointed_frames >= 0);
        assert!(result.checkpointed_frames <= result.log_frames);
        assert!(db.health_check().await.unwrap().is_ok());

        db.close().await;
    }

    #[tokio::test]
    async fn reports_database_health_and_schema_version() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(DatabaseConfig::sqlite(directory.path().join("health.db")))
            .await
            .unwrap();

        let health = db.health_check().await.unwrap();
        assert!(health.is_ok(), "{:?}", health.integrity_messages);
        assert_eq!(health.schema_version, 2);
        assert_eq!(health.integrity_messages, vec!["ok"]);

        db.close().await;
    }

    #[tokio::test]
    async fn persists_run_history_results_reports_and_artifacts() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::connect(DatabaseConfig::sqlite(directory.path().join("test.db")))
            .await
            .unwrap();

        let experiment = db
            .create_experiment("Bell state", Some("A persistence test"))
            .await
            .unwrap();
        let run = db.create_run(&experiment.id, None).await.unwrap();
        let event = db
            .append_event(&run.id, "execution.started", None)
            .await
            .unwrap();
        assert_eq!(event.sequence, 1);

        let result = serde_json::json!({"probabilities": {"00": 0.5, "11": 0.5}});
        db.store_result(&run.id, "measurement", &result)
            .await
            .unwrap();

        let report = serde_json::json!({"schema": "quosep.qreport", "version": 1});
        db.store_report(&run.id, "quosep.qreport", 1, "json", &report)
            .await
            .unwrap();

        let bytes = b"artifact bytes";
        let artifact = db
            .store_artifact_with_sha256(&run.id, "trace.bin", "application/octet-stream", bytes)
            .await
            .unwrap();
        assert_eq!(db.artifact_data(&artifact.id).await.unwrap(), bytes);
        let integrity = db.verify_artifact(&artifact.id).await.unwrap();
        assert!(integrity.size_matches);
        assert_eq!(integrity.checksum_matches, Some(true));
        sqlx::query("UPDATE artifacts SET size_bytes = size_bytes + 1 WHERE id = ?")
            .bind(&artifact.id)
            .execute(&db.pool)
            .await
            .unwrap();
        let tampered_integrity = db.verify_artifact(&artifact.id).await.unwrap();
        assert!(!tampered_integrity.size_matches);
        sqlx::query("UPDATE artifacts SET size_bytes = size_bytes - 1 WHERE id = ?")
            .bind(&artifact.id)
            .execute(&db.pool)
            .await
            .unwrap();
        assert_eq!(
            db.search_artifacts(Some("TRACE"), Some("application/octet-stream"), 10, 0)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(db
            .search_artifacts(Some("missing"), None, 10, 0)
            .await
            .unwrap()
            .is_empty());

        let loaded_experiment = db.experiment(&experiment.id).await.unwrap();
        assert_eq!(loaded_experiment.name, "Bell state");
        assert_eq!(db.experiments(10, 0).await.unwrap().len(), 1);
        assert_eq!(db.run(&run.id).await.unwrap().experiment_id, experiment.id);
        assert_eq!(db.runs(&experiment.id, 10, 0).await.unwrap().len(), 1);
        assert_eq!(db.results(&run.id).await.unwrap().len(), 1);
        assert_eq!(db.reports(&run.id).await.unwrap().len(), 1);
        assert_eq!(
            db.search_reports(Some("quosep.qreport"), Some("json"), 10, 0)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            db.search_reports(Some("other.schema"), None, 10, 0)
                .await
                .unwrap()
                .len(),
            0
        );
        assert_eq!(
            db.artifacts(&run.id).await.unwrap()[0].size_bytes,
            bytes.len()
        );

        assert_eq!(db.search_experiments("bell", 10, 0).await.unwrap().len(), 1);
        assert_eq!(
            db.runs_with_status(&experiment.id, Some(RunStatus::Running), 10, 0)
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            db.results_named(&run.id, "measurement")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(db
            .results_named(&run.id, "missing")
            .await
            .unwrap()
            .is_empty());

        db.complete_run(&run.id).await.unwrap();
        assert!(matches!(
            db.complete_run(&run.id).await,
            Err(QdbError::RunNotRunning(_))
        ));
        assert_eq!(
            db.runs_with_status(&experiment.id, Some(RunStatus::Completed), 10, 0)
                .await
                .unwrap()
                .len(),
            1
        );
        let events = db.events(&run.id).await.unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event_type, "execution.started");
        assert_eq!(events[1].event_type, "run.completed");
        assert_eq!(db.run(&run.id).await.unwrap().status, RunStatus::Completed);

        let snapshot = db.experiment_snapshot(&experiment.id).await.unwrap();
        assert_eq!(snapshot.experiment.id, experiment.id);
        assert_eq!(snapshot.runs.len(), 1);
        let run_snapshot = &snapshot.runs[0];
        assert_eq!(run_snapshot.run.id, run.id);
        assert_eq!(run_snapshot.events.len(), 2);
        assert_eq!(run_snapshot.results[0].name, "measurement");
        assert_eq!(run_snapshot.reports[0].schema_id, "quosep.qreport");
        assert_eq!(run_snapshot.artifacts[0].id, artifact.id);
        assert_eq!(run_snapshot.artifacts[0].size_bytes, bytes.len());

        let export = db.export_experiment(&experiment.id).await.unwrap();
        assert_eq!(export.format, "quosep.qdb.experiment");
        assert_eq!(export.version, 1);
        assert_eq!(export.runs.len(), 1);
        assert_eq!(
            BASE64
                .decode(&export.runs[0].artifacts[0].data_base64)
                .unwrap(),
            bytes
        );
        let export_json = db.export_experiment_json(&experiment.id).await.unwrap();
        let decoded_export: ExperimentExport = serde_json::from_str(&export_json).unwrap();
        let mut expected_export = export.clone();
        expected_export.exported_at = decoded_export.exported_at;
        assert_eq!(decoded_export, expected_export);

        let import_directory = tempfile::tempdir().unwrap();
        let imported_db = Database::connect(DatabaseConfig::sqlite(
            import_directory.path().join("imported.db"),
        ))
        .await
        .unwrap();
        let imported_experiment = imported_db
            .import_experiment_json(&export_json)
            .await
            .unwrap();
        assert_eq!(imported_experiment.id, experiment.id);
        let imported_snapshot = imported_db
            .experiment_snapshot(&experiment.id)
            .await
            .unwrap();
        let original_snapshot = db.experiment_snapshot(&experiment.id).await.unwrap();
        assert_eq!(imported_snapshot, original_snapshot);
        assert_eq!(
            imported_db.artifact_data(&artifact.id).await.unwrap(),
            bytes
        );
        assert_eq!(
            imported_db.verify_artifact(&artifact.id).await.unwrap(),
            ArtifactIntegrity {
                artifact_id: artifact.id.clone(),
                size_matches: true,
                checksum_matches: Some(true),
            }
        );
        assert!(matches!(
            imported_db.import_experiment(&export).await,
            Err(QdbError::Database(_))
        ));
        imported_db.close().await;

        let invalid_directory = tempfile::tempdir().unwrap();
        let invalid_db = Database::connect(DatabaseConfig::sqlite(
            invalid_directory.path().join("invalid.db"),
        ))
        .await
        .unwrap();
        let mut invalid_export = export.clone();
        invalid_export.runs[0].artifacts[0].data_base64 = BASE64.encode(b"tampered");
        assert!(matches!(
            invalid_db.import_experiment(&invalid_export).await,
            Err(QdbError::InvalidExport(_))
        ));
        assert!(matches!(
            invalid_db.experiment(&experiment.id).await,
            Err(QdbError::ExperimentNotFound(_))
        ));

        let mut unsupported_format = export.clone();
        unsupported_format.format = "other.format".to_owned();
        assert!(matches!(
            invalid_db.import_experiment(&unsupported_format).await,
            Err(QdbError::InvalidExport(_))
        ));

        let mut unsupported_version = export.clone();
        unsupported_version.version = 2;
        assert!(matches!(
            invalid_db.import_experiment(&unsupported_version).await,
            Err(QdbError::InvalidExport(_))
        ));

        let mut mismatched_run = export.clone();
        mismatched_run.runs[0].run.experiment_id = "another-experiment".to_owned();
        assert!(matches!(
            invalid_db.import_experiment(&mismatched_run).await,
            Err(QdbError::InvalidExport(_))
        ));
        assert!(matches!(
            invalid_db.experiment(&experiment.id).await,
            Err(QdbError::ExperimentNotFound(_))
        ));
        invalid_db.close().await;

        let missing_snapshot = db.experiment_snapshot("missing-experiment").await;
        assert!(matches!(
            missing_snapshot,
            Err(QdbError::ExperimentNotFound(_))
        ));
        db.close().await;
    }
}
