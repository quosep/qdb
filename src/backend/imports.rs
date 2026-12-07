//! SQLite import of portable experiment archives.
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use sha2::{Digest, Sha256};

use super::SqliteBackend;
use crate::{Experiment, ExperimentExport, QdbError, Result};

impl SqliteBackend {
    pub(crate) async fn import_experiment(&self, export: &ExperimentExport) -> Result<Experiment> {
        if export.format != "quosep.qdb.experiment" {
            return Err(QdbError::InvalidExport(format!(
                "unsupported format '{}'",
                export.format
            )));
        }
        if export.qdb_version != crate::QDB_VERSION {
            return Err(QdbError::InvalidExport(format!(
                "unsupported QDB SemVer {}",
                export.qdb_version
            )));
        }

        let mut tx = self.begin().await?;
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
                semver::Version::parse(&report.component_version).map_err(|_| {
                    QdbError::InvalidComponentVersion(report.component_version.clone())
                })?;
                sqlx::query(
                    "INSERT INTO reports (id, run_id, schema_id, component_version, format, document_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(&report.id)
                .bind(&report.run_id)
                .bind(&report.schema_id)
                .bind(&report.component_version)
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
}
