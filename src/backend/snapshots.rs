//! SQLite experiment snapshots and portable exports.
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use chrono::Utc;
use sqlx::Row as _;

use super::{parse_timestamp, SqliteBackend, SqliteTransaction};
use crate::{
    artifact_from_row, experiment_from_row, report_from_row, result_from_row, run_from_row,
    ArtifactExport, Event, ExperimentExport, ExperimentSnapshot, QdbError, Result, RunExport,
    RunSnapshot,
};

impl SqliteBackend {
    async fn load_experiment_snapshot(
        tx: &mut SqliteTransaction<'_>,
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
                    let occurred_at: String = row.try_get("occurred_at")?;
                    let payload: String = row.try_get("payload_json")?;
                    Ok(Event {
                        id: row.try_get("id")?,
                        run_id: row.try_get("run_id")?,
                        sequence: row.try_get("sequence")?,
                        event_type: row.try_get("event_type")?,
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
                "SELECT id, run_id, schema_id, component_version, format, document_json, created_at FROM reports WHERE run_id = ? ORDER BY created_at, id",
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

    pub(crate) async fn experiment_snapshot(
        &self,
        experiment_id: &str,
    ) -> Result<ExperimentSnapshot> {
        let mut tx = self.begin().await?;
        let snapshot = Self::load_experiment_snapshot(&mut tx, experiment_id).await?;
        tx.commit().await?;
        Ok(snapshot)
    }

    pub(crate) async fn export_experiment(&self, experiment_id: &str) -> Result<ExperimentExport> {
        let mut tx = self.begin().await?;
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
            qdb_version: crate::QDB_VERSION.into(),
            exported_at: Utc::now(),
            experiment: snapshot.experiment,
            runs,
        })
    }
}
