//! SQLite run persistence queries.
use chrono::Utc;
use serde_json::Value;
use uuid::Uuid;

use super::SqliteBackend;
use crate::{run_from_row, Result, Run, RunStatus};

impl SqliteBackend {
    pub(crate) async fn create_run(
        &self,
        experiment_id: &str,
        config: Option<&Value>,
    ) -> Result<Run> {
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
        .execute(self.pool())
        .await?;

        Ok(run)
    }

    pub(crate) async fn run(&self, run_id: &str) -> Result<Run> {
        let row = sqlx::query(
            "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE id = ?",
        )
        .bind(run_id)
        .fetch_optional(self.pool())
        .await?
        .ok_or_else(|| crate::QdbError::RunNotFound(run_id.to_owned()))?;
        run_from_row(&row)
    }

    pub(crate) async fn runs(
        &self,
        experiment_id: &str,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<Run>> {
        let rows = sqlx::query(
            "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE experiment_id = ? ORDER BY started_at DESC, id LIMIT ? OFFSET ?",
        )
        .bind(experiment_id)
        .bind(i64::from(limit.max(1)))
        .bind(i64::from(offset))
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(run_from_row).collect()
    }

    pub(crate) async fn runs_with_status(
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
                .fetch_all(self.pool())
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT id, experiment_id, status, config_json, started_at, completed_at FROM runs WHERE experiment_id = ? ORDER BY started_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(experiment_id)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
        };

        rows.iter().map(run_from_row).collect()
    }
}
