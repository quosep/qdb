//! SQLite experiment persistence queries.
use chrono::Utc;
use sqlx::Row as _;
use uuid::Uuid;

use crate::{experiment_from_row, Experiment, QdbError, Result};
use super::SqliteBackend;

impl SqliteBackend {
    pub(crate) async fn create_experiment(
        &self,
        name: &str,
        description: Option<&str>,
    ) -> Result<Experiment> {
        let now = Utc::now();
        let experiment = Experiment {
            id: Uuid::new_v4().to_string(),
            name: name.to_owned(),
            description: description.map(str::to_owned),
            metadata: serde_json::Value::Object(Default::default()),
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
        .execute(self.pool())
        .await?;

        Ok(experiment)
    }

    pub(crate) async fn experiment(&self, experiment_id: &str) -> Result<Experiment> {
        let row = sqlx::query(
            "SELECT id, name, description, metadata_json, created_at, updated_at FROM experiments WHERE id = ?",
        )
        .bind(experiment_id)
        .fetch_optional(self.pool())
        .await?
        .ok_or_else(|| QdbError::ExperimentNotFound(experiment_id.to_owned()))?;
        experiment_from_row(&row)
    }

    pub(crate) async fn experiments(&self, limit: u32, offset: u32) -> Result<Vec<Experiment>> {
        let rows = sqlx::query(
            "SELECT id, name, description, metadata_json, created_at, updated_at FROM experiments ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
        )
        .bind(i64::from(limit.max(1)))
        .bind(i64::from(offset))
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(experiment_from_row).collect()
    }

    pub(crate) async fn search_experiments(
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
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(experiment_from_row).collect()
    }
}
