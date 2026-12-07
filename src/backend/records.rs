//! SQLite result and report persistence queries.
use chrono::Utc;
use uuid::Uuid;

use super::SqliteBackend;
use crate::{report_from_row, result_from_row, ReportRecord, Result, ResultRecord};

impl SqliteBackend {
    pub(crate) async fn store_result(
        &self,
        run_id: &str,
        name: &str,
        payload: &serde_json::Value,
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
        .execute(self.pool())
        .await?;
        Ok(record)
    }

    pub(crate) async fn results(&self, run_id: &str) -> Result<Vec<ResultRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, name, payload_json, created_at FROM results WHERE run_id = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(result_from_row).collect()
    }

    pub(crate) async fn results_named(
        &self,
        run_id: &str,
        name: &str,
    ) -> Result<Vec<ResultRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, name, payload_json, created_at FROM results WHERE run_id = ? AND name = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .bind(name)
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(result_from_row).collect()
    }

    pub(crate) async fn store_report(
        &self,
        run_id: &str,
        schema_id: &str,
        component_version: &str,
        format: &str,
        document: &serde_json::Value,
    ) -> Result<ReportRecord> {
        let record = ReportRecord {
            id: Uuid::new_v4().to_string(),
            run_id: run_id.to_owned(),
            schema_id: schema_id.to_owned(),
            component_version: component_version.to_owned(),
            format: format.to_owned(),
            document: document.clone(),
            created_at: Utc::now(),
        };
        sqlx::query(
            "INSERT INTO reports (id, run_id, schema_id, component_version, format, document_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&record.id)
        .bind(run_id)
        .bind(schema_id)
        .bind(component_version)
        .bind(format)
        .bind(serde_json::to_string(document)?)
        .bind(record.created_at.to_rfc3339())
        .execute(self.pool())
        .await?;
        Ok(record)
    }

    pub(crate) async fn reports(&self, run_id: &str) -> Result<Vec<ReportRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, schema_id, component_version, format, document_json, created_at FROM reports WHERE run_id = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(report_from_row).collect()
    }

    pub(crate) async fn search_reports(
        &self,
        schema_id: Option<&str>,
        format: Option<&str>,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ReportRecord>> {
        let rows = match (schema_id, format) {
            (Some(schema_id), Some(format)) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, component_version, format, document_json, created_at FROM reports WHERE schema_id = ? AND format = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(schema_id)
                .bind(format)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
            (Some(schema_id), None) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, component_version, format, document_json, created_at FROM reports WHERE schema_id = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(schema_id)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
            (None, Some(format)) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, component_version, format, document_json, created_at FROM reports WHERE format = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(format)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
            (None, None) => {
                sqlx::query(
                    "SELECT id, run_id, schema_id, component_version, format, document_json, created_at FROM reports ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
        };

        rows.iter().map(report_from_row).collect()
    }
}
