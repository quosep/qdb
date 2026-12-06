//! SQLite event persistence and run lifecycle queries.
use chrono::Utc;
use serde_json::Value;
use sqlx::Row as _;
use uuid::Uuid;

use super::SqliteBackend;
use crate::{Event, QdbError, Result, RunStatus};

impl SqliteBackend {
    pub(crate) async fn append_event(
        &self,
        run_id: &str,
        event_type: &str,
        payload: Option<&Value>,
    ) -> Result<Event> {
        let id = Uuid::new_v4().to_string();
        let now = Utc::now();
        let payload = payload.cloned().unwrap_or(Value::Null);
        let encoded = serde_json::to_string(&payload)?;
        let mut tx = self.begin().await?;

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

        let sequence: i64 = row.try_get("sequence")?;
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

    pub(crate) async fn events(&self, run_id: &str) -> Result<Vec<Event>> {
        let rows = sqlx::query(
            "SELECT id, run_id, sequence, event_type, payload_json, occurred_at FROM events WHERE run_id = ? ORDER BY sequence",
        )
        .bind(run_id)
        .fetch_all(self.pool())
        .await?;

        rows.into_iter()
            .map(|row| {
                let occurred_at: String = row.try_get("occurred_at")?;
                let payload: String = row.try_get("payload_json")?;
                Ok(Event {
                    id: row.try_get("id")?,
                    run_id: row.try_get("run_id")?,
                    sequence: row.try_get("sequence")?,
                    event_type: row.try_get("event_type")?,
                    payload: serde_json::from_str(&payload)?,
                    occurred_at: chrono::DateTime::parse_from_rfc3339(&occurred_at)
                        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?
                        .with_timezone(&Utc),
                })
            })
            .collect::<std::result::Result<Vec<_>, QdbError>>()
    }

    pub(crate) async fn finish_run(&self, run_id: &str, status: RunStatus) -> Result<()> {
        let now = Utc::now();
        let mut tx = self.begin().await?;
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
}
