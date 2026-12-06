//! SQLite row decoding into QDB domain records.
use chrono::{DateTime, Utc};
use sqlx::{sqlite::SqliteRow, Row};

use crate::{
    ArtifactRecord, Experiment, QdbError, ReportRecord, Result, ResultRecord, Run, RunStatus,
};

pub(crate) fn parse_timestamp(value: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(value)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?
        .with_timezone(&Utc))
}

pub(crate) fn experiment_from_row(row: &SqliteRow) -> Result<Experiment> {
    Ok(Experiment {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        metadata: serde_json::from_str(&row.try_get::<String, _>("metadata_json")?)?,
        created_at: parse_timestamp(&row.try_get::<String, _>("created_at")?)?,
        updated_at: parse_timestamp(&row.try_get::<String, _>("updated_at")?)?,
    })
}

pub(crate) fn run_from_row(row: &SqliteRow) -> Result<Run> {
    let status: String = row.try_get("status")?;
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
    let completed_at: Option<String> = row.try_get("completed_at")?;
    Ok(Run {
        id: row.try_get("id")?,
        experiment_id: row.try_get("experiment_id")?,
        status,
        config: serde_json::from_str(&row.try_get::<String, _>("config_json")?)?,
        started_at: parse_timestamp(&row.try_get::<String, _>("started_at")?)?,
        completed_at: completed_at.as_deref().map(parse_timestamp).transpose()?,
    })
}

pub(crate) fn result_from_row(row: &SqliteRow) -> Result<ResultRecord> {
    Ok(ResultRecord {
        id: row.try_get("id")?,
        run_id: row.try_get("run_id")?,
        name: row.try_get("name")?,
        payload: serde_json::from_str(&row.try_get::<String, _>("payload_json")?)?,
        created_at: parse_timestamp(&row.try_get::<String, _>("created_at")?)?,
    })
}

pub(crate) fn report_from_row(row: &SqliteRow) -> Result<ReportRecord> {
    Ok(ReportRecord {
        id: row.try_get("id")?,
        run_id: row.try_get("run_id")?,
        schema_id: row.try_get("schema_id")?,
        schema_version: u32::try_from(row.try_get::<i64, _>("schema_version")?)
            .map_err(|error| QdbError::Database(sqlx::Error::Decode(Box::new(error))))?,
        format: row.try_get("format")?,
        document: serde_json::from_str(&row.try_get::<String, _>("document_json")?)?,
        created_at: parse_timestamp(&row.try_get::<String, _>("created_at")?)?,
    })
}

pub(crate) fn artifact_from_row(row: &SqliteRow) -> Result<ArtifactRecord> {
    Ok(ArtifactRecord {
        id: row.try_get("id")?,
        run_id: row.try_get("run_id")?,
        name: row.try_get("name")?,
        media_type: row.try_get("media_type")?,
        checksum: row.try_get("checksum")?,
        size_bytes: usize::try_from(row.try_get::<i64, _>("size_bytes")?)
            .map_err(|error| QdbError::Database(sqlx::Error::Decode(Box::new(error))))?,
        created_at: parse_timestamp(&row.try_get::<String, _>("created_at")?)?,
    })
}
