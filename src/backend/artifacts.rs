//! SQLite artifact persistence and integrity queries.
use chrono::Utc;
use sha2::{Digest, Sha256};
use sqlx::Row as _;
use uuid::Uuid;

use super::SqliteBackend;
use crate::{ArtifactIntegrity, ArtifactRecord, QdbError, Result};

impl SqliteBackend {
    pub(crate) async fn store_artifact(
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
        .execute(self.pool())
        .await?;
        Ok(record)
    }

    pub(crate) async fn artifacts(&self, run_id: &str) -> Result<Vec<ArtifactRecord>> {
        let rows = sqlx::query(
            "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE run_id = ? ORDER BY created_at, id",
        )
        .bind(run_id)
        .fetch_all(self.pool())
        .await?;

        rows.iter().map(crate::artifact_from_row).collect()
    }

    pub(crate) async fn artifact_data(&self, artifact_id: &str) -> Result<Vec<u8>> {
        let row = sqlx::query("SELECT data FROM artifacts WHERE id = ?")
            .bind(artifact_id)
            .fetch_one(self.pool())
            .await?;
        Ok(row.try_get("data")?)
    }

    pub(crate) async fn search_artifacts(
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
                .fetch_all(self.pool())
                .await?
            }
            (Some(pattern), None) => {
                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE name LIKE ? ESCAPE '!' COLLATE NOCASE ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(pattern)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
            (None, Some(media_type)) => {
                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts WHERE media_type = ? ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(media_type)
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
            (None, None) => {
                sqlx::query(
                    "SELECT id, run_id, name, media_type, checksum, size_bytes, created_at FROM artifacts ORDER BY created_at DESC, id LIMIT ? OFFSET ?",
                )
                .bind(i64::from(limit.max(1)))
                .bind(i64::from(offset))
                .fetch_all(self.pool())
                .await?
            }
        };

        rows.iter().map(crate::artifact_from_row).collect()
    }

    pub(crate) async fn verify_artifact(&self, artifact_id: &str) -> Result<ArtifactIntegrity> {
        let row = sqlx::query("SELECT checksum, size_bytes, data FROM artifacts WHERE id = ?")
            .bind(artifact_id)
            .fetch_one(self.pool())
            .await?;
        let checksum: Option<String> = row.try_get("checksum")?;
        let stored_size: i64 = row.try_get("size_bytes")?;
        let data: Vec<u8> = row.try_get("data")?;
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
}
