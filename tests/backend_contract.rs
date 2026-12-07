//! Backend contract tests.
//!
//! Keep these tests limited to QDB's public API. When another backend is
//! introduced, the database factory in this module can select it so the same
//! behavioral assertions run against every supported backend.

use quosep_qdb::{Database, DatabaseConfig, QdbError, RunStatus};
use serde_json::json;

async fn connect_sqlite(directory: &tempfile::TempDir, name: &str) -> Database {
    Database::connect(DatabaseConfig::sqlite(directory.path().join(name)))
        .await
        .expect("connect SQLite test database")
}

#[tokio::test]
async fn contract_persists_ordered_append_only_run_history() {
    let directory = tempfile::tempdir().unwrap();
    let db = connect_sqlite(&directory, "contract-history.db").await;

    let experiment = db
        .create_experiment("Contract experiment", Some("shared backend behavior"))
        .await
        .unwrap();
    let run = db
        .create_run(&experiment.id, Some(&json!({"seed": 17})))
        .await
        .unwrap();

    let first = db
        .append_event(&run.id, "execution.started", Some(&json!({"step": 0})))
        .await
        .unwrap();
    let second = db
        .append_event(&run.id, "execution.progress", Some(&json!({"step": 1})))
        .await
        .unwrap();
    assert!(first.sequence < second.sequence);

    let result = db
        .store_result(&run.id, "measurement", &json!({"00": 0.5, "11": 0.5}))
        .await
        .unwrap();
    let report = db
        .store_report(
            &run.id,
            "quosep.qreport",
            "0.1.0",
            "json",
            &json!({"summary": "contract test"}),
        )
        .await
        .unwrap();
    let artifact = db
        .store_artifact_with_sha256(
            &run.id,
            "trace.bin",
            "application/octet-stream",
            b"contract artifact",
        )
        .await
        .unwrap();

    assert_eq!(
        db.artifact_data(&artifact.id).await.unwrap(),
        b"contract artifact"
    );
    let integrity = db.verify_artifact(&artifact.id).await.unwrap();
    assert!(integrity.size_matches);
    assert_eq!(integrity.checksum_matches, Some(true));

    db.complete_run(&run.id).await.unwrap();
    assert!(matches!(
        db.complete_run(&run.id).await,
        Err(QdbError::RunNotRunning(id)) if id == run.id
    ));

    let loaded_run = db.run(&run.id).await.unwrap();
    assert_eq!(loaded_run.status, RunStatus::Completed);
    let events = db.events(&run.id).await.unwrap();
    assert_eq!(events.len(), 3);
    assert_eq!(events[0].id, first.id);
    assert_eq!(events[1].id, second.id);
    assert_eq!(events[2].event_type, "run.completed");

    let snapshot = db.experiment_snapshot(&experiment.id).await.unwrap();
    let run_snapshot = &snapshot.runs[0];
    assert_eq!(run_snapshot.results[0], result);
    assert_eq!(run_snapshot.reports[0], report);
    assert_eq!(run_snapshot.artifacts[0], artifact);
    assert_eq!(run_snapshot.events, events);

    db.close().await;
}

#[tokio::test]
async fn contract_exports_and_imports_an_experiment_without_losing_records() {
    let source_directory = tempfile::tempdir().unwrap();
    let source = connect_sqlite(&source_directory, "source.db").await;
    let experiment = source
        .create_experiment("Portable experiment", Some("round-trip"))
        .await
        .unwrap();
    let run = source.create_run(&experiment.id, None).await.unwrap();
    source
        .append_event(&run.id, "custom.event", Some(&json!({"value": 9})))
        .await
        .unwrap();
    source
        .store_result(&run.id, "answer", &json!({"value": 42}))
        .await
        .unwrap();
    source
        .store_report(
            &run.id,
            "example.schema",
            "0.1.0",
            "json",
            &json!({"ok": true}),
        )
        .await
        .unwrap();
    let artifact = source
        .store_artifact_with_sha256(
            &run.id,
            "payload.bin",
            "application/octet-stream",
            b"portable bytes",
        )
        .await
        .unwrap();
    source.complete_run(&run.id).await.unwrap();

    let original_snapshot = source.experiment_snapshot(&experiment.id).await.unwrap();
    let export_json = source.export_experiment_json(&experiment.id).await.unwrap();

    let target_directory = tempfile::tempdir().unwrap();
    let target = connect_sqlite(&target_directory, "target.db").await;
    let imported = target.import_experiment_json(&export_json).await.unwrap();
    assert_eq!(imported, experiment);

    let imported_snapshot = target.experiment_snapshot(&experiment.id).await.unwrap();
    assert_eq!(imported_snapshot, original_snapshot);
    assert_eq!(
        target.artifact_data(&artifact.id).await.unwrap(),
        b"portable bytes"
    );

    let imported_export = target.export_experiment(&experiment.id).await.unwrap();
    assert_eq!(imported_export.experiment, experiment);
    assert_eq!(imported_export.runs.len(), 1);
    assert_eq!(imported_export.runs[0].artifacts[0].artifact, artifact);

    target.close().await;
    source.close().await;
}

#[tokio::test]
async fn contract_keeps_experiments_and_runs_queryable_after_lifecycle_changes() {
    let directory = tempfile::tempdir().unwrap();
    let db = connect_sqlite(&directory, "contract-queries.db").await;

    let first = db
        .create_experiment("Alpha experiment", None)
        .await
        .unwrap();
    let second = db.create_experiment("Beta experiment", None).await.unwrap();
    let running = db.create_run(&first.id, None).await.unwrap();
    let completed = db.create_run(&first.id, None).await.unwrap();
    db.complete_run(&completed.id).await.unwrap();

    assert_eq!(db.experiment(&first.id).await.unwrap(), first);
    assert_eq!(db.experiments(10, 0).await.unwrap().len(), 2);
    assert_eq!(
        db.search_experiments("ALPHA", 10, 0).await.unwrap().len(),
        1
    );
    assert_eq!(db.runs(&first.id, 10, 0).await.unwrap().len(), 2);
    assert_eq!(
        db.runs_with_status(&first.id, Some(RunStatus::Running), 10, 0)
            .await
            .unwrap()
            .iter()
            .map(|run| run.id.as_str())
            .collect::<Vec<_>>(),
        vec![running.id.as_str()]
    );
    assert_eq!(
        db.runs_with_status(&first.id, Some(RunStatus::Completed), 10, 0)
            .await
            .unwrap()
            .iter()
            .map(|run| run.id.as_str())
            .collect::<Vec<_>>(),
        vec![completed.id.as_str()]
    );
    assert!(db
        .search_experiments("missing", 10, 0)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(db.experiment(&second.id).await.unwrap(), second);

    db.close().await;
}
