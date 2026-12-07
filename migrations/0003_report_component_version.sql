CREATE TABLE reports_new (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    schema_id TEXT NOT NULL,
    component_version TEXT NOT NULL CHECK (component_version <> ''),
    format TEXT NOT NULL,
    document_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);

INSERT INTO reports_new (
    id, run_id, schema_id, component_version, format, document_json, created_at
)
SELECT
    id, run_id, schema_id, ('0.0.0+legacy-schema.' || CAST(schema_version AS TEXT)), format, document_json, created_at
FROM reports;

DROP TABLE reports;
ALTER TABLE reports_new RENAME TO reports;
CREATE INDEX reports_run_created ON reports(run_id, created_at);
