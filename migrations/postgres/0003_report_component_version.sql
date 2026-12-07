ALTER TABLE reports DROP CONSTRAINT IF EXISTS reports_schema_version_check;
ALTER TABLE reports ALTER COLUMN schema_version TYPE TEXT USING ('0.0.0+legacy-schema.' || schema_version::TEXT);
ALTER TABLE reports RENAME COLUMN schema_version TO component_version;
ALTER TABLE reports ADD CONSTRAINT reports_component_version_check CHECK (component_version <> '');
