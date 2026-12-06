ALTER TABLE artifacts
ADD COLUMN size_bytes INTEGER NOT NULL DEFAULT 0 CHECK (size_bytes >= 0);

UPDATE artifacts
SET size_bytes = length(data);
