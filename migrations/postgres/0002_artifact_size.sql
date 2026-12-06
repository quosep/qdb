ALTER TABLE artifacts
ADD COLUMN size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (size_bytes >= 0);

UPDATE artifacts
SET size_bytes = octet_length(data);
