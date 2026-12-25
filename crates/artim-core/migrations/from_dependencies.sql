-- Preserve each v2 file and all its reachable dependencies as peer members.
CREATE TEMP TABLE migrated AS
SELECT DISTINCT file_id FROM file_dependencies;
ALTER TABLE migrated ADD COLUMN artifact_id TEXT;
UPDATE migrated SET artifact_id='art_' || lower(hex(randomblob(16)));
INSERT INTO artifacts
SELECT artifact_id, metadata, created_at, updated_at
FROM migrated JOIN files ON file_id=files.id;
INSERT INTO artifact_files SELECT artifact_id,'file',file_id FROM migrated;
WITH RECURSIVE members(artifact_id,role,file_id) AS (
    SELECT artifact_id,role,dependency_id FROM migrated JOIN file_dependencies USING(file_id)
    UNION
    SELECT m.artifact_id,d.role,d.dependency_id FROM members m
    JOIN file_dependencies d ON m.file_id=d.file_id
)
INSERT INTO artifact_files SELECT * FROM members;
DROP TABLE migrated;
DROP VIEW file_index;
DROP TABLE file_dependencies;
CREATE VIEW file_index AS
SELECT id, name, metadata, blake3, sha256, size, created_at, updated_at
FROM files JOIN blobs USING(blake3);
