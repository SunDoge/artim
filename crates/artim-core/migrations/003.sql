CREATE TABLE artifacts (
    id TEXT PRIMARY KEY,
    metadata TEXT NOT NULL CHECK(json_valid(metadata) AND json_type(metadata)='object'),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT, WITHOUT ROWID;

CREATE TABLE artifact_files (
    artifact_id TEXT NOT NULL REFERENCES artifacts(id) ON DELETE CASCADE,
    role TEXT NOT NULL CHECK(length(trim(role)) > 0),
    file_id TEXT NOT NULL REFERENCES files(id),
    PRIMARY KEY (artifact_id,role,file_id)
) STRICT, WITHOUT ROWID;
CREATE INDEX by_member ON artifact_files(file_id);
CREATE VIEW artifact_index AS
SELECT id,metadata,created_at,updated_at,
    (SELECT json_group_array(json_object('role',role,'file_id',file_id)
                             ORDER BY role,file_id)
     FROM artifact_files WHERE artifact_id=artifacts.id) AS files
FROM artifacts;
PRAGMA user_version = 3;
