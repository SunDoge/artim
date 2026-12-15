BEGIN IMMEDIATE;
PRAGMA application_id = 0x4152544d;
PRAGMA user_version = 1;

CREATE TABLE blobs (
    blake3 TEXT PRIMARY KEY CHECK(length(blake3)=64 AND blake3 NOT GLOB '*[^0-9a-f]*'),
    sha256 TEXT NOT NULL CHECK(length(sha256)=64 AND sha256 NOT GLOB '*[^0-9a-f]*'),
    size INTEGER NOT NULL CHECK(size >= 0)
) STRICT, WITHOUT ROWID;
CREATE INDEX by_sha256 ON blobs(sha256);

CREATE TABLE files (
    id TEXT PRIMARY KEY,
    name TEXT,
    metadata TEXT NOT NULL CHECK(json_valid(metadata) AND json_type(metadata)='object'),
    blake3 TEXT NOT NULL REFERENCES blobs,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT, WITHOUT ROWID;
CREATE INDEX by_blob ON files(blake3);
CREATE INDEX by_creation ON files(created_at, id);

CREATE VIEW file_index AS
SELECT id, name, metadata, blake3, sha256, size, created_at, updated_at
FROM files JOIN blobs USING(blake3);
COMMIT;
