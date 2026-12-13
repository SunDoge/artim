CREATE TABLE pending (
    digest TEXT PRIMARY KEY,
    record BLOB NOT NULL,
    publishing TEXT
) WITHOUT ROWID;
PRAGMA user_version = 1;
