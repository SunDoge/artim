-- Private, disposable local cache. The published schema contains no SQL.
CREATE TABLE imported (
    segment TEXT PRIMARY KEY,
    fields TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE documents (
    segment TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    doc TEXT NOT NULL CHECK(json_valid(doc)),
    PRIMARY KEY(segment, ordinal)
) WITHOUT ROWID;
CREATE INDEX by_id ON documents(segment, json_extract(doc, '$."_artim_id"'));
CREATE INDEX by_owner ON documents(segment, json_extract(doc, '$."model_id"'));
CREATE INDEX by_version ON documents(segment, json_extract(doc, '$."name"'), json_extract(doc, '$."version"'));
PRAGMA user_version = 1;
