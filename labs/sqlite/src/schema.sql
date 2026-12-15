CREATE TABLE IF NOT EXISTS snapshots(id TEXT PRIMARY KEY, body BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS imported(t TEXT, d TEXT, PRIMARY KEY(t,d));
CREATE TABLE IF NOT EXISTS records(
    t TEXT NOT NULL, d TEXT NOT NULL,
    doc TEXT NOT NULL CHECK(json_valid(doc) AND json_type(doc)='object'),
    id TEXT AS (CASE t WHEN 'artifacts' THEN doc->>'_artim_id' ELSE doc->>'model_id' END) NOT NULL,
    width AS (doc->>'width'),
    format AS (doc->>'format')
);
CREATE INDEX IF NOT EXISTS lookup ON records(t,d,id);
CREATE INDEX IF NOT EXISTS dimensions ON records(t,d,width,format);
-- Per-connection visibility so two pinned readers can coexist.
CREATE TEMP TABLE active(t TEXT,d TEXT,PRIMARY KEY(t,d));
CREATE TEMP VIEW artifacts AS
SELECT id AS _artim_id, coalesce(doc->>'kind','model') AS kind, doc->>'version' AS version,
       width, format, doc AS metadata
FROM active CROSS JOIN records USING(t,d) WHERE t='artifacts';
CREATE TEMP VIEW artifact_files AS
SELECT id AS artifact_id, doc->>'path' AS path, doc AS metadata
FROM active CROSS JOIN records USING(t,d) WHERE t='files';
