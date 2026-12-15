//! Read-only SQL over the verified artifact and file catalogs.

use super::sql_schema::{FILE_COLUMNS, MODEL_COLUMNS, sql_column_name};
use artim_core::{
    ReadStore,
    registry::{CatalogReader, CatalogTable, catalog_key},
};
use rusqlite::{
    Connection, OptionalExtension, TransactionBehavior,
    config::DbConfig,
    hooks::{AuthAction, AuthContext, Authorization},
    params,
    types::ValueRef,
};
use serde::Serialize;
use serde_json::Value;
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{collections::BTreeSet, path::PathBuf};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("expected one read-only SELECT statement"))]
    ReadOnly,
    #[snafu(display("artifact selection matched {count} rows; expected exactly one"))]
    ModelSelectionCount { count: usize },
    #[snafu(display("the selected row must include one nonempty string column named _artim_id"))]
    MissingSelectedModelId,
    #[snafu(display("artifact catalog is not UTF-8: {source}"))]
    Utf8 { source: std::str::Utf8Error },
    #[snafu(display("expected one read-only SELECT statement: {source}"))]
    Prepare { source: rusqlite::Error },
    #[snafu(display("artifact catalog SQL: {source}"))]
    Engine { source: rusqlite::Error },
    #[snafu(display("opening SQLite cache {}: {source}",path.display()))]
    Open {
        path: PathBuf,
        source: rusqlite::Error,
    },
    #[snafu(display("creating SQL cache directory {}: {source}",path.display()))]
    Directory {
        path: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("unsupported local SQLite cache version {version}"))]
    Version { version: i64 },
    #[snafu(display("invalid JSON in segment {segment}: {source}"))]
    Document {
        segment: String,
        source: serde_json::Error,
    },
    #[snafu(display("SQLite cannot expose ambiguous or invalid column {name:?}"))]
    Column { name: String },
    #[snafu(display("SQL BLOB output is unsupported, use hex()"))]
    Binary,
    #[snafu(display("artifact catalog SQL task failed: {source}"))]
    Join { source: tokio::task::JoinError },
    #[snafu(display("could not encode SQL result as JSON: {source}"))]
    EncodeResult { source: serde_json::Error },
}

#[derive(Serialize)]
struct SelectResult {
    columns: Vec<String>,
    rows: Vec<serde_json::Value>,
}

pub(crate) fn model_id(result: &serde_json::Value) -> Result<String, Error> {
    let rows = result["rows"]
        .as_array()
        .context(MissingSelectedModelIdSnafu)?;
    let [row] = rows.as_slice() else {
        return ModelSelectionCountSnafu { count: rows.len() }.fail();
    };
    let id = if let Some(columns) = result["columns"].as_array() {
        let mut ids = columns
            .iter()
            .enumerate()
            .filter(|(_, column)| *column == "_artim_id");
        let (index, _) = ids.next().context(MissingSelectedModelIdSnafu)?;
        ensure!(ids.next().is_none(), MissingSelectedModelIdSnafu);
        &row[index]
    } else {
        &row["_artim_id"]
    };
    id.as_str()
        .filter(|id| !id.trim().is_empty())
        .map(str::to_owned)
        .context(MissingSelectedModelIdSnafu)
}

/// Run a SELECT over the catalogs referenced by one verified snapshot.
pub async fn execute_store(
    store: &dyn ReadStore,
    snapshot_id: Option<&str>,
    query: &str,
) -> crate::Result<serde_json::Value> {
    let catalogs = CatalogReader::open(store, snapshot_id)
        .await
        .context(crate::RegistrySnafu)?;
    execute(&catalogs, query, None).await
}

struct Part {
    table: CatalogTable,
    reference: artim_core::registry::FileRef,
    key: String,
    data: Option<Vec<u8>>,
    schema: Option<artim_core::segment::SegmentSchema>,
}

fn requested(query: &str, names: &[&str]) -> bool {
    // A conservative prefetch hint only. SQLite parses and authorizes the SQL.
    query
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .any(|token| names.iter().any(|name| token.eq_ignore_ascii_case(name)))
}

pub(crate) async fn execute(
    catalogs: &CatalogReader<'_>,
    query: &str,
    cache: Option<PathBuf>,
) -> crate::Result<Value> {
    let models = requested(query, &["artifacts", "models"]);
    let files = requested(query, &["artifact_files", "model_files"]);
    let mut parts = Vec::new();
    for (table, needed) in [
        (CatalogTable::Models, models),
        (CatalogTable::ModelFiles, files),
    ] {
        if !needed {
            continue;
        }
        let catalog = table.reference(catalogs.snapshot());
        for r in catalog.parts() {
            parts.push(Part {
                table,
                reference: r.clone(),
                key: format!("{}:{}", catalog_key(table, r), r.size),
                data: None,
                schema: catalogs.snapshot().schemas.get(&r.digest).cloned(),
            });
        }
    }
    let (db, missing, mut parts) = blocking(move || {
        let db = open(cache)?;
        let mut missing = Vec::new();
        for (i, p) in parts.iter().enumerate() {
            if db
                .query_row("SELECT 1 FROM imported WHERE segment=?", [&p.key], |_| {
                    Ok(())
                })
                .optional()
                .context(EngineSnafu)?
                .is_none()
            {
                missing.push(i);
            }
        }
        Ok((db, missing, parts))
    })
    .await?;
    // Never hold a SQLite writer lock while accessing remote storage.
    for i in missing {
        let part = &mut parts[i];
        part.data = Some(
            catalogs
                .load_part(part.table, &part.reference)
                .await
                .context(crate::RegistrySnafu)?,
        );
    }
    let sql = query.to_owned();
    blocking(move || select(db, parts, models, files, &sql)).await
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, Error> + Send + 'static,
) -> crate::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .context(JoinSnafu)
        .context(crate::SqlSnafu)?
        .context(crate::SqlSnafu)
}

fn open(cache: Option<PathBuf>) -> Result<Connection, Error> {
    let mut db = if let Some(path) = cache {
        std::fs::create_dir_all(&path).context(DirectorySnafu { path: &path })?;
        let path = path.join("catalog.sqlite");
        Connection::open(&path).context(OpenSnafu { path })?
    } else {
        Connection::open_in_memory().context(EngineSnafu)?
    };
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA, false)
        .context(EngineSnafu)?;
    db.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, false)
        .context(EngineSnafu)?;
    let version = |db: &Connection| {
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .context(EngineSnafu)
    };
    if version(&db)? == 0 {
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context(EngineSnafu)?;
        if version(&tx)? == 0 {
            tx.execute_batch(include_str!("../migrations/001-cache.sql"))
                .context(EngineSnafu)?;
        }
        tx.commit().context(EngineSnafu)?;
    }
    let version = version(&db)?;
    ensure!(version == 1, VersionSnafu { version });
    Ok(db)
}

fn import(db: &mut Connection, parts: &[Part]) -> Result<(), Error> {
    if !parts.iter().any(|p| p.data.is_some()) {
        return Ok(());
    }
    let tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .context(EngineSnafu)?;
    for part in parts {
        let Some(data) = &part.data else { continue };
        if tx
            .query_row(
                "SELECT 1 FROM imported WHERE segment=?",
                [&part.key],
                |_| Ok(()),
            )
            .optional()
            .context(EngineSnafu)?
            .is_some()
        {
            continue;
        }
        let mut fields = BTreeSet::new();
        let mut insert = tx
            .prepare("INSERT INTO documents VALUES(?,?,?)")
            .context(EngineSnafu)?;
        for (i, line) in std::str::from_utf8(data)
            .context(Utf8Snafu)?
            .lines()
            .enumerate()
        {
            if line.is_empty() {
                continue;
            }
            let doc: serde_json::Map<String, Value> =
                serde_json::from_str(line).context(DocumentSnafu { segment: &part.key })?;
            fields.extend(doc.into_iter().map(|(key, _)| key));
            insert
                .execute(params![part.key, i as i64, line])
                .context(EngineSnafu)?;
        }
        let fields = serde_json::to_string(&fields).context(EncodeResultSnafu)?;
        tx.execute(
            "INSERT INTO imported VALUES(?,?)",
            params![part.key, fields],
        )
        .context(EngineSnafu)?;
    }
    tx.commit().context(EngineSnafu)
}

fn views(db: &Connection, parts: &[Part], artifacts: bool, pinned: &str) -> Result<(), Error> {
    let (names, baseline, category) = if artifacts {
        (["artifacts", "models"], MODEL_COLUMNS, 0)
    } else {
        (["artifact_files", "model_files"], FILE_COLUMNS, 1)
    };
    let mut fields = baseline
        .iter()
        .map(|(name, _, _)| name.to_string())
        .collect::<BTreeSet<_>>();
    fields.insert("kind".into());
    let mut model_fields = fields.clone();
    for p in parts
        .iter()
        .filter(|p| matches!(p.table, CatalogTable::Models) == artifacts)
    {
        db.execute(
            "INSERT INTO active(category,segment) VALUES(?,?)",
            params![category, p.key],
        )
        .context(EngineSnafu)?;
        if let Some(schema) = &p.schema {
            fields.extend(schema.all.columns.keys().cloned());
            model_fields.extend(schema.model_fields().columns.keys().cloned());
            continue;
        }
        let encoded: String = db
            .query_row(
                "SELECT fields FROM imported WHERE segment=?",
                [&p.key],
                |r| r.get(0),
            )
            .context(EngineSnafu)?;
        let legacy = serde_json::from_str::<Vec<String>>(&encoded)
            .context(DocumentSnafu { segment: &p.key })?;
        model_fields.extend(legacy.iter().cloned());
        fields.extend(legacy);
    }
    for name in names {
        let mut columns = Vec::new();
        let mut used = BTreeSet::new();
        for key in if name == names[1] {
            &model_fields
        } else {
            &fields
        } {
            let col = sql_column_name(name, key);
            ensure!(
                !col.contains('\0') && used.insert(col.to_ascii_lowercase()),
                ColumnSnafu { name: col }
            );
            // Escape the JSON path, SQL literal and SQL identifier separately.
            let path = serde_json::to_string(key)
                .context(EncodeResultSnafu)?
                .replace('\'', "''");
            let expr = if key == "kind" {
                "coalesce(json_extract(doc,'$.kind'),'model')".to_owned()
            } else {
                format!("json_extract(doc, '$.{path}')")
            };
            let alias = col.replace('"', "\"\"");
            columns.push(format!("{expr} AS \"{alias}\""));
        }
        let filter = if name == names[1] {
            "AND coalesce(json_extract(doc,'$.kind'),'model')='model'"
        } else {
            ""
        };
        db.execute_batch(&format!("CREATE TEMP VIEW {name} AS SELECT {} FROM temp.{pinned} WHERE category={category} {filter}",columns.join(","))).context(EngineSnafu)?;
    }
    Ok(())
}

fn authorize(ctx: AuthContext<'_>, pinned: &str) -> Authorization {
    use AuthAction::*;
    match ctx.action {
        Select | Recursive => Authorization::Allow,
        Read {
            table_name: "artifacts" | "artifact_files" | "models" | "model_files",
            ..
        } => Authorization::Allow,
        Read {
            table_name: "active" | "documents",
            ..
        } if ctx.accessor == Some(pinned) => Authorization::Allow,
        Read { table_name, .. } if table_name == pinned => Authorization::Allow,
        Function { function_name } if !function_name.eq_ignore_ascii_case("load_extension") => {
            Authorization::Allow
        }
        _ => Authorization::Deny,
    }
}

fn select(
    mut db: Connection,
    parts: Vec<Part>,
    models: bool,
    files: bool,
    query: &str,
) -> Result<Value, Error> {
    import(&mut db, &parts)?;
    db.execute_batch("CREATE TEMP TABLE active(category INTEGER, segment TEXT UNIQUE)")
        .context(EngineSnafu)?;
    // SQLite reports the innermost view *or CTE* as the accessor. A
    // caller can shadow a public name, so grant raw reads only to a fresh
    // private view. All rows leaving it already belong to this snapshot.
    let pinned: String = db
        .query_row("SELECT 'pinned_' || hex(randomblob(16))", [], |r| r.get(0))
        .context(EngineSnafu)?;
    db.execute_batch(&format!(
        "CREATE TEMP VIEW {pinned} AS
        SELECT category, doc FROM temp.active CROSS JOIN main.documents USING(segment)"
    ))
    .context(EngineSnafu)?;
    if models {
        views(&db, &parts, true, &pinned)?;
    }
    if files {
        views(&db, &parts, false, &pinned)?;
    }
    db.execute_batch("PRAGMA query_only=ON")
        .context(EngineSnafu)?;
    db.authorizer(Some(move |ctx: AuthContext<'_>| authorize(ctx, &pinned)))
        .context(EngineSnafu)?;
    use rusqlite::fallible_iterator::FallibleIterator;
    let mut batch = rusqlite::Batch::new(&db, query);
    let mut stmt = batch.next().context(PrepareSnafu)?.context(ReadOnlySnafu)?;
    ensure!(
        stmt.readonly()
            && stmt.column_count() > 0
            && stmt.is_explain() == 0
            && matches!(batch.next(), Ok(None)),
        ReadOnlySnafu
    );
    let columns: Vec<_> = stmt.column_names().map(str::to_owned).collect();
    let mut cursor = stmt.query([]).context(EngineSnafu)?;
    let mut rows = Vec::new();
    while let Some(row) = cursor.next().context(EngineSnafu)? {
        let mut values = Vec::new();
        for i in 0..columns.len() {
            values.push(match row.get_ref(i).context(EngineSnafu)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => n.into(),
                ValueRef::Real(n) => n.into(),
                ValueRef::Text(bytes) => std::str::from_utf8(bytes).context(Utf8Snafu)?.into(),
                ValueRef::Blob(_) => return BinarySnafu.fail(),
            });
        }
        rows.push(Value::Array(values));
    }
    serde_json::to_value(SelectResult { columns, rows }).context(EncodeResultSnafu)
}
