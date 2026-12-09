//! Read-only SQL over the verified artifact and file catalogs.

use artim_core::{
    ReadStore,
    registry::{CatalogReader, CatalogTable},
};
use gluesql_core::{
    data::{Key, Schema, Value},
    error::{Error as GlueError, Result as GlueResult},
    plan::{SourcePlan, StatementPlan, StatementPlanKind},
    planner::{VisitorMut, walk_source_mut},
    prelude::{Glue, Payload, parse, translate},
    store::{
        AlterTable, CustomFunction, CustomFunctionMut, Index, IndexMut, Metadata, NativeQuery,
        Planner, RowIter, ScanColumns, Store, StoreMut, Transaction,
    },
};
use serde::Serialize;
use snafu::{OptionExt, ResultExt, Snafu, ensure};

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
    #[snafu(display("artifact catalog SQL: {source}"))]
    Engine { source: GlueError },
    #[snafu(display("artifact catalog SQL task failed: {source}"))]
    Join { source: tokio::task::JoinError },
    #[snafu(display("could not encode SQL result as JSON: {source}"))]
    EncodeResult { source: serde_json::Error },
}

#[derive(Serialize)]
struct SelectResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    columns: Option<Vec<String>>,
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
    execute(&catalogs, query).await
}

pub(crate) async fn execute(
    catalogs: &CatalogReader<'_>,
    query: &str,
) -> crate::Result<serde_json::Value> {
    let (plan, tables) = prepare(query).context(crate::SqlSnafu)?;
    let models = if tables.models {
        Some(
            catalogs
                .load(CatalogTable::Models)
                .await
                .context(crate::RegistrySnafu)?,
        )
    } else {
        None
    };
    let files = if tables.files {
        Some(
            catalogs
                .load(CatalogTable::ModelFiles)
                .await
                .context(crate::RegistrySnafu)?,
        )
    } else {
        None
    };
    tokio::task::spawn_blocking(move || select(plan, models.as_deref(), files.as_deref()))
        .await
        .context(JoinSnafu)
        .context(crate::SqlSnafu)?
        .context(crate::SqlSnafu)
}

#[derive(Default)]
struct Tables {
    models: bool,
    files: bool,
}

impl VisitorMut for Tables {
    type Error = std::convert::Infallible;

    fn visit_source(&mut self, source: &mut SourcePlan) -> Result<(), Self::Error> {
        if let SourcePlan::Table(table) = source {
            self.models |= matches!(table.name.as_str(), "artifacts" | "models");
            self.files |= matches!(table.name.as_str(), "artifact_files" | "model_files");
        }
        walk_source_mut(self, source)
    }
}

fn prepare(query: &str) -> Result<(StatementPlan, Tables), Error> {
    let [statement] = &parse(query).context(EngineSnafu)?[..] else {
        return ReadOnlySnafu.fail();
    };
    let mut plan: StatementPlan = translate(statement).context(EngineSnafu)?.into();
    let StatementPlanKind::Query(query) = &mut plan.kind else {
        return ReadOnlySnafu.fail();
    };
    let mut tables = Tables::default();
    tables
        .visit_query(query)
        .expect("table discovery is infallible");
    Ok((plan, tables))
}

fn select(
    plan: StatementPlan,
    models: Option<&[u8]>,
    files: Option<&[u8]>,
) -> Result<serde_json::Value, Error> {
    let storage = Catalog {
        models: models
            .map(std::str::from_utf8)
            .transpose()
            .context(Utf8Snafu)?,
        files: files
            .map(std::str::from_utf8)
            .transpose()
            .context(Utf8Snafu)?,
    };
    let payload = Glue::new(storage).execute_stmt(plan).context(EngineSnafu)?;
    let output = match payload {
        Payload::Select { labels, rows } => SelectResult {
            columns: Some(labels),
            rows: json_rows(rows.into_iter().map(Value::List))?,
        },
        Payload::SelectMap(rows) => SelectResult {
            columns: None,
            rows: json_rows(rows.into_iter().map(Value::Map))?,
        },
        _ => return ReadOnlySnafu.fail(),
    };
    serde_json::to_value(output).context(EncodeResultSnafu)
}

fn json_rows(rows: impl Iterator<Item = Value>) -> Result<Vec<serde_json::Value>, Error> {
    rows.map(|row| row.try_into().context(EngineSnafu))
        .collect()
}

// GlueSQL parses only the requested in-memory catalogs using its native map values.
struct Catalog<'a> {
    models: Option<&'a str>,
    files: Option<&'a str>,
}

impl<'a> Catalog<'a> {
    fn data(&self, table: &str) -> Option<&'a str> {
        match table {
            "artifacts" | "models" => self.models,
            "artifact_files" | "model_files" => self.files,
            _ => None,
        }
    }
}

impl Store for Catalog<'_> {
    fn fetch_schema(&self, table: &str) -> GlueResult<Option<Schema>> {
        Ok(self.data(table).map(|_| Schema {
            table_name: table.to_owned(),
            column_defs: None,
            indexes: Vec::new(),
            engine: None,
            foreign_keys: Vec::new(),
            comment: None,
        }))
    }

    fn fetch_all_schemas(&self) -> GlueResult<Vec<Schema>> {
        Ok(self
            .fetch_schema("models")?
            .into_iter()
            .chain(self.fetch_schema("model_files")?)
            .chain(self.fetch_schema("artifacts")?)
            .chain(self.fetch_schema("artifact_files")?)
            .collect())
    }

    fn fetch_data(&self, table: &str, key: &Key) -> GlueResult<Option<Vec<Value>>> {
        for row in self.scan_data(table, ScanColumns::All)? {
            let (row_key, values) = row?;
            if &row_key == key {
                return Ok(Some(values));
            }
        }
        Ok(None)
    }

    fn scan_data(&self, table: &str, _: ScanColumns<'_>) -> GlueResult<RowIter<'_>> {
        let data = self
            .data(table)
            .ok_or_else(|| GlueError::StorageMsg(format!("unknown table {table:?}")))?;
        let table = table.to_owned();
        Ok(Box::new(data.lines().enumerate().filter_map(move |(line, row)| {
            let mut value = match Value::parse_json_map(row) {
                Ok(value) => value,
                Err(source) => return Some(Err(GlueError::StorageMsg(format!(
                    "{table} JSONL line {}: {source}", line + 1
                )))),
            };
            if let Value::Map(fields) = &mut value {
                if matches!(table.as_str(), "models" | "model_files")
                    && fields.get("kind").is_some_and(|kind| {
                        !matches!(kind, Value::Str(value) if value == artim_core::Artifact::MODEL_KIND)
                    })
                {
                    return None;
                }
                match table.as_str() {
                    "artifacts" | "models" => {
                        fields.entry("_artim_published_at".into()).or_insert(Value::Null);
                        fields.entry("kind".into()).or_insert_with(|| Value::Str(artim_core::Artifact::MODEL_KIND.into()));
                    }
                    "artifact_files" => {
                        if let Some(id) = fields.remove("model_id") {
                            fields.insert("artifact_id".into(), id);
                        }
                        fields.entry("kind".into()).or_insert_with(|| Value::Str(artim_core::Artifact::MODEL_KIND.into()));
                    }
                    _ => {}
                }
            }
            Some(Ok((Key::U64(line as u64), vec![value])))
        })))
    }
}

impl Planner for Catalog<'_> {}
impl Index for Catalog<'_> {}
impl IndexMut for Catalog<'_> {}
impl StoreMut for Catalog<'_> {}
impl AlterTable for Catalog<'_> {}
impl Transaction for Catalog<'_> {}
impl Metadata for Catalog<'_> {}
impl NativeQuery for Catalog<'_> {}
impl CustomFunction for Catalog<'_> {}
impl CustomFunctionMut for Catalog<'_> {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_rows_have_an_unknown_publication_time() {
        let (plan, _) =
            prepare("SELECT _artim_published_at FROM models WHERE _artim_published_at IS NULL")
                .unwrap();
        let rows = select(plan, Some(br#"{"_artim_id":"model:legacy"}"#), None).unwrap();
        assert_eq!(rows["rows"], serde_json::json!([[null]]));
    }
}
