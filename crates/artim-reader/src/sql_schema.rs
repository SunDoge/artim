//! Describe the columns available in a verified SQL catalog snapshot.

use artim_core::{
    ReadStore,
    registry::{CatalogReader, CatalogTable},
};
use serde::Serialize;
use serde_json::{Map, Value};
use snafu::{ResultExt, Snafu};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("invalid {table} catalog row {row}: {source}"))]
    Row {
        table: &'static str,
        row: usize,
        source: serde_json::Error,
    },
    #[snafu(display("SQL schema task failed: {source}"))]
    Join { source: tokio::task::JoinError },
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    Boolean,
    Integer,
    Number,
    String,
    Array,
    Object,
}

#[derive(Debug, Serialize)]
pub struct Column {
    pub types: BTreeSet<ColumnType>,
    pub nullable: bool,
    pub optional: bool,
}

#[derive(Debug, Serialize)]
pub struct Table {
    pub columns: BTreeMap<String, Column>,
}

#[derive(Debug, Serialize)]
pub struct DatabaseSchema {
    pub version: u32,
    pub snapshot_id: String,
    pub tables: BTreeMap<&'static str, Table>,
}

pub async fn schema_for_store(
    store: &dyn ReadStore,
    snapshot_id: Option<&str>,
) -> crate::Result<DatabaseSchema> {
    let catalogs = CatalogReader::open(store, snapshot_id)
        .await
        .context(crate::RegistrySnafu)?;
    schema_for_catalogs(&catalogs).await
}

pub(crate) async fn schema_for_catalogs(
    catalogs: &CatalogReader<'_>,
) -> crate::Result<DatabaseSchema> {
    let snapshot_id = catalogs.snapshot().snapshot_id.clone();
    let (models, files) = tokio::try_join!(
        catalogs.load(CatalogTable::Models),
        catalogs.load(CatalogTable::ModelFiles),
    )
    .context(crate::RegistrySnafu)?;
    Ok(tokio::task::spawn_blocking(move || -> Result<_, Error> {
        Ok(DatabaseSchema {
            version: 1,
            snapshot_id,
            tables: BTreeMap::from([
                ("models", describe("models", &models, MODEL_COLUMNS)?),
                ("artifacts", describe("artifacts", &models, MODEL_COLUMNS)?),
                (
                    "artifact_files",
                    describe("artifact_files", &files, FILE_COLUMNS)?,
                ),
                (
                    "model_files",
                    describe("model_files", &files, FILE_COLUMNS)?,
                ),
            ]),
        })
    })
    .await
    .context(JoinSnafu)??)
}

use ColumnType::{Array, Boolean, Integer, Number, Object, String as Text};

// The baseline keeps built-in fields visible in empty or sparse catalogs.
pub(crate) const MODEL_COLUMNS: &[(&str, ColumnType, bool)] = &[
    ("_artim_id", Text, false),
    ("kind", Text, false),
    ("_artim_release_seq", Integer, false),
    ("_artim_size", Integer, false),
    ("_artim_published_at", Text, false),
    ("_artim_schema", Text, true),
    ("name", Text, true),
    ("version", Text, true),
    ("precision", Text, true),
    ("framework", Text, true),
    ("description", Text, true),
    ("release_notes", Text, true),
    ("variant", Text, true),
    ("input_width", Integer, true),
    ("input_height", Integer, true),
    ("source", Object, true),
    ("licenses", Array, true),
];

pub(crate) const FILE_COLUMNS: &[(&str, ColumnType, bool)] = &[
    ("model_id", Text, false),
    ("digest", Text, false),
    ("size", Integer, false),
    ("uri", Text, false),
    ("path", Text, false),
    ("blob", Object, false),
    ("role", Text, true),
    ("description", Text, true),
    ("executable", Boolean, true),
    ("source", Object, true),
    ("licenses", Array, true),
];

#[derive(Default)]
struct Observed {
    types: BTreeSet<ColumnType>,
    present: usize,
    nullable: bool,
    optional_if_empty: bool,
}

fn describe(
    table: &'static str,
    bytes: &[u8],
    baseline: &[(&str, ColumnType, bool)],
) -> Result<Table, Error> {
    let mut columns = baseline
        .iter()
        .map(|(name, ty, optional)| {
            (
                sql_column_name(table, name).to_owned(),
                Observed {
                    types: BTreeSet::from([*ty]),
                    optional_if_empty: *optional,
                    ..Default::default()
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    if table == "artifact_files" {
        columns.insert(
            "kind".into(),
            Observed {
                types: BTreeSet::from([Text]),
                ..Default::default()
            },
        );
    }
    let mut rows = 0;
    for (line, row) in bytes
        .split(|byte| *byte == b'\n')
        .enumerate()
        .filter(|(_, row)| !row.is_empty())
    {
        let mut fields: Map<String, Value> = serde_json::from_slice(row).context(RowSnafu {
            table,
            row: line + 1,
        })?;
        if matches!(table, "models" | "model_files")
            && fields
                .get("kind")
                .is_some_and(|kind| kind.as_str() != Some(artim_core::Artifact::MODEL_KIND))
        {
            continue;
        }
        rows += 1;
        let is_artifact = matches!(table, "models" | "artifacts");
        if is_artifact || table == "artifact_files" {
            fields
                .entry("kind")
                .or_insert_with(|| Value::String(artim_core::Artifact::MODEL_KIND.into()));
        }
        let published_at_missing = is_artifact && !fields.contains_key("_artim_published_at");
        for (name, value) in fields {
            let column = columns
                .entry(sql_column_name(table, &name).to_owned())
                .or_default();
            column.present += 1;
            let ty = match value {
                Value::Null => {
                    column.nullable = true;
                    continue;
                }
                Value::Bool(_) => Boolean,
                Value::Number(n) if n.is_i64() || n.is_u64() => Integer,
                Value::Number(_) => Number,
                Value::String(_) => Text,
                Value::Array(_) => Array,
                Value::Object(_) => Object,
            };
            column.types.insert(ty);
        }
        if published_at_missing {
            let published_at = columns
                .get_mut("_artim_published_at")
                .expect("models has a publication time column");
            published_at.present += 1;
            published_at.nullable = true;
        }
    }
    let columns = columns
        .into_iter()
        .map(|(name, seen)| {
            let optional = if rows == 0 {
                seen.optional_if_empty
            } else {
                seen.present < rows
            };
            let nullable = seen.nullable || optional || name == "_artim_published_at";
            (
                name,
                Column {
                    types: seen.types,
                    nullable,
                    optional,
                },
            )
        })
        .collect();
    Ok(Table { columns })
}

pub(crate) fn sql_column_name<'a>(table: &str, name: &'a str) -> &'a str {
    if table == "artifact_files" && name == "model_id" {
        "artifact_id"
    } else {
        name
    }
}
