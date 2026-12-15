//! Describe the columns available in a verified SQL catalog snapshot.

pub use artim_core::segment::ColumnType;
use artim_core::segment::{Fields, SegmentSchema};
use artim_core::{
    ReadStore,
    registry::{CatalogReader, CatalogTable},
};
use serde::Serialize;
use snafu::{ResultExt, Snafu};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Segment { source: artim_core::segment::Error },
    #[snafu(display("SQL schema task failed: {source}"))]
    Join { source: tokio::task::JoinError },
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
    let ((artifacts, models), (files, model_files)) = tokio::try_join!(
        summarize(catalogs, CatalogTable::Models),
        summarize(catalogs, CatalogTable::ModelFiles)
    )?;
    Ok(DatabaseSchema {
        version: 1,
        snapshot_id,
        tables: BTreeMap::from([
            ("models", describe("models", models, MODEL_COLUMNS)),
            ("artifacts", describe("artifacts", artifacts, MODEL_COLUMNS)),
            (
                "artifact_files",
                describe("artifact_files", files, FILE_COLUMNS),
            ),
            (
                "model_files",
                describe("model_files", model_files, FILE_COLUMNS),
            ),
        ]),
    })
}

async fn summarize(
    catalogs: &CatalogReader<'_>,
    table: CatalogTable,
) -> crate::Result<(Fields, Fields)> {
    let snapshot = catalogs.snapshot();
    let mut all = Fields::default();
    let mut models = Fields::default();
    for part in table.reference(snapshot).parts() {
        let fallback;
        let schema = if let Some(schema) = snapshot.schemas.get(&part.digest) {
            schema
        } else {
            let bytes = catalogs
                .load_part(table, part)
                .await
                .context(crate::RegistrySnafu)?;
            let key = artim_core::registry::catalog_key(table, part);
            fallback = tokio::task::spawn_blocking(move || SegmentSchema::infer(&key, &bytes))
                .await
                .context(JoinSnafu)?
                .map_err(Error::from)?;
            &fallback
        };
        all.merge(&schema.all);
        models.merge(schema.model_fields());
    }
    Ok((all, models))
}

use ColumnType::{Array, Boolean, Integer, Object, String as Text};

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

fn describe(table: &str, mut fields: Fields, baseline: &[(&str, ColumnType, bool)]) -> Table {
    for &(name, ty, optional) in baseline {
        if (fields.rows == 0 && optional) || (fields.rows > 0 && !fields.columns.contains_key(name))
        {
            fields.optional.insert(name.to_owned());
        }
        fields
            .columns
            .entry(name.to_owned())
            .or_default()
            .insert(ty);
    }
    if table != "model_files" {
        fields
            .columns
            .entry("kind".into())
            .or_default()
            .insert(Text);
        fields.optional.remove("kind");
    }
    if matches!(table, "models" | "artifacts") {
        fields.optional.remove("_artim_published_at");
        fields.nullable.insert("_artim_published_at".into());
    }
    let columns = fields
        .columns
        .into_iter()
        .map(|(name, types)| {
            let optional = fields.optional.contains(&name);
            let nullable = optional || fields.nullable.contains(&name);
            (
                sql_column_name(table, &name).to_owned(),
                Column {
                    types,
                    nullable,
                    optional,
                },
            )
        })
        .collect();
    Table { columns }
}

pub(crate) fn sql_column_name<'a>(table: &str, name: &'a str) -> &'a str {
    if table == "artifact_files" && name == "model_id" {
        "artifact_id"
    } else {
        name
    }
}
