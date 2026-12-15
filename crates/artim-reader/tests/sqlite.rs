#![cfg(feature = "sql")]

use artim_core::{Artifact, ArtifactRecord, LocalStore, registry::CatalogTable};
use artim_reader::ArtimReader;
use artim_writer::RegistryWriter;
use serde_json::json;
use std::sync::Arc;

fn entry(i: u32) -> ArtifactRecord {
    let mut artifact = Artifact {
        kind: "checkpoint".into(),
        ..Default::default()
    };
    artifact
        .metadata
        .insert("metrics".into(), json!({"epoch":i}));
    artifact.metadata.insert("x.'quoted\";--".into(), i.into());
    ArtifactRecord {
        id: format!("run:{i}"),
        artifact,
        schema: None,
        published_at: None,
    }
}

#[tokio::test]
async fn shared_cache_preserves_snapshots_and_only_imports_missing_segments() {
    let root = tempfile::tempdir().unwrap();
    let cache = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let mut initial = entry(1);
    initial.artifact.description = "x".repeat(16 * 1024);
    writer.stage_artifact(initial).await.unwrap();
    let first = writer.publish().await.unwrap();
    let open = || {
        ArtimReader::builder("fixture")
            .cache_dir(cache.path())
            .open_direct_store(Arc::new(LocalStore::new(root.path())))
    };
    let old = open().await.unwrap();
    let query = r#"SELECT _artim_id, metrics ->> 'epoch', "x.'quoted"";--" FROM artifacts ORDER BY _artim_release_seq"#;
    assert_eq!(
        old.sql(query).await.unwrap()["rows"],
        json!([["run:1", 1, 1]])
    );
    writer.stage_artifact(entry(2)).await.unwrap();
    let second = writer.publish().await.unwrap();
    assert!(
        second
            .model_catalog
            .parts()
            .starts_with(first.model_catalog.parts())
    );
    let new = open().await.unwrap();
    writer.stage_remove_artifact("run:1".into()).await.unwrap();
    writer.publish().await.unwrap();
    let removed = open().await.unwrap();
    // Simulate an unavailable old segment after a successful first import.
    let key =
        artim_core::registry::catalog_key(CatalogTable::Models, &first.model_catalog.parts()[0]);
    let backup = root.path().join("unavailable");
    std::fs::rename(root.path().join(&key), &backup).unwrap();
    let (a, b, c) = tokio::join!(old.sql(query), new.sql(query), removed.sql(query));
    assert_eq!(a.unwrap()["rows"], json!([["run:1", 1, 1]]));
    assert_eq!(
        b.unwrap()["rows"],
        json!([["run:1", 1, 1], ["run:2", 2, 2]])
    );
    assert_eq!(c.unwrap()["rows"], json!([["run:2", 2, 2]]));
    assert_eq!(
        new.sql("SELECT count(*) FROM artifacts").await.unwrap()["rows"],
        json!([[2]])
    );
    std::fs::rename(&backup, root.path().join(&key)).unwrap();
    std::fs::remove_file(cache.path().join("catalog.sqlite")).unwrap();
    assert_eq!(
        old.sql(query).await.unwrap()["rows"],
        json!([["run:1", 1, 1]])
    );
}

#[tokio::test]
async fn only_one_read_only_statement_can_access_public_views() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    writer.stage_artifact(entry(1)).await.unwrap();
    writer.publish().await.unwrap();
    let reader = ArtimReader::builder("fixture")
        .cache_dir(root.path().join("cache"))
        .open_direct_store(Arc::new(LocalStore::new(root.path())))
        .await
        .unwrap();
    for query in [
        "PRAGMA user_version=99",
        "ATTACH ':memory:' AS other",
        "SELECT 1; SELECT 2",
        "SELECT * FROM sqlite_master",
        "SELECT * FROM documents",
        "WITH artifacts AS (SELECT doc FROM documents) SELECT * FROM artifacts",
        "WITH t AS (SELECT 1) DELETE FROM documents",
        "SELECT load_extension('missing')",
    ] {
        assert!(reader.sql(query).await.is_err(), "{query}");
    }
    assert_eq!(
        reader
            .sql("WITH t AS (SELECT kind FROM artifacts) SELECT * FROM t")
            .await
            .unwrap()["rows"],
        json!([["checkpoint"]])
    );
}

#[tokio::test]
async fn snapshot_describes_sparse_segments_without_catalog_reads() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let mut first = entry(1);
    first.artifact.description = "x".repeat(16 * 1024);
    first.artifact.metadata.insert("score".into(), json!(1));
    writer.stage_artifact(first).await.unwrap();
    let old = writer.publish().await.unwrap();
    let mut second = entry(2);
    second.artifact.kind = "model".into();
    second
        .artifact
        .metadata
        .insert("score".into(), json!("n/a"));
    second.artifact.metadata.insert("extra".into(), json!(null));
    writer.stage_artifact(second).await.unwrap();
    let latest = writer.publish().await.unwrap();
    assert_eq!(latest.model_catalog.parts().len(), 2);
    let digest = &old.model_catalog.parts()[0].digest;
    assert_eq!(latest.schemas[digest].all.rows, 1);
    assert_eq!(latest.schemas[digest], old.schemas[digest]);
    let store = LocalStore::new(root.path());
    std::fs::rename(root.path().join("catalogs"), root.path().join("offline")).unwrap();
    let schema = artim_reader::sql_schema::schema_for_store(&store, None)
        .await
        .unwrap();
    let tables = serde_json::to_value(schema.tables).unwrap();
    let columns = &tables["artifacts"]["columns"];
    assert_eq!(
        columns["score"],
        json!({"types":["integer","string"],"optional":false,"nullable":false})
    );
    assert_eq!(
        columns["extra"],
        json!({"types":[],"optional":true,"nullable":true})
    );
    assert_eq!(
        tables["models"]["columns"]["score"]["types"],
        json!(["string"])
    );
    let previous = artim_reader::sql_schema::schema_for_store(&store, Some(&old.snapshot_id))
        .await
        .unwrap();
    assert!(!previous.tables["artifacts"].columns.contains_key("extra"));
    assert!(!previous.tables["models"].columns.contains_key("score"));
}
