//! Synthetic metadata only. No blobs are fetched or required.
use super::*;
use artim_core::{
    LocalStore, ObjectStore, Snapshot,
    registry::{
        ArtifactRow, CatalogTable, FileRef, Head, catalog_key, load_verified, snapshot_key,
    },
};
use serde::Serialize;

#[derive(Serialize)]
struct Metrics {
    loss: f64,
    epoch: usize,
}

async fn v2(path: &str, data: &[u8]) -> Result<()> {
    let store = LocalStore::new(path);
    let snapshot = Snapshot {
        snapshot_id: format!("fixture-{}", data.len()),
        sequence: 1,
        published_at: None,
        parent: None,
        model_catalog: FileRef::new(data),
        model_files_catalog: FileRef::new(&[]),
        groups: FileRef::new(&[]),
        managed_blobs: vec![],
    };
    for table in [
        CatalogTable::Models,
        CatalogTable::ModelFiles,
        CatalogTable::Groups,
    ] {
        let r = table.reference(&snapshot);
        let key = catalog_key(table, r);
        store
            .put_immutable(&key, if r.size > 0 { data } else { &[] })
            .await?;
        load_verified(&store, &key, r).await?;
    }
    let bytes = serde_json::to_vec(&snapshot)?;
    let r = FileRef::new(&bytes);
    let key = snapshot_key(&r);
    store.put_immutable(&key, &bytes).await?;
    load_verified(&store, &key, &r).await?;
    store
        .put_mutable("HEAD", &serde_json::to_vec(&Head::new(&snapshot, r))?)
        .await?;
    Ok(())
}

pub async fn generate(n: usize) -> Result<()> {
    let mut bytes = Vec::new();
    for i in 0..n + 100 {
        let mut artifact = artim_core::Artifact {
            name: "demo".into(),
            version: format!("1.0.{i}"),
            ..Default::default()
        };
        let fields = &mut artifact.metadata;
        fields.insert(
            "format".into(),
            if i % 4 == 0 { "onnx" } else { "gguf" }.into(),
        );
        fields.insert("width".into(), if i % 5 == 0 { 960 } else { 640 }.into());
        fields.insert(
            "metrics".into(),
            serde_json::to_value(Metrics {
                loss: (i % 997) as f64 / 1000.,
                epoch: i,
            })?,
        );
        if i >= n {
            fields.insert("new_field".into(), "added".into());
        }
        let row = ArtifactRow {
            id: id(i),
            sequence: i + 1,
            size: 0,
            schema: None,
            published_at: None,
            artifact,
        };
        serde_json::to_writer(&mut bytes, &row)?;
        bytes.push(b'\n');
        if i + 1 == n {
            v2("old", &bytes).await?;
            for (j, chunk) in bytes
                .split_inclusive(|b| *b == b'\n')
                .collect::<Vec<_>>()
                .chunks(10_000)
                .enumerate()
            {
                std::fs::write(
                    format!("part{j}.jsonl.zst"),
                    zstd::bulk::compress(&chunk.concat(), 3)?,
                )?;
            }
        }
    }
    let last = bytes
        .split_inclusive(|b| *b == b'\n')
        .skip(n)
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    std::fs::write("delta.jsonl.zst", zstd::bulk::compress(&last, 3)?)?;
    v2("new", &bytes).await
}
