//! Run with `cargo run --release -p artim-writer --example registry_benchmark -- 100`.
use artim_core::{Model, ModelRecord, SnapshotReader};
use artim_writer::RegistryWriter;
use std::time::Instant;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let count = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "10000".into())
        .parse::<usize>()?;
    let directory = tempfile::tempdir()?;
    let registry = RegistryWriter::init(directory.path()).await?;
    let start = Instant::now();
    for index in 0..count {
        registry
            .stage_model(ModelRecord {
                id: format!("model:{index}"),
                artifact: Model {
                    name: format!("model-{index}"),
                    version: "1.0.0".into(),
                    precision: "int8".into(),
                    ..Default::default()
                },
                schema: None,
                published_at: None,
            })
            .await?;
    }
    let snapshot = registry.publish().await?;
    println!(
        "published {count} models in {:?}; {} model catalog bytes",
        start.elapsed(),
        snapshot
            .model_catalog
            .parts()
            .iter()
            .map(|r| r.size)
            .sum::<u64>()
    );
    let start = Instant::now();
    let reader = SnapshotReader::open_local(directory.path(), None).await?;
    assert_eq!(reader.models().await?.len(), count);
    println!("cold model listing: {:?}", start.elapsed());
    let start = Instant::now();
    assert_eq!(reader.models().await?.len(), count);
    println!("warm model listing: {:?}", start.elapsed());
    Ok(())
}
