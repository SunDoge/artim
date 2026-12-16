//! Run with cargo run -p artim --example checkpoints. All storage is temporary.
use artim::{Remote, Repository, params};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    step: u32,
    format: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let work = tempfile::tempdir()?;
    let root = work.path();
    let remote = Remote::new(format!("file://{}", root.join("remote").display()));
    let mut writer = Repository::open_or_init(root.join("train"))?;
    for step in [100, 200] {
        let metadata = Checkpoint {
            step,
            format: "bin".into(),
        };
        writer.add_bytes(step.to_le_bytes(), &metadata)?;
        remote.push(writer.root()).await?;
    }

    let cache = root.join("cache");
    remote.pull_metadata(&cache).await?;
    let reader = Repository::open(&cache)?;
    let rows = reader.query_files(
        "SELECT * FROM file_index
         WHERE metadata ->> 'format' = ? AND metadata ->> 'step' >= ?
         ORDER BY metadata ->> 'step' DESC LIMIT 1",
        params!["bin", 100],
    )?;
    let selected = rows.first().ok_or("no matching checkpoint")?;
    let metadata: Checkpoint = selected.metadata_as()?;
    let output = root.join("latest.bin");
    let downloaded = remote.download(&cache, &selected.id, &output).await?;
    assert_eq!(downloaded.blake3, selected.blake3);
    assert_eq!(std::fs::read(output)?, metadata.step.to_le_bytes());
    println!("Downloaded step {} ({})", metadata.step, downloaded.blake3);
    Ok(())
}
