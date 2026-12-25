# Rust SDK

Use `artim-core` for local SQLite and blob operations. Use `artim` to get
the same repository API plus async sync with HF, ModelScope, S3 and local
directories. The CLI uses this API too.

From the workspace root, run the [checkpoint example](../crates/artim/examples/checkpoints.rs).

```bash
cargo run --locked -p artim --example checkpoints
```

It publishes two checkpoints to a temporary directory, pulls only the index
into a second repository, queries it and downloads the latest matching file.
All data is temporary.

## Import files

```rust
use artim::Repository;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Metadata {
    step: u32,
    format: String,
}

fn save() -> artim::Result<()> {
    let mut repo = Repository::open_or_init("./train")?;
    let info = Metadata { step: 200, format: "onnx".into() };
    let record = repo.add_file("weights.onnx", &info)?;
    let saved: Metadata = record.metadata_as()?;
    println!("{} at step {}", record.id, saved.step);
    Ok(())
}
```

- `add_file` streams a path and leaves the display name unset. `add_bytes`
  accepts a buffer. Both accept serializable objects, including maps and
  structs. Pass `artim::Metadata::new()` for an empty object.
- `patch_metadata` applies JSON Merge Patch. Null removes a key.
  `rename` changes the display name and `replace_file` replaces the bytes.
  Use `update` to apply multiple changes in one transaction.
- `query_params` returns a table of columns and rows for arbitrary projections.
  `query_files` expects all columns from `file_index` and returns file records.
  Both accept `params![...]` or `[]` and enforce read-only SQL.
- Repository operations are synchronous. Run large local imports and exports
  outside async executor threads.

## Select and download

```rust
use artim::{Remote, Repository, params};

async fn fetch(url: &str) -> artim::Result<()> {
    let remote = Remote::new(url);
    let cache = "./cache";
    remote.pull_metadata(cache).await?;
    let repo = Repository::open(cache)?;
    let files = repo.query_files(
        "SELECT * FROM file_index WHERE metadata ->> 'format' = ?
         ORDER BY metadata ->> 'step' DESC LIMIT 1",
        params!["onnx"],
    )?;
    if let Some(file) = files.first() {
        remote.download(cache, &file.id, "latest.onnx").await?;
    }
    Ok(())
}
```

Use Tokio and the [same remote URLs and credentials as the CLI](sync.md).
The SDK reads environment variables directly. Load any dotenv file in your
application. Set branch, prefix and proxy with `with_branch`, `with_prefix`
and `with_proxy` for the Hubs. The default `s3` feature is optional.

`push(root)` publishes only pending changes. Use `push_with_progress` with
an `UploadProgress::new` callback for progress events. `pull(root)` fetches
all blobs. `pull_metadata(root)` fetches just the index. `pull_file(root, id)`
also caches one file. `download(root, id, output)` additionally exports
verified bytes to a new path. Existing output files are preserved.

Each pull refreshes the entire index and checks for conflicting local edits.
IDs survive content changes, so a later download can resolve a newer revision
than the preceding query. Compare the returned BLAKE3 with the selected
record before using the output if your application requires the same bytes.

## Group files

```rust
use artim::{Member, Repository};

fn checkpoint(repo: &mut Repository, a: &str, b: &str) -> artim::Result<()> {
    let group = repo.create_artifact(
        std::collections::BTreeMap::from([("step", 100)]),
        [Member::new("shard", a), Member::new("shard", b)],
    )?;
    let matches = repo.query_artifacts(
        "SELECT * FROM artifact_index WHERE metadata ->> 'step' >= ?",
        [100],
    )?;
    assert!(matches.contains(&group));
    Ok(())
}
```

Use `remote.pull_artifact(cache, &group.id).await?` on a reader after
publication. Each member's `file_id` can then be exported separately.
