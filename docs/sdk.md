# SDKs and native bindings

The catalog APIs below use the older artifact format. For the file CLI, use
[artim-repository](local.md) and [artim-sync](sync.md).

## Rust Reader

`artim-reader` is the read-only SDK for a registry exposed by a static HTTP server,
object storage, or a CDN. Network operations use `HEAD`, `GET`, and Range `GET`.
The SDK writes to the local cache and the caller's download directory.

Use `artifact_summaries()` to browse metadata and `get(id)` to read one complete
artifact record. `download_artifact(id, destination)` installs its verified
files. The model-specific helpers below filter to `kind = "model"`.

```rust
use artim_reader::{ArtimReader, ModelVersionFilter};

async fn list_and_download() -> Result<(), artim_reader::Error> {
    let reader = ArtimReader::open("https://cdn.example.com/my-registry").await?;

    let minimum = ModelVersionFilter::at_least("0.2.0")?;
    for model in reader
        .find_model_versions(Some("encoder"), Some(&minimum))
        .await?
    {
        println!("{} {} ({} bytes)", model.name, model.version, model.total_size);
        println!("{}", model.release_notes);
    }

    reader
        .download_model_version("encoder", "0.2.0", "./models/encoder/0.2.0")
        .await?;
    Ok(())
}
```

Applications can connect downloads to a terminal progress bar, GUI, or task monitor without the
SDK depending on a presentation library:

```rust
use artim_reader::{ArtimReader, DownloadEvent};

async fn open_with_progress() -> Result<ArtimReader, artim_reader::Error> {
    ArtimReader::builder("https://cdn.example.com/my-registry")
        .on_download_event(|event| {
            if let DownloadEvent::Progress {
                path,
                downloaded_bytes,
                total_bytes,
                ..
            } = event
            {
                println!("{path}: {downloaded_bytes}/{total_bytes}");
            }
        })
        .open()
        .await
}
```

Events also report model/file boundaries, mirror attempts and failures, verification, and
completion. Each mirror has a new `attempt`; a resumed request begins at the offset reported by its
`Resuming` event. The callback runs synchronously on the download task and must return quickly;
applications should forward events to a channel when UI or persistence work may block.

Interrupted files remain beside their target as `<filename>.artim-part`. A later process rehashes
the saved prefix, emits `DownloadEvent::Resuming`, and requests the remaining bytes with HTTP Range.
Partial bytes can continue from another mirror because the final file is accepted only after its
declared size and every digest match. If a server ignores Range and returns the complete file, the
reader truncates the partial file and safely restarts from byte zero. Invalid or oversized partial
files are discarded; successfully verified files are atomically renamed to their final path.

After every file in a model version has been verified, the reader writes `.artim/install.json`
inside the destination and then emits `DownloadEvent::ModelCompleted`. The receipt records the
model object ID, snapshot ID, and installed files. Use
`artim_reader::model_installation(destination).await?` to check whether the installation is
complete. It checks the receipt and file sizes. A retry verifies the existing files by digest
and can reuse files left by an interrupted installation in place. Group downloads write one
receipt per model directory. If several variants would share a name/version directory, each
is installed under `@id/<BLAKE3 of object ID>`.

The reader also caches verified downloads by digest under `download-blobs/` in the reader cache
directory. Installations that use the same cache can reuse shared files, such as a tokenizer
used by several model versions. The reader verifies cached bytes before copying them into an
installation and falls back to mirrors if the cache entry cannot be used. The blob cache has no
automatic eviction. File completion events report a `cache:` or `installed:` source URI for
local reuse.

The SDK exposes the same resolver and installer:

```rust
use artim_reader::ArtimReader;

async fn download_group(reader: &ArtimReader) -> Result<(), artim_reader::Error> {
    let plan = reader.group_plan("group:vision-q4@1").await?;
    reader
        .download_model_group(&plan.group_id, "./models/vision-q4")
        .await?;
    Ok(())
}
```

Blob URIs may be relative to the registry root or absolute external HTTP(S) mirrors. Downloads use
mirror fallback, stream to a temporary file, verify declared size plus SHA-256/BLAKE3 digests, and
rename into place only after verification.

## Rust Writer

Rust publishers can use `artim_writer::RegistryWriter` to stage artifacts and group
manifests, store managed blobs, and publish a local snapshot. Use the Hugging Face
or ModelScope adapter or `RegistryWriter::export_to` with an S3 store to distribute
that snapshot.
Applications that only query and download can depend on `artim-reader`.

## Native bindings

For a generic artifact, use `artim_reader_artifacts` and
`artim_reader_pull_artifact`. Writers stage an artifact record with
`artim_writer_stage_artifact`.

`artim-ffi` exposes a C ABI for embedding Artim in another language. Build the shared
library and use the [C header](../crates/artim-ffi/include/artim.h). The default build has
the HTTP reader. Add `writer` for local publication. Add `sql` for
read-only SQL or enable `huggingface`, `modelscope`, and `s3` for remote publication
through those adapters. Use `artim_abi_version()` and `artim_abi_features()` to
check a loaded library before binding optional symbols.

```bash
cargo build --locked --release -p artim-ffi --features writer
cargo build --locked --release -p artim-ffi --all-features
```

The build produces `libartim_ffi.so` on Linux, `libartim_ffi.dylib` on macOS,
or `artim_ffi.dll` on Windows. Calls are synchronous. Run network and file operations
on a worker thread if your app has a UI thread. Every operation returns a status
and an owned UTF-8 JSON string. Free it with `artim_string_free`, including on
failure. Progress callbacks receive borrowed JSON valid only during the call.

Open a Reader at an HTTP registry URL, optionally pin a snapshot, and list model
records or groups. Pass a model ID to pull that exact variant, or resolve a group
plan and pull the group using the same Reader handle. The reader installs files
directly to the destination and reuses the Rust SDK's verified cache and resume logic.

Open a Writer at a local directory. Use `artim_writer_store_blob` to get a blob
reference from a file or put a digest, size, and mirror URIs directly in the
model record. Stage model records and group manifests as JSON, then use
`artim_writer_publish` to publish and obtain the snapshot ID. Managed file import
streams into a temporary file and installs it under its digest. The temporary file
requires space on the registry filesystem.

Pass the published snapshot ID and a JSON target to `artim_writer_publish_to`.
Supported targets use these fields:

| `backend` | Required JSON fields | Optional fields |
| --- | --- | --- |
| `huggingface` | `repository` | `branch`, `prefix`, `proxy`, `cache_dir`, `expected_parent` |
| `modelscope` | `repository` | `branch`, `prefix`, `proxy` |
| `s3` | `url` | |

Set `HF_TOKEN`, `MODELSCOPE_API_TOKEN`, or the standard S3 environment variables
in the host process when using those publishers.
