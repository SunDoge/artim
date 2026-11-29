# Artim

Artim is an artifact manager for versioned files. Use `artim` to publish model artifacts,
query their metadata, and download the files for a selected model version or installation
plan. A single writer publishes immutable snapshots to local storage, Git/LFS,
S3-compatible storage, Hugging Face, or ModelScope.

Building from source requires Rust 1.95 or newer. Git/LFS operations also require `git-lfs`.

```bash
cargo run -p artim-cli -- init ./registry
cargo run -p artim-cli -- --registry ./registry publish
cargo run -p artim-cli -- --registry ./registry status
```

Import a local file with `artim --registry ./registry store-blob ./weights.safetensors`.
The command streams the file into the managed blob store, computes its BLAKE3 digest,
and prints the JSON reference for a model record's `files[].blob`. Stage the record
with `artim add`, then publish the snapshot.

Rust publishers can use `artim_writer::RegistryWriter` to stage models and group
manifests, store managed blobs, and publish a local snapshot. Use the Git/LFS
publisher from `artim-writer`, the Hugging Face or ModelScope adapter, or
`RegistryWriter::export_to` with an S3 store to distribute that snapshot.
Applications that only query and download can depend on `artim-reader`.

Publish the same snapshot to any Git remote with Git LFS support:

```bash
cargo run -p artim-cli -- \
  --registry ./registry \
  publish \
  --git-remote https://example.com/owner/registry.git

cargo run -p artim-cli -- \
  sync-git https://example.com/owner/registry.git ./reader

cargo run -p artim-cli -- \
  --registry ./reader/refnix \
  status
```

Git publication uses libgit2 for fetch, commit, ref and push operations. The official `git-lfs`
executable must be installed and available on `PATH`; Artim invokes it explicitly to upload and
materialize LFS objects instead of relying on Git hooks. Registry-managed blobs use LFS. `HEAD`, snapshots, and JSONL catalogs remain normal Git blobs.

### SQL model catalog

Each snapshot points to content-addressed JSONL catalogs. The SQL interface exposes two tables. `models` contains
one row per downloadable variant and exposes project-defined fields. `model_files`
contains one row per installed path, with `model_id`, `path`, `digest`, `size`,
`uri`, and an optional `role`. Artim downloads only the catalogs used by a query.
`pull` resolves a model's file rows from the same pinned snapshot.

```bash
cargo build --release -p artim-cli

artim --registry ./registry sql \
  "SELECT name, version, _refnix_size FROM models WHERE input_width = 960 AND format = 'onnx' ORDER BY _refnix_release_seq DESC LIMIT 5"

artim sql --from https://cdn.example.com/artim \
  "SELECT name, version FROM models ORDER BY _refnix_release_seq DESC"

artim sql "SELECT model_id, path, digest FROM model_files WHERE path = 'tokenizer.json'"
```

Use `--snapshot <id>` to pin a historical catalog. `_refnix_release_seq` orders
records by publication. `version` is text in SQL. For semantic version comparisons,
use `artim models --min-version 1.10`. The CLI enables SQL by default. Build it with
`--no-default-features` for a version without GlueSQL. The HTTP reader SDK defaults
to SQL off. Enable `artim-reader/sql` to use `ReaderBuilder::sql` in Rust.

### S3-compatible storage

Build the CLI with `cargo build --release -p artim-cli --features s3` to publish
to S3 and run signed SQL queries. Use an
existing bucket and configure `AWS_REGION` and standard AWS credentials. Set
`AWS_ENDPOINT_URL` for a custom endpoint. `AWS_ALLOW_HTTP=true` enables plain HTTP
for local test endpoints.

```bash
artim --registry ./registry publish-s3 s3://my-bucket/artim
artim sql --from s3://my-bucket/artim "SELECT name, version FROM models"
```

Serialize publication through one external writer. Artim uploads and verifies
immutable files before replacing the remote `HEAD`. A public bucket or CDN can
serve the same keys to the HTTP reader. The S3 integration test is opt-in and
writes to a unique child prefix of `ARTIM_TEST_S3_TARGET`.

Managed blob uploads stream from disk. S3 uses multipart uploads above 16 MiB,
with at most two parts in flight, and streams the object back for verification.
Git/LFS streams through its local object store, ModelScope streams its LFS PUT,
and Hugging Face uses the SDK's file-backed Xet mode when negotiated by the Hub.
The Hugging Face SDK can buffer inline commits when the Hub selects regular storage
or declines Xet transfer.

Publish through the Hugging Face commit API (the CLI reads `HF_TOKEN` from the environment or an
ignored `.env` file):

```bash
cp .env.example .env
# Set a write token in .env, then:
cargo run -p artim-cli -- \
  --registry ./registry \
  publish \
  --hf-repo SunDoge/refnix \
  --hf-proxy http://127.0.0.1:7890 \
  --hf-file ./README.md=README.md \
  --hf-file ./LICENSE.md=LICENSE.md \
  --hf-file ./NOTICE.md=NOTICE.md

cargo run -p artim-cli -- \
  sync-hf SunDoge/refnix ./hf-reader \
  --proxy http://127.0.0.1:7890
```

The HF publisher resolves the branch parent, optionally checks `--hf-expected-parent`, and
verifies reused files at that commit. It uploads and verifies new files in a preparation commit,
then advances Registry `HEAD` in a separate conditional commit. `sync-hf` pins a
branch or revision to a commit SHA, verifies immutable content, and only installs local `HEAD`
after all files needed by that snapshot are present. Public repositories can be read without a
token. Repeated `--hf-file LOCAL=REMOTE` flags add or replace small repository-level metadata in
the preparation commit. These paths cannot overlap the immutable Registry prefix.

Import selected files from an existing Hugging Face model. LFS-backed weights are
referenced by their Hub-reported SHA-256 without downloading them at import time.
The importer fetches small Git files such as tokenizer configs to compute their
SHA-256. Every reference uses a commit-pinned URI and preserves the selected local path:

```toml
# artim.toml -- safe to commit; secrets are never read from this file.
schema = 1

[[models]]
source = "hf://circlestone-labs/Anima@main"
name = "Anima-Turbo"
version = "1.1"
framework = "comfyui"
precision = "bf16"
strip_prefix = "split_files"
description = "Anima Turbo runtime bundle"
release_notes = "Initial Artim manifest"
files = [
  "split_files/diffusion_models/anima-turbo-v1.1.safetensors",
  "split_files/text_encoders/qwen_3_06b_base.safetensors",
  "split_files/vae/qwen_image_vae.safetensors",
]
```

The normal workflow is deliberately short:

```bash
artim import
artim publish
```

`artim import --model Anima-Turbo` selects one entry when the manifest declares several models.
`import-hf` remains available as the explicit one-off form:

```bash
cargo run -p artim-cli -- \
  --registry ./registry \
  import-hf circlestone-labs/Anima \
  --revision main \
  --name Anima-Turbo \
  --version 1.1 \
  --framework comfyui \
  --precision bf16 \
  --strip-prefix split_files \
  --proxy http://127.0.0.1:7890 \
  --include split_files/diffusion_models/anima-turbo-v1.1.safetensors \
  --include split_files/text_encoders/qwen_3_06b_base.safetensors \
  --include split_files/vae/qwen_image_vae.safetensors

cargo run -p artim-cli -- --registry ./registry publish
```

`--include` is intentionally explicit: Artim will not guess which files form a runnable model.
`--strip-prefix split_files` preserves the useful ComfyUI paths below that directory. Public source
repositories need no token. Private sources use `HF_TOKEN`. Ordinary Git files
may be up to 8 MiB each at import time.

To bind a license to a model version, add this table below its `[[models]]` entry:

```toml
[[models.licenses]]
name = "Upstream license"
document = "./licenses/LICENSE.upstream.md"
source_uri = "https://example.com/upstream/pinned-revision/LICENSE.md"
# applies_to = "vae/decoder.safetensors" # optional installed artifact path
```

Import embeds the exact document bytes and their BLAKE3 digest in the model manifest, up to
1 MiB combined per model. The HF importer also records the resolved source commit and original
file paths. Use `ArtimReader::model_manifest` to read the documents without fetching weights.
Repository-root licenses and notices can also be published using `--hf-file`.

Operational defaults live separately in `.artim/config.toml` and are resolved by `usage-rs`.
Environment variables override this file, and command-line flags override both where provided:

```toml
registry = ".artim/registry"
registry_url = "https://cdn.example.com/artim"
hf_proxy = "http://127.0.0.1:7890"
hf_cache = ".artim/cache/huggingface"
reader_cache = ".artim/cache/reader"
reader_proxy = "http://127.0.0.1:7890"
download_dir = "models"
```

The corresponding environment variables are `ARTIM_REGISTRY`, `ARTIM_REGISTRY_URL`,
`ARTIM_HF_PROXY`, `ARTIM_HF_CACHE`, `ARTIM_READER_CACHE`, `ARTIM_READER_PROXY`, and
`ARTIM_DOWNLOAD_DIR`. `HF_TOKEN` and the optional HTTP-reader credential
`ARTIM_BEARER_TOKEN` remain environment-only.

For a checkout previously configured as Refnix, rename the project manifest to
`artim.toml`, move local settings to `.artim/config.toml`, and switch project-specific
environment variables to `ARTIM_*`. Keep existing registry paths and URLs. Published
catalogs use the reserved `_refnix_*` fields, and Git/LFS, Hugging Face, and ModelScope
default to the `refnix/` registry prefix.

```bash
artim pull Anima-Turbo@1.1
```

Use `--snapshot <id>` to select an older snapshot through the verified parent chain.

The CLI reports progress in 5% increments and uses the reader's resumable `.refnix-part` files.

Generate editor- and tool-friendly schemas directly from the compiled CLI:

```bash
# JSON Schema Draft 2020-12
artim schema manifest --output .artim/artim-manifest.schema.json
artim schema config --output .artim/artim-config.schema.json

```

Without `--output`, schema bytes are written to standard output. Configuration and manifest
root schemas reject unknown keys. Model entries accept custom fields and require at least one
file.

Publish through ModelScope's native commit and LFS APIs (the CLI reads
`MODELSCOPE_API_TOKEN` from the environment or an ignored `.env` file):

ModelScope model manifests can use `source = "ms://owner/repo@revision"`. Import reads the
selected files' SHA-256 digests and sizes from the pinned repository tree. See
[`examples/yolox-manga-text-detection/artim.toml`](examples/yolox-manga-text-detection/artim.toml)
for a manifest that imports existing ONNX weights. Set `managed = true` on a ModelScope
manifest entry to copy the payload into `blobs/blake3/` after checking its upstream SHA-256.
The version then downloads from its own Registry. Use
`artim pull MODEL@VERSION --from ms://OWNER/REPO` to open a ModelScope Registry and fetch the selected version.

Use `artim models` to list versions, architecture variants, input dimensions, and download
sizes without fetching weights. This works with a local `--registry` or a remote `--from` source.
For example:

```bash
artim models --from ms://SunDoge/yolox-manga-text-detection
artim models --name encoder --min-version 1.10
```

Add model-specific fields directly to a `[[models]]` table. For example, YOLOX declares
`exposes_nms_threshold = true` for the variant with that ONNX input. Import preserves the field
in the model's JSON document. With the SQL feature, filter on the field directly:

```bash
artim sql "SELECT name, version FROM models WHERE exposes_nms_threshold = TRUE AND input_height = 960"
```

Models selected by their properties can omit `name` and `version` in the
manifest. Supply a stable `object_id`. Select `_refnix_id` together with the
properties you want to see, then pass the ID to `artim pull --id <OBJECT_ID>`.
To select and download from the same snapshot in one command, pass a read-only
query that returns exactly one row containing `_refnix_id`:

```bash
artim pull --from ms://SunDoge/yolox-manga-text-detection \
  --sql "SELECT _refnix_id FROM models WHERE exposes_nms_threshold = TRUE"
```

To distribute several formats or quantizations from one checkpoint, declare one
`[[models]]` entry per downloadable variant. Give the entries the same
`source_checkpoint_id` and set `format` and `precision` independently. Put all
files needed by one variant in that entry's `files` list, including any external
ONNX data files or tokenizer configs. The checkpoint ID is a grouping field with
no separate checkpoint record required.

The [MiniLM example](examples/all-minilm-l6-v2/artim.toml) imports three variants
from a pinned Hugging Face revision. After importing and publishing the manifest,
list their formats and precision with:

```bash
artim sql 'SELECT source_checkpoint_id, format, precision, _refnix_size FROM models'
```

`--version` matches the stored string exactly, including labels such as `nano-960`.
`--min-version` includes versions at or above the threshold in SemVer precedence.
It accepts short versions such as `1.2` and skips labels with no SemVer precedence.

An entry can set `schema = "model.schema.json"` to validate its final document at publication.
The path is relative to the manifest. Artim preserves the exact schema bytes with the model record,
and `artim inspect <object-id> --schema` prints them. Use self-contained schemas with local
references such as `#/$defs/...`.

```bash
cargo run -p artim-cli -- \
  --registry ./registry \
  publish \
  --modelscope-repo SunDoge/refnix \
  --modelscope-proxy http://127.0.0.1:7890

cargo run -p artim-cli -- \
  sync-modelscope SunDoge/refnix ./modelscope-reader \
  --proxy http://127.0.0.1:7890
```

ModelScope publication runs in `SingleWriter` mode because its commit API has no verified
expected-parent precondition. It uploads and verifies immutable content first, then commits only
`HEAD` as the publication boundary. Readers resolve a branch through Git, pin the resulting commit
SHA, and fetch only the catalogs the command needs. ModelScope LFS
uses its required SHA-256 OID while registry-owned content remains addressed by BLAKE3.

## Native bindings

`artim-ffi` exposes a C ABI for embedding Artim in another language. Build the shared
library and use the [C header](crates/artim-ffi/include/artim.h). The default build has
the HTTP reader. Add `writer` for local and Git/LFS publication. Add `sql` for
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
| `git_lfs` | `remote`, `checkout` | `branch`, `prefix`, `expected_parent` |
| `huggingface` | `repository` | `branch`, `prefix`, `proxy`, `cache_dir`, `expected_parent` |
| `modelscope` | `repository` | `branch`, `prefix`, `proxy` |
| `s3` | `url` | |

Set `HF_TOKEN`, `MODELSCOPE_API_TOKEN`, or the standard S3 environment variables
in the host process when using those publishers. Git/LFS uses the installed
`git-lfs` executable and the same authentication as Artim's Git/LFS publisher.

## Read-only HTTP client SDK

`artim-reader` is the strictly read-only application SDK for a registry exposed by any static HTTP server,
object-storage website, or CDN. It never writes remote state; network operations are limited to
`HEAD`, `GET`, and Range `GET`. Writes are only made to the local immutable cache and the caller's
download directory.

```rust,no_run
use artim_reader::{ModelVersionFilter, ArtimReader};

# async fn example() -> Result<(), artim_reader::Error> {
let reader = ArtimReader::open("https://cdn.example.com/my-registry").await?;

let minimum = ModelVersionFilter::at_least("0.2.0")?;
for model in reader.find_model_versions(Some("encoder"), Some(&minimum)).await? {
    println!("{} {} ({} bytes)", model.name, model.version, model.total_size);
    println!("{}", model.release_notes);
}

reader
    .download_model_version("encoder", "0.2.0", "./models/encoder/0.2.0")
    .await?;
# Ok(())
# }
```

Applications can connect downloads to a terminal progress bar, GUI, or task monitor without the
SDK depending on a presentation library:

```rust,no_run
use artim_reader::{DownloadEvent, ArtimReader};

# async fn example() -> Result<(), artim_reader::Error> {
let reader = ArtimReader::builder("https://cdn.example.com/my-registry")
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
    .await?;
# Ok(())
# }
```

Events also report model/file boundaries, mirror attempts and failures, verification, and
completion. Each mirror has a new `attempt`; a resumed request begins at the offset reported by its
`Resuming` event. The callback runs synchronously on the download task and must return quickly;
applications should forward events to a channel when UI or persistence work may block.

Interrupted files remain beside their target as `<filename>.refnix-part`. A later process rehashes
the saved prefix, emits `DownloadEvent::Resuming`, and requests the remaining bytes with HTTP Range.
Partial bytes can continue from another mirror because the final file is accepted only after its
declared size and every digest match. If a server ignores Range and returns the complete file, the
reader truncates the partial file and safely restarts from byte zero. Invalid or oversized partial
files are discarded; successfully verified files are atomically renamed to their final path.

After every file in a model version has been verified, the reader writes `.refnix/install.json`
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

A repository can publish an immutable group for each supported installation plan. For example,
save this manifest as `vision-q4.json` after staging the referenced components:

```json
{
  "mode": "vision",
  "quantization": "Q4_K_M",
  "runtime": { "name": "llama.cpp" },
  "recommended": true,
  "description": "Image and text input with the F16 vision projector.",
  "members": [
    { "name": "llm", "model_id": "model:llm@q4", "entrypoint": "model.gguf",
      "description": "Language model used for generation." },
    { "name": "vision", "model_id": "model:vision@f16", "entrypoint": "mmproj.gguf",
      "description": "Vision projector required for image input." }
  ]
}
```

```bash
artim --registry ./registry add-group group:vision-q4@1 vision-q4.json
artim --registry ./registry publish

artim groups --from https://cdn.example.com/my-registry
artim plan --group group:vision-q4@1 --from https://cdn.example.com/my-registry
artim pull --group group:vision-q4@1 --snapshot "$snapshot_id" \
  --from https://cdn.example.com/my-registry --output ./models/vision-q4
```

`groups` and `plan` print JSON. The plan includes `snapshot_id`, component paths, loading
entrypoints, exact file sizes and digests, and the sum of file sizes before cache reuse.
Set `snapshot_id` in the shell from the plan to pin the subsequent download. If a member
omits `entrypoint`, use its component directory to load it. The group receipt is published
after all components finish. A new combination gets a new group ID. For a DSpark build,
publish a separate plan with `features: ["dspark"]`, the drafter member, and the runtime
version or build identifier in `runtime.version`.

The SDK exposes the same resolver and installer:

```rust,no_run
# use artim_reader::ArtimReader;
# async fn example(reader: &ArtimReader) -> Result<(), artim_reader::Error> {
let plan = reader.group_plan("group:vision-q4@1").await?;
reader.download_model_group(&plan.group_id, "./models/vision-q4").await?;
# Ok(())
# }
```

`download_all_models` is also available when the complete repository is itself the desired bundle.
Blob URIs may be relative to the registry root or absolute external HTTP(S) mirrors. Downloads use
mirror fallback, stream to a temporary file, verify declared size plus SHA-256/BLAKE3 digests, and
rename into place only after verification.

A model owns a file manifest. Each entry stores a relative install path and an external
HTTP mirror or managed blob key. The model record may include extra JSON metadata,
an optional JSON Schema, provenance, licenses, and release notes. For local staging,
`artim add model.json` accepts a JSON record such as:

```json
{
  "id": "model:tiny@1.0.0",
  "model": {
    "name": "tiny",
    "version": "1.0.0",
    "format": "gguf"
  }
}
```

To make the model downloadable, add `model.files` entries with a relative `path`
and a `blob` object containing `size`, `digests` (for example `sha256:<hex>`),
and `uris`. The import command builds these entries from upstream metadata.

## Stored layout

`HEAD` is a small JSON pointer. Immutable snapshots and JSONL catalogs are addressed
by BLAKE3. Readers verify the exact bytes, and publishers only replace `HEAD`
after validating the snapshot and its referenced files. Historical snapshots in
the JSON format can be opened with `--snapshot`. Rebuild repositories using the
pre-release binary format from their source manifests in a fresh registry directory.

See [docs/storage-format.md](docs/storage-format.md) for the file layout.

## Development checks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release
```

See [docs/testing.md](docs/testing.md) for the local fault-injection coverage and explicit real-Hub
test commands. Hugging Face and ModelScope tests remain ignored by default because they create
remote commits.
