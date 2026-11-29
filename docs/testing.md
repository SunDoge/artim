# Testing Artim

The default test suite is local, deterministic, and does not contact paid or mutable cloud
services:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release
```

For release validation, also run the full feature matrix and check the minimum supported Rust
version:

```bash
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features
cargo test --locked -p artim-cli --no-default-features
cargo test --locked -p artim-reader
cargo build --locked --release --workspace --all-features
cargo +1.95.0 check --locked --workspace --all-targets --all-features
```

## Git releases

GitHub Actions runs the workspace checks and the FFI smoke test on pull requests
and pushes to `main`. After a successful run on `main`, release-plz publishes any
untagged workspace version as one Git tag and GitHub Release, such as `v0.1.0`.
For subsequent changes it prepares a release PR with the shared workspace version
and changelog. Merging the PR makes that version eligible for publication.

The Git-only configuration uses tags to find previous releases and skips Cargo
registry publication. Install the CLI from a release tag with:

```bash
cargo install --locked --git https://github.com/SunDoge/artim --tag v0.1.0 artim-cli
```

The release PR job uses `GITHUB_TOKEN` by default. To open PRs with that token,
enable **Allow GitHub Actions to create and approve pull requests** in the
repository's Actions settings. Set `RELEASE_PLZ_TOKEN` with Contents and Pull
requests write access if the release PR should trigger CI automatically under
the same rules as a user-opened PR.

## Coverage matrix

| Area | Automated evidence |
| --- | --- |
| Publication | Idempotent staging and publication, fail-safe export, managed blob verification |
| Snapshots | Digest-verified files, historical lookups, pinned readers during publication |
| Metadata | Custom JSON fields and query types, read-only SQL, exact versions and SemVer filters |
| Group plans | Pinned snapshot, named components, exact file paths, loading entrypoints, whole-group receipt |
| Downloads | HTTP, mirror fallback, SHA-256 and BLAKE3 verification, Range resume, cache reuse |
| Managed blobs | Streaming import and export, digest mismatch preserves HEAD, verified S3 multipart completion |
| Storage adapters | Local bare Git/LFS, opt-in S3, Hugging Face and ModelScope |
| HF external import | Size and SHA-256 metadata, commit-pinned URIs, opt-in reads from public repositories |
| C ABI | Python `ctypes` publishes snapshots, checks local Git/LFS receipts, and installs over HTTP with progress and Range resume |

Run the native binding smoke test on Linux with:

```bash
cargo build --locked -p artim-ffi --all-features
python3 crates/artim-ffi/tests/smoke.py target/debug/libartim_ffi.so
```

The smoke test starts a local HTTP server and uses a temporary bare Git repository.
It exercises Git/LFS when both `git` and `git-lfs` are installed.

## Benchmark

```bash
cargo run --locked --release -p artim-writer --example registry_benchmark -- 100
```

The optional argument sets the catalog size. The benchmark reports staging and
publication time, the model catalog size, and cold and warm model listing.

## Real Hugging Face test

The test writes a commit and is ignored unless explicitly selected:

```bash
HF_TOKEN=... \
ARTIM_HF_REPO=owner/repository \
ARTIM_HF_PROXY=http://127.0.0.1:7890 \
cargo test -p artim-huggingface \
  --test huggingface_publisher -- --ignored --nocapture
```

`ARTIM_HF_PROXY` is optional. The test verifies publication, exact commit pinning, catalog reads, and expected-parent conflict rejection.

The read-only external-reference test does not publish or download model weights:

```bash
ARTIM_HF_PROXY=http://127.0.0.1:7890 \
cargo test -p artim-huggingface \
  --test huggingface_importer -- --ignored --nocapture
```

It checks Anima's three runtime LFS references at a pinned revision and compares the tokenizer
digest across two MiniLM revisions.

Run the bundle inference test separately with a Python environment containing `numpy`,
`onnxruntime`, `safetensors`, `torch`, and `transformers`:

```bash
cargo build --release -p artim-cli
python experiments/hf_bundle_inference.py --proxy http://127.0.0.1:7890
```

The test downloads about 92 MB from pinned public Hugging Face revisions. It imports and publishes
a local registry, selects each bundle through `pull --sql`, and runs CPU inference with ONNX
Runtime and Transformers. It also checks that removing the ONNX external data file or an indexed
Safetensors shard prevents loading. `--proxy` is optional.

## Real ModelScope test

The test writes two commits and is also ignored unless explicitly selected:

```bash
MODELSCOPE_API_TOKEN=... \
ARTIM_MODELSCOPE_REPO=owner/repository \
ARTIM_MODELSCOPE_PROXY=http://127.0.0.1:7890 \
cargo test -p artim-modelscope \
  --test modelscope_publisher -- --ignored --nocapture
```

`ARTIM_MODELSCOPE_PROXY` is optional. The test verifies two Snapshot publications, historical
commit pinning, branch resolution, catalog reads, and immutable view consistency.

Never commit tokens or print them from tests. Real Hub tests must remain ignored by default to avoid
unexpected remote changes or charges.

## S3-compatible smoke test

Configure the AWS environment for a disposable bucket. The test writes to a unique child
prefix and verifies two snapshot views through separate CLI processes.

```bash
ARTIM_TEST_S3_TARGET=s3://test-bucket/artim \
cargo test --locked -p artim-cli --features s3 --test cli_e2e \
  publishes_and_queries_s3_snapshot_history -- --ignored
```

This workflow checks single-writer publication. Backblaze B2 conditional writes require a
separate provider-specific test before an adapter can claim that capability.
