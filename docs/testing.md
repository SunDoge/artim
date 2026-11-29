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
and pushes to `main`. The CLI matrix uses Rust 1.95.0 and `cargo-zigbuild`
0.24.1 with Zig 0.16.0 on macOS and 0.15.2 on Windows and Linux. Each target
runs the executable on its own platform before archiving it with the license.

`setup-rust-toolchain` caches Cargo dependencies and compiled dependency
artifacts for both the workspace checks and the CLI matrix. Matrix entries have
separate caches by runner, Rust target, Zig and `cargo-zigbuild` version, and
macOS SDK version where applicable. `setup-zig` also caches Zig's build data.
Run the workflow manually on `main` to warm all six targets before a release.
PRs can restore caches from `main`, and caches saved by a PR are scoped to it.

| Platform | Architectures | Archive |
| --- | --- | --- |
| Linux (static musl) | x86-64 and ARM64 | `.tar.gz` |
| macOS | Intel and Apple Silicon | `.tar.gz` |
| Windows | x86-64 and ARM64 | `.zip` |

Pull requests run the workspace checks and FFI smoke test. The six-platform
matrix runs for an unpublished version on `main` or in a manual workflow run.
Manual runs produce test artifacts. For a new version on `main`, release-plz
creates a Git tag and drafts the GitHub Release. The workflow verifies the tag
is in `main` history and points to the source tree used for the binaries before
uploading the archives and `SHA256SUMS` and publishing the draft. Rerun the
failed publish job to reuse its uploaded archives. If a release stops after
tagging, a subsequent `main` run can also finish it from that tag.
Release-plz prepares release PRs with the shared workspace version and changelog.

The Git-only configuration uses tags to find previous releases and skips Cargo
registry publication. Install an older tag without binary assets from source:

```bash
cargo install --locked --git https://github.com/SunDoge/artim --tag v0.1.0 artim-cli
```

The release PR job uses `GITHUB_TOKEN` by default. To open PRs with that token,
enable **Allow GitHub Actions to create and approve pull requests** in the
repository's Actions settings. Approve the generated PR's CI runs from the PR
page. To start those runs automatically, set `RELEASE_PLZ_TOKEN` to an app or
personal access token with Contents and Pull requests write access.

## Coverage matrix

| Area | Automated evidence |
| --- | --- |
| Publication | Idempotent staging and publication, fail-safe export, managed blob verification |
| Snapshots | Digest-verified files, historical lookups, pinned readers during publication |
| Metadata | Custom JSON fields and query types, read-only SQL, exact versions and SemVer filters |
| Group plans | Pinned snapshot, named components, exact file paths, loading entrypoints, whole-group receipt |
| Downloads | HTTP, mirror fallback, SHA-256 and BLAKE3 verification, Range resume, cache reuse |
| Managed blobs | Streaming import and export, digest mismatch preserves HEAD, verified S3 multipart completion |
| Storage adapters | Opt-in S3, Hugging Face and ModelScope |
| HF external import | Size and SHA-256 metadata, commit-pinned URIs, opt-in reads from public repositories |
| C ABI | Python `ctypes` publishes local snapshots and installs over HTTP with progress and Range resume |

Run the native binding smoke test on Linux with:

```bash
cargo build --locked -p artim-ffi --all-features
python3 crates/artim-ffi/tests/smoke.py target/debug/libartim_ffi.so
```

The smoke test starts a local HTTP server backed by a temporary Artim registry.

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
