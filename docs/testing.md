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
cargo build --locked --release --workspace --all-features
cargo +1.95.0 check --locked --workspace --all-targets --all-features
```

## Git releases

GitHub Actions runs the workspace checks and the loopback sync tests on pull requests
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

Pull requests also run the file transfer tests on Windows to catch native
filesystem errors during blob installation. The six-platform matrix runs for
an unpublished version on `main` or in a manual workflow run.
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

## Sync tests

The local CLI tests cover CRUD, read-only SQL and cross-process sync.
Run the loopback HF, ModelScope and S3 tests after the release build.

```bash
python3 crates/artim-sync/tests/backends.py target/release/artim
```

The following tests write to disposable destinations under unique prefixes.
They leave remote data behind and may incur charges. Export the credentials
described in [sync.md](sync.md) and select only the intended test.

```bash
ARTIM_HF_REPO=owner/repository cargo test --locked -p artim-cli --test cli_e2e syncs_hf -- --ignored --exact
ARTIM_MODELSCOPE_REPO=owner/repository cargo test --locked -p artim-cli --test cli_e2e syncs_ms -- --ignored --exact
ARTIM_TEST_S3_TARGET=s3://test-bucket/artim cargo test --locked -p artim-cli --test cli_e2e syncs_s3 -- --ignored --exact
```

Each test pushes a file, pulls metadata, renames the file, pushes again,
then downloads and verifies the content in a second repository. B2 conditional
writes require separate provider-specific testing.
