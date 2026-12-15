# Artim

Artim manages files and searchable JSON metadata in a local SQLite repository.
It stores each distinct file once by BLAKE3 digest and syncs changes with
Hugging Face, ModelScope, S3 or a separate directory.

## Install

Install Artim with mise. The GitHub backend selects the archive for your OS and
architecture.

```bash
mise use -g github:SunDoge/artim
mise exec -- artim --version
```

You can also download an archive for Linux, macOS, or Windows and add the
extracted `artim` or `artim.exe` to your `PATH`.
[GitHub Releases](https://github.com/SunDoge/artim/releases)

With a build that includes `completion` on your shell's `PATH`, run the command
below with your shell name and follow the printed setup instructions.

```bash
artim completion zsh --install
```

To use the file log CLI from this checkout, install it with Rust 1.95 or newer.

```bash
cargo install --locked --path crates/artim-cli
```

## Use

```bash
export ARTIM_REGISTRY=./repo
artim local init
printf 'example' > input.bin
id=$(artim local add input.bin --metadata '{"step":10}')
artim local sql "SELECT id, size FROM file_index WHERE metadata ->> 'step' >= 10"
artim local get "$id" restored.bin
artim local push "file://$PWD/remote"
```

## Documentation

- [Manage local files with SQLite and BLAKE3](docs/local.md)
- [Sync local repositories with HF, ModelScope and S3](docs/sync.md)
- [CLI queries, downloads, and agent skill](docs/cli.md)
- [Legacy catalog SDK and C ABI](docs/sdk.md)
- [Legacy catalog storage format](docs/storage-format.md)
- [Testing and releases](docs/testing.md)

[Apache-2.0](LICENSE)
