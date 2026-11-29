# Artim

Artim helps you publish versioned model artifacts, query their metadata, and
download the exact files needed to run a model or a group of components.
It supports local storage, Hugging Face, ModelScope, and S3-compatible storage.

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

Source installation requires Rust 1.95 or newer:

```bash
cargo install --locked --git https://github.com/SunDoge/artim --tag v0.1.0 artim-cli
```

## Use

Set `registry_url` to your Artim registry URL. Copy an object ID from the listing
and set `model_id` to download that exact variant.

```bash
artim models --from "$registry_url"
artim pull --from "$registry_url" --id "$model_id"
```

For a multi-component model, use `artim groups` and `artim plan` to see what a
runnable installation requires.

## Documentation

- [Publish models and installation groups](docs/publishing.md)
- [CLI queries, downloads, and agent skill](docs/cli.md)
- [Configure a storage backend](docs/backends.md)
- [Use the Rust SDK or C ABI](docs/sdk.md)
- [Storage format](docs/storage-format.md)
- [Testing and releases](docs/testing.md)

[Apache-2.0](LICENSE)
