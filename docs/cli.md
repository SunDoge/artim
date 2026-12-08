# Querying and downloading with the CLI

## Browse a snapshot in the terminal

Run `artim --registry ./registry tui` for a local registry, or
`artim tui --from ms://owner/repository` for a remote one. Use `--snapshot <id>`
to browse a historical snapshot or `--name <model>` to limit the list. The
browser shows format, precision, input resolution, and download size. The
architecture, model size, name, and version columns appear when records declare
those fields. The details panel shows the record ID, additional metadata, and
file paths and sizes.

Use the arrow keys to select a model, Tab to switch to its details, and the
arrow keys to scroll the details. Press Esc or q to exit.

## List and download model versions

Use `artim models` to list versions, architectures, model sizes, input dimensions,
and download sizes without fetching weights. This works with a local `--registry`
or a remote `--from` source.
For example:

```bash
artim models --from ms://SunDoge/yolox-manga-text-detection
artim models --name encoder --min-version 1.10
```

`--version` matches the stored string exactly, including labels such as `nano-960`.
`--min-version` includes versions at or above the threshold in SemVer precedence.
It accepts short versions such as `1.2` and skips labels with no SemVer precedence.

```bash
artim pull Anima-Turbo@1.1
```

Use `--snapshot <id>` to select an older snapshot through the verified parent chain.

The CLI reports progress in 5% increments and uses the reader's resumable `.refnix-part` files.

Remote publication shows upload progress on terminal stderr. Hugging Face reports
logical bytes processed for a commit, while ModelScope LFS and S3 show per-file
progress. Verification and the final `HEAD` update have their own status messages.

## SQL model catalog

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
records by publication. `_refnix_published_at` is UTC RFC 3339 text with nine
fractional digits, or `NULL` for records published before timestamps were stored.
`version` is text in SQL. For semantic version comparisons,
use `artim models --min-version 1.10`. The CLI enables SQL by default. Build it with
`--no-default-features` for a version without GlueSQL. The HTTP reader SDK defaults
to SQL off. Enable `artim-reader/sql` to use `ReaderBuilder::sql` in Rust.

Export the tables and columns available in one snapshot as JSON.

```bash
artim --registry ./registry schema db --output schema.json
artim schema db --from https://cdn.example.com/artim --snapshot "$snapshot_id"
```

The export includes its format `version`, the `snapshot_id`, and a `tables` map.
Each column lists its observed or built-in `types`. A custom field can report
several types. `optional` means the key may be missing from a row, while
`nullable` means a SQL projection can return null. Only the SQL catalogs are
read during export.

Models selected by their properties can omit `name` and `version` in the
manifest. Supply a stable `object_id`. Select `_refnix_id` together with the
properties you want to see, then pass the ID to `artim pull --id <OBJECT_ID>`.
To select and download from the same snapshot in one command, pass a read-only
query that returns exactly one row containing `_refnix_id`:

```bash
artim pull --from ms://SunDoge/yolox-manga-text-detection \
  --sql "SELECT _refnix_id FROM models WHERE exposes_nms_threshold = TRUE"
```

After publishing the updated [YOLOX example](../examples/yolox-manga-text-detection/artim.toml)
to a local registry, select a model by architecture, model size, and resolution.

```bash
artim --registry ./registry pull \
  --sql "SELECT _refnix_id FROM models WHERE arch = 'yolox' AND model_size = 'tiny' AND input_width = 960 AND input_height = 960 AND format = 'onnx'"
```

## Groups and installation plans

Set `snapshot_id` to the value returned by `artim plan` before pulling.

```bash
artim groups --from https://cdn.example.com/my-registry
artim plan --group group:vision-q4@1 --from https://cdn.example.com/my-registry
artim pull --group group:vision-q4@1 --snapshot "$snapshot_id" \
  --from https://cdn.example.com/my-registry --output ./models/vision-q4
```

`groups` and `plan` print JSON. The plan includes `snapshot_id`, installed paths,
loading entrypoints, file sizes and digests. `total_bytes` is the installed size.
`download_bytes` counts distinct blobs with an empty cache. When a cache is
available to the planner, `estimated_download_bytes` accounts for files with
matching cache metadata. Pull still verifies their digests before use.
`preparation_bytes` reports additional disk space declared by the publisher.
If a member omits `entrypoint`, use its component directory to load it.
The group receipt is published after all components finish. See
[publishing a group](publishing.md#publish-an-installation-group) to create one.

## JSON output and agent skill

To try these commands before the next tagged release, install from this checkout
with `cargo install --locked --path crates/artim-cli`.

On success, `--json` writes one JSON document to stdout. Download progress and
diagnostics go to stderr. Use the exit status to detect failures.

| Command | JSON result |
| --- | --- |
| `status --json` | Local `snapshot_id` and `sequence` |
| `models --json` | `snapshot_id` and `models`, with `id` and the full `model` document in each record |
| `inspect ID --json` | `snapshot_id`, `id`, and `kind`, with the model document or group manifest |
| `groups --json` | `snapshot_id` and `groups`, each with a `group_id` |
| `plan --json` | Installation plan, with the same fields as the default output |
| `sql --json` | SQL result, with the same fields as the default output |
| `pull --json` | `snapshot_id`, `kind`, artifact ID, `destination`, and installed file count |

For an unambiguous model download, pass `models[].id` to `pull --id` and
pass the returned `snapshot_id` to `pull --snapshot`. For a group, use
`groups[].group_id` with `plan --group` and `pull --group`.

Export the built-in skill to a `SKILL.md` file for your agent:

```bash
artim skills > SKILL.md
```

## Configuration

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
catalogs use the reserved `_refnix_*` fields, and Hugging Face and ModelScope
default to the `artim/` registry prefix.

## Generate JSON Schemas

Generate editor- and tool-friendly schemas directly from the compiled CLI:

```bash
# JSON Schema Draft 2020-12
mkdir -p .artim
artim schema manifest --output .artim/artim-manifest.schema.json
artim schema config --output .artim/artim-config.schema.json
```

Without `--output`, schema bytes are written to standard output. Configuration and manifest
root schemas reject unknown keys. Model entries accept custom fields and require at least one
file.
