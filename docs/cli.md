# Querying and downloading with the CLI

## Browse a snapshot in the terminal

Run `artim --registry ./registry tui` for a local registry, or
`artim --registry ms://owner/repository tui` for a remote one. Use `--snapshot <id>`
to browse a historical snapshot or `--name <model>` to limit the list. The
browser shows format, precision, input resolution, and download size. The
architecture, model size, name, and version columns appear when records declare
those fields. The details panel shows the record ID, additional metadata, and
file paths and sizes.

Use the arrow keys to select a model, Tab to switch to its details, and the
arrow keys to scroll the details. Press Esc or q to exit.

## List, inspect, and download artifacts

Use the global `--registry` option with a local directory, HTTP(S) URL,
`ms://owner/repository[@revision]`, or an `s3://` URL with the S3 feature.
`list` shows artifact records and installation groups. It reads catalog
metadata without opening any blobs. Kinds are publisher-defined identifiers
such as `model`, `dataset`, or `checkpoint`. `group` identifies an installation
manifest.

```bash
artim --registry "$registry_url" list --json
artim --registry "$registry_url" list --kind checkpoint --min-version 1.10
artim --registry "$registry_url" inspect "$artifact_id" --json
artim --registry "$registry_url" pull --id "$artifact_id"
artim --registry "$registry_url" pull training@1.2
```

`inspect --json` returns the artifact kind, ID, snapshot ID, and full document
under `artifact`. Use the ID when several artifacts share a name and version.
`pull --id` also accepts group IDs. The `models` view offers a table with model
properties such as architecture, input dimensions, and precision.

`--version` matches stored text exactly. `--min-version` compares SemVer
precedence, accepts short versions such as `1.2`, and skips labels without SemVer
precedence. Version filters apply to artifacts.

Use `--snapshot <id>` to select an older snapshot through the verified parent chain.

The CLI reports progress in 5% increments and uses the reader's resumable `.artim-part` files.

Remote publication shows upload progress on terminal stderr. Hugging Face reports
logical bytes processed for a commit, while ModelScope LFS and S3 show per-file
progress. Verification and the final `HEAD` update have their own status messages.

## SQL artifact catalog

Each snapshot points to content-addressed JSONL catalogs. `artifacts` exposes
one row per artifact, with `kind` and project-defined fields. `artifact_files`
contains one row per installed path, with `artifact_id`, `kind`, `path`,
`digest`, `size`, `uri`, and an optional `role`. The older `models` and
`model_files` tables select model records alone and use `model_id` on file rows.
Artim prefetches catalogs by table name and reuses imported segments.

```bash
cargo build --release -p artim-cli

artim --registry ./registry sql \
  "SELECT name, version, _artim_size FROM artifacts WHERE input_width = 960 AND format = 'onnx' ORDER BY _artim_release_seq DESC LIMIT 5"

artim --registry https://cdn.example.com/artim sql \
  "SELECT name, version FROM artifacts ORDER BY _artim_release_seq DESC"

artim sql "SELECT artifact_id, path, digest FROM artifact_files WHERE path = 'tokenizer.json'"
```

Use `--snapshot <id>` to pin a historical catalog. `_artim_release_seq` orders
records by publication. `_artim_published_at` is UTC RFC 3339 text with nine
fractional digits, or `NULL` for records published before timestamps were stored.
`version` is text in SQL. For semantic version comparisons,
use `artim list --min-version 1.10`. The CLI enables SQL by default. Build it with
`--no-default-features` to disable SQL queries and the TUI. The HTTP reader SDK defaults
to SQL off. Enable `artim-reader/sql` to use `ReaderBuilder::sql` in Rust.

The SQL engine is SQLite. Submit one read-only query. SQL results have
`columns` and `rows`, including for `SELECT *`. JSON booleans become 0 or 1,
and nested arrays and objects are JSON text. Use `json_extract` or `->>` to
query nested fields. A missing field is NULL if another row supplies that
column. A custom column absent from the entire snapshot is unknown. Avoid
field names that differ only in ASCII case.

```bash
artim sql "SELECT _artim_id, metrics ->> 'epoch' AS epoch FROM artifacts WHERE kind = 'checkpoint' ORDER BY epoch DESC LIMIT 1"
```

Export the tables and columns available in one snapshot as JSON.

```bash
artim --registry ./registry schema db --output schema.json
artim --registry https://cdn.example.com/artim schema db --snapshot "$snapshot_id"
```

The export includes its format `version`, the `snapshot_id`, and a `tables` map.
Each column lists its observed or built-in `types`. A custom field can report
several types. `optional` means the key may be missing from a row, while
`nullable` means a SQL projection can return null. Only the SQL catalogs are
read during export.

Models selected by their properties can omit `name` and `version` in the
manifest. Supply a stable `object_id`. Select `_artim_id` together with the
properties you want to see, then pass the ID to `artim pull --id <OBJECT_ID>`.
To select and download from the same snapshot in one command, pass a read-only
query that returns exactly one row containing `_artim_id`:

```bash
artim --registry ms://owner/repository pull \
  --sql "SELECT _artim_id FROM artifacts WHERE exposes_nms_threshold = TRUE"
```

After publishing the updated [YOLOX example](../examples/yolox-manga-text-detection/artim.toml)
to a local registry, select a model by architecture, model size, and resolution.

```bash
artim --registry ./registry pull \
  --sql "SELECT _artim_id FROM artifacts WHERE arch = 'yolox' AND model_size = 'tiny' AND input_width = 960 AND input_height = 960 AND format = 'onnx'"
```

## Groups and installation plans

Set `snapshot_id` to the value returned by `artim plan` before pulling.

```bash
artim --registry https://cdn.example.com/my-registry list --kind group
artim --registry https://cdn.example.com/my-registry plan --group group:vision-q4@1
artim --registry https://cdn.example.com/my-registry pull \
  --id group:vision-q4@1 --snapshot "$snapshot_id" --output ./models/vision-q4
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

Published catalogs reserve the `_artim_*` fields. Hugging Face and ModelScope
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
