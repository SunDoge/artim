# Offline file repositories

Use `artim local` for immediate file CRUD in a dedicated directory. No server,
remote credentials, Git checkout or publication is required. The Rust API is
[artim-repository](../crates/artim-repository/src/lib.rs). The local database
is the source of truth. Use [local push and pull](sync.md) to exchange
changes with a remote file log. Use separate directories for the SQLite
repository and any filesystem destination.

## Try it

Build the workspace CLI with `cargo build --release --locked -p artim-cli`
and put `target/release` on PATH. This example uses a temporary directory.

```bash
work=$(mktemp -d)
export ARTIM_REGISTRY="$work/repo"
artim local init
printf 'weights' > "$work/input"
id=$(artim local add "$work/input" --metadata '{"arch":"yolox","width":960}')
artim local list
artim local inspect "$id" --json
artim local sql "SELECT id, size, sha256 FROM file_index WHERE metadata ->> 'width' >= 960" --json

artim local update "$id" --name model.onnx --metadata '{"format":"onnx"}'
printf 'new weights' | artim local update "$id" --file -
artim local verify "$id"
artim local get "$id" "$work/restored.onnx"

artim local remove "$id"
artim local gc --dry-run
artim local gc
```

Use `artim --registry PATH local ...` to override the directory. Both
`add -` and `update ID --file -` stream stdin. The optional display name is
independent of the source and destination paths. The CLI prints the ID on
successful add, update, get, verify and remove. Pass `--json` for the full
record. Metadata must be a JSON object. Updates use JSON Merge Patch, so
`{"width":null}` removes a key. An empty display name clears it.

## Local layout and invariants

- `index.sqlite` uses [schema version 1](../crates/artim-repository/migrations/001.sql).
  Each addition creates a UUID in `files`. Replacing bytes preserves the ID
  and creation timestamp. `blobs` stores the length and both lowercase hex
  hashes once per distinct content. `file_index` joins the two tables.
- `blobs/<first two hex digits>/<full BLAKE3>` stores immutable bytes.
  BLAKE3 is the storage key. The SHA-256 is over the raw file bytes for
  Git LFS integration. It is distinct from a Git object ID.
- Import streams to a temporary file while hashing. The blob is installed
  without overwriting existing content before SQLite commits the reference.
  An existing blob must match both hashes and the length. An input failure
  leaves the previous record intact. Allow room for one temporary copy.
- `get` verifies the copy before installing it at a new destination in an
  existing directory. `verify` checks the managed file without exporting it.
- `remove` deletes one logical record. Replacement and removal leave old bytes
  for explicit collection. GC holds the SQLite writer lock while removing
  unreferenced digest paths, including orphans from failed commits. Keep
  unrelated files out of the reserved blob tree. GC cannot recover removed
  records or preserve files referenced only by an external database copy.
- Use a single read-only SQL query with `local sql`. JSON properties remain
  typed inside `metadata`. Use `LIMIT` for large results. Direct changes to
  Artim tables or blob paths bypass validation. Back up both the SQLite
  database and blob tree together while writes and GC are stopped.
