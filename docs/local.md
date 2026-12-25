# Offline file repositories

Use `artim` for immediate file CRUD in a dedicated directory. No server,
remote credentials, Git checkout or publication is required. The Rust API is
[artim-core](../crates/artim-core/src/lib.rs). The local database
is the source of truth. Use [push and pull](sync.md) to exchange
changes with a remote file log. Use separate directories for the SQLite
repository and any filesystem destination.

## Try it

Build the workspace CLI with `cargo build --release --locked -p artim-cli`
and put `target/release` on PATH. This example uses a temporary directory.

```bash
work=$(mktemp -d)
export ARTIM_REGISTRY="$work/repo"
artim init
printf 'weights' > "$work/input"
id=$(artim add "$work/input" --metadata '{"arch":"yolox","width":960}')
artim list
artim inspect "$id" --json
artim sql "SELECT id, size, sha256 FROM file_index WHERE metadata ->> 'width' >= 960" --json

artim update "$id" --name model.onnx --metadata '{"format":"onnx"}'
printf 'new weights' | artim update "$id" --file -
artim verify "$id"
artim get "$id" "$work/restored.onnx"

artim remove "$id"
artim gc --dry-run
artim gc
```

Use `artim --registry PATH ...` to override the directory. Both
`add -` and `update ID --file -` stream stdin. The optional display name is
independent of the source and destination paths. The CLI prints the ID on
successful add, update, get, verify and remove. Pass `--json` for the full
record. Metadata must be a JSON object. Updates use JSON Merge Patch, so
`{"width":null}` removes a key. An empty display name clears it.

## Artifacts

An artifact is a nonempty set of peers with an independent ID and JSON
metadata. Names are optional for files and unnecessary for artifacts.
For example, group two checkpoint shards and an optimizer state:

```bash
a=$(artim add shard-1.bin)
b=$(artim add shard-2.bin)
opt=$(artim add optimizer.bin)
group=$(artim bundle shard="$a" shard="$b" optimizer="$opt" --metadata '{"step":100}')
artim inspect "$group" --json
artim sql "SELECT * FROM artifact_index WHERE metadata ->> 'step' >= 100"
artim sql "SELECT artifact_id, role FROM artifact_files WHERE file_id = '$a'"
artim bundle --id "$group" --metadata '{"validated":true}'
```

Each row in `artifact_files` links an artifact to a file by role. A role
is a label with no path or ordering semantics. A role can repeat for
different files. Each (role, file_id) pair must be unique in the set.
Supplying members to `bundle --id` replaces the whole set. Omitting
members preserves them. Metadata edits use JSON Merge Patch.

Replacing a file affects every artifact referencing its ID in the next
snapshot. To keep earlier checkpoints available in the current index,
add changed files under new IDs. Removing an artifact leaves its files
intact. Remove all references before deleting a file.

Opening an older SQLite repository upgrades it locally. For experimental
schema 2, each file with dependencies becomes a collection containing that
file (role `file`) and its reachable dependencies with their original
roles. Migrate the writer once and publish from it to share the generated
IDs. Remote logs alone cannot reconstruct those experimental links.

## Local layout and invariants

- `index.sqlite` uses [file tables](../crates/artim-core/migrations/001.sql) and
  [artifact tables](../crates/artim-core/migrations/003.sql) (schema 3).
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
- Use a single read-only SQL query with `sql`. JSON properties remain
  typed inside `metadata`. Use `LIMIT` for large results. Direct changes to
  Artim tables or blob paths bypass validation. Back up both the SQLite
  database and blob tree together while writes and GC are stopped.
