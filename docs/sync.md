# Incremental file sync

Use `push` and `pull` with a [local SQLite repository](local.md).
Try it offline with two local clients and a separate transport directory.

```bash
work=$(mktemp -d)
remote="file://$work/remote"
artim --registry "$work/a" init
id=$(printf 'weights' | artim --registry "$work/a" add -)
artim --registry "$work/a" push "$remote" --json
artim --registry "$work/a" update "$id" --metadata '{"step":20}'
artim --registry "$work/a" push "$remote" --json

artim --registry "$work/b" pull "$remote" --metadata-only
artim --registry "$work/b" list --json
artim --registry "$work/b" pull "$remote" --id "$id"
artim --registry "$work/b" get "$id" "$work/output"
```

Replace `remote` with a dedicated destination. Create the Hub repository or
bucket beforehand. Use the same URL and options on subsequent runs.

| Target | Configuration |
| --- | --- |
| `hf://owner/repo` | `HF_TOKEN`, default branch `main` |
| `ms://owner/repo` | `MODELSCOPE_API_TOKEN`, default branch `master` |
| `s3://bucket/path` | AWS credentials, `AWS_REGION`, optional `AWS_ENDPOINT_URL`. Requires conditional writes and the default CLI feature `s3`. |
| `file:///absolute/path` | Separate directory for snapshot storage |

Both Hubs support `--branch`, `--proxy` and `--prefix` (default `artim-files`).
Public reads can omit tokens. Only use trusted endpoints with credentials.
Use one writer per destination. HF commits check their parent revision.
ModelScope requires external writer serialization. S3 uses a mutation lock
and a conditional HEAD update. Check your provider before production use.

## File log (format 4)

Each destination stores the following paths under its prefix.

```text
HEAD
snapshots/blake3/<digest>.json
segments/blake3/<digest>.jsonl
blobs/blake3/<digest>
```

Use an empty prefix for the first push. Only file log format 4 is supported.

Each push records the net changes since the last confirmed snapshot.
A UTF-8 JSONL segment contains one operation per line, terminated by LF.
A `put` replaces the entire record for its ID. A `delete` removes the ID.
For example, with abbreviated values for readability,

```jsonl
{"op":"put","id":"…","name":null,"metadata":{"width":960},"blake3":"…","sha256":"…","size":3,"created_at":"…","updated_at":"…"}
{"op":"delete","id":"…"}
```

An `artifact` operation carries the complete collection, including its
`id`, `metadata`, timestamps and `files` array of `{role, file_id}` pairs.
A `delete_artifact` operation removes the collection by ID. Membership
edits alone require no blob uploads. Upgrade readers before publishing
collections. Earlier format 4 binaries reject these additional operations.

Segments target 4 MiB and never split a record. A single line may use up to
32 MiB. The manifest stores `sequence`, a `parent` snapshot reference (null
at the root) and all `segments` in replay order. Each reference contains
the size and BLAKE3 digest of the exact stored bytes. The snapshot ID is
the lowercase hex digest of the manifest. HEAD records format 4, sequence,
snapshot ID and the manifest reference. It advances after verification.

A fresh pull replays the latest manifest's segments to reconstruct the
current SQLite file index. A returning client reads the cached history,
checks ancestry and requests missing segments. The manifest grows with
the segment count. Log compaction is not implemented. Custom SQLite tables,
migrations and database pages stay local.

## Transfer and recovery
- Each destination has its own confirmed snapshot and retry state under
  `.artim-sync/`. Preserve this directory alongside the local repository.
  A push scans local records and compares against that snapshot. Only changed
  records are appended in new segments. Existing segments stay immutable.
  Identical file bytes share one blob.
  Upload verification can incur read traffic. HEAD advances last.
- With `--json`, `changed_blobs` counts distinct new references relative to
  the last confirmed push or pull, including possible reuse after an interrupted
  push. On pull it counts newly downloaded bodies. A no-op push keeps its ID.
  Incrementality is per blob. Replacing part of a file creates a whole new blob.
- Pull creates the local repository if needed. The default downloads missing
  content and verifies all files. `--metadata-only` fetches the index.
  `--id UUID` fetches the index and verifies just the selected file.
  With an `art_` ID it caches all members from one snapshot. Use
  `artim inspect ID --json` and `artim get FILE_ID OUTPUT` for export. Both
  options update the entire local file listing. Download a missing body before
  using `get` or pushing to a different, empty destination.
- Retry the same push after a failed response before editing further. Pull
  refuses to overwrite unpushed edits. Diverged histories require manual
  reconciliation in a fresh directory. There is no automatic merge.
  Removal changes the latest listing. Older snapshots retain their content.
  Local GC only collects unreferenced local files.

Run the offline HTTP adapter tests with
`python3 crates/artim-sync/tests/backends.py target/release/artim`.

## Requests, parallelism and interrupted uploads

After a successful push, an unchanged push checks the live Hub branch against
the commit recorded for the exact HEAD bytes. If the branch moved, Artim
checks the registry history again. S3 reads HEAD directly when no recovery is
pending. With a warm local journal and unchanged remote, the loopback tests
measure one request for each backend. Real services may add redirects or
retries. The local index is still scanned.

- Pull downloads up to four distinct blobs concurrently. Both Hubs verify up
  to four published files at once. ModelScope batches LFS negotiation and
  runs up to four uploads concurrently. HF delegates uploads to the Hub SDK.
  Retry reuses immutable files already available on the Hub. Artim does not
  persist partial Hub uploads.
- S3 publishes up to three objects concurrently. For `push` with blobs
  larger than 16 MiB, Artim keeps up to two parts per object in flight and
  journals the upload ID, part checksums and ETags. Retry the same command
  from the same repository. The source is reread for integrity, and parts
  with matching saved receipts skip network upload. If an upload ID expires
  and S3 reports it missing, retry again to start a new session.
- Keep `.artim-sync/` private. A restarted S3 writer must hold the local
  advisory lock and match the remote lock owner to recover an interrupted
  publication. Never clone a live writer's journal to another machine.
  Losing it during a crash can leave a remote lock requiring manual recovery.
  Configure bucket cleanup of abandoned multipart sessions with enough time
  for retries. Final objects remain ordinary whole blobs.
