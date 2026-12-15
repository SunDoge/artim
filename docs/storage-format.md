# Registry storage format

For `local push` and `local pull`, see the [format 4 file log](sync.md#file-log-format-4).
This page describes the separate catalog format used by the Rust and C SDKs.

The registry stores artifact metadata and file references as JSON and JSONL.
`HEAD` is the only mutable published key. `staging/` is private to the writer.

```text
HEAD
snapshots/blake3/<digest>.json
catalogs/models/blake3/<digest>.jsonl
catalogs/model-files/blake3/<digest>.jsonl
catalogs/groups/blake3/<digest>.jsonl
blobs/blake3/<digest>
```

## Snapshots and publication

`HEAD` is a JSON document containing a format version, snapshot ID, sequence,
and the exact digest and size of the snapshot document. Each snapshot references
its parent, its three catalogs, and managed blobs. New snapshots record
`published_at` in UTC RFC 3339 when the writer prepares the publication. Exporting
the same snapshot preserves that timestamp. Immutable references use tagged
`blake3:<hex>` digests. Digests cover the exact stored bytes.

A single writer stages artifact records and groups, materializes the next catalogs,
writes and verifies referenced files, then replaces `HEAD`. Readers open one
snapshot at a time. An older snapshot ID resolves through the verified parent chain.
An incremental export checks that the destination HEAD identifies an ancestor.
It copies and verifies the immutable files added after that snapshot, including
any intermediate snapshots, before advancing the destination HEAD. Files in the
published baseline are reused by digest under the immutable storage contract.

## Segment layout

Format 3 keeps the three snapshot fields `model_catalog`, `model_files_catalog`
and `groups`. Each is an **ordered array** of references. Each reference has
a tagged digest and byte size covering one plain JSONL file. Verify the exact
stored bytes before parsing. Concatenate segments in array order. An empty
array represents an empty table. A snapshot lists its entire
active set, so reading the latest catalog never requires replaying its parents.

The writer keeps each nonempty artifact or group catalog up to 16 KiB
in a single immutable segment. A cold list then reads HEAD, one snapshot
and one artifact segment. Changing a small listing writes a replacement
segment and leaves earlier snapshots intact.

For file references and larger listings the writer keeps matching prefix
segments and writes only the changed suffix. Crossing 16 KiB on append
preserves the earlier single segment. Removing an early record can rewrite
most of the catalog. Normal segments
target 4 MiB, never split a row, and have a writer limit of 32 MiB. On append,
the writer merges the last 16 segments if their
combined size is at most 4 MiB. Older snapshots keep their original
references. These limits apply to metadata, independent of artifact file size.

Readers also accept format 2, where a single reference denotes a plain
`.jsonl` file. A new publication can extend that history. Upgrade readers
before publishing format 3. Format 1 and earlier binary registries still
require rebuilding from manifests.

## Inferred fields

The optional snapshot map `schemas` uses tagged segment digests as keys.
Each entry records `rows` and a `columns` map from top-level field names to
sets of observed non-null JSON types. A null-only field has an empty type
set. The `optional` list identifies keys absent from some rows. The
`nullable` list records explicit JSON nulls. Nested objects and arrays remain
JSON. A segment containing non-model rows also carries a `models` summary
restricted to model rows. Missing `kind` implies a model.

The writer reuses summaries for unchanged segments. Readers merge the
active summaries, union types, and mark fields missing from any nonempty
segment as optional. SQL views project absent fields as NULL. The exported
SQL schema includes built-in columns and marks optional fields nullable.
A reader can infer missing summaries from verified JSONL. Summaries
describe the data and impose no constraints on future publications.

## Local databases

The writer persists staged additions and removals in `staging/writer.sqlite`.
It validates them against the current snapshot, prepares the immutable files,
and records the intended snapshot ID before updating HEAD. A retry after
a crash discards pending operations already published at that HEAD. Keep the
staging directory until publication completes.

SQL readers keep a disposable `catalog.sqlite` in the reader cache. Each
verified segment is imported once per cache. Documents and the set of observed
fields commit together. Connection-local views join only the active segments
of the requested snapshot. The database can contain rows from older snapshots.
Deleting the cache while readers are closed forces a fresh import.

Both databases use SQLite `user_version` and transactional migrations bundled
in the corresponding crate's `migrations/` directory. Remote metadata includes
no executable migrations. Adding a custom JSON field requires no DDL.
The publication manifest excludes the local databases and their journals.
Readers without the SQL feature decode segments directly.

## Catalogs

Each row is one UTF-8 JSON value terminated by LF.

- `models` stores all artifact metadata, including project-defined JSON fields.
  An omitted `kind` denotes a model. New non-model records specify their kind.
  `_artim_id` identifies the record, `_artim_release_seq` orders published
  artifacts, and `_artim_size` gives the sum of installed file bytes.
  `_artim_published_at` records the artifact's first Artim publication as UTC
  RFC 3339 with nine fractional digits for SQL comparisons.
  An optional `_artim_schema` carries the exact JSON Schema text.
- `model_files` has one row per installed artifact path. A row carries
  `model_id`, `path`, optional `role`, `digest`, `size`, `uri`, and a
  complete `blob` reference with tagged digests and all mirror URIs. Non-model
  rows also store `kind`. SQL exposes these catalogs as `artifacts` and
  `artifact_files`, with `artifact_id` as the file join key.
- `groups` carries group IDs, their first Artim `published_at`, and immutable
  installation manifests. A manifest records the mode, runtime, and ordered
  named members. Each member refers to
  an exact artifact ID and can declare an entrypoint relative to its own directory.
  Publication validates references and entrypoints. Use a new group ID for a
  different combination.

Historical records without timestamps retain an unknown publication time.
Subsequent snapshots preserve the original value for each existing record.

SQL can load the artifact and file catalogs independently. Planning loads
the selected snapshot's metadata and produces exact component paths, entrypoints,
file sizes, and digests before any artifact downloads.

## Blobs and distribution

A registry-managed blob uses a relative `blobs/blake3/<digest>` URI and has a
matching BLAKE3 digest. External blobs may reference HTTP mirrors and carry
SHA-256 or BLAKE3. Readers verify all declared digests when installing. The
ModelScope adapter computes the SHA-256 OID for LFS uploads. Static HTTP and
object storage can serve the same paths. Keep `HEAD` on a short TTL or use
revalidation, and cache immutable keys long-term.
