# Registry storage format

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
Format 2 uses the `_artim_*` catalog fields. To move a format 1 registry or an
earlier binary registry to format 2, build a new registry from its source
manifests.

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

SQL loads only the two artifact catalogs used by the statement. Planning loads
the selected snapshot's metadata and produces exact component paths, entrypoints,
file sizes, and digests before any artifact downloads.

## Blobs and distribution

A registry-managed blob uses a relative `blobs/blake3/<digest>` URI and has a
matching BLAKE3 digest. External blobs may reference HTTP mirrors and carry
SHA-256 or BLAKE3. Readers verify all declared digests when installing. The
ModelScope adapter computes the SHA-256 OID for LFS uploads. Static HTTP and
object storage can serve the same paths. Keep `HEAD` on a short TTL or use
revalidation, and cache immutable keys long-term.
