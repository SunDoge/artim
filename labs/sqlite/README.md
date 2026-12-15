# Segmented metadata and a disposable SQLite cache

Run from this directory. The standalone workspace keeps SQLite and Zstandard
out of production dependencies. All stores live in a temporary directory.

```sh
bash ../prepare.sh
cargo test --release --locked
cargo run --release --locked
```

The real v2 writer publishes 1,000 artifacts, then 100 more. They share a
small managed blob and have one file per artifact. This lab exports only
the appended bytes of each verified JSONL catalog into a separate metadata
store. It assumes a stable prefix and deliberately fails on edits or removals.
Each batch is split every 250 rows for demonstration, then compressed at Zstd
level 3. BLAKE3 covers persisted compressed bytes. Manifests list independent
artifact and file segments. A reader verifies each missing segment before
decompressing it (32 MiB maximum decoded size) and commits imports atomically.
Temporary views select only the segments pinned on each connection. A caller
must request files explicitly before joining. The demo promotes width and
format to indexed generated columns. Other fields use SQLite JSON functions.

The release run verifies the same 110 IDs for both engines, joins 1,100 file
rows and switches back to the original 100 matches. Times for repeated queries
are means of 20 calls including result extraction and sorting. GlueSQL opens
the local v2 store and parses JSONL on each call. SQLite reuses a connection
and prepared statement. Compare the reopen measurement for one-shot use.
Traffic counts logical reader GETs and object bytes, excluding protocol
overhead, writer verification and blobs. This does not model network latency.

Keep small catalogs in one segment. Compare incremental transfer against the
printed single compressed catalog size to separate compression from reuse.
The repetitive synthetic records compress particularly well.

This is a local experiment. No CLI integration, untrusted SQL execution,
automatic column discovery, group export, compaction or cache eviction.
For remote use, fetch missing segments before taking the SQLite write lock,
coordinate concurrent imports, and measure cold-open latency over HTTP.
