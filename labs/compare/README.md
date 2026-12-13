# Local artifact metadata benchmark

A Linux lab, isolated from Artim releases. Requires Rust, clang++, Python 3,
GNU time and /proc. Run from this directory.

```sh
bash ../prepare.sh
bash build.sh native sqlite glue duck
python3 run.py > target/run.csv
```

Use a fresh Cargo target for measuring build time. The command above shares
dependencies between builds. The last argument builds both DuckDB modes.
The release profile strips symbols. Compare the executable sizes to the
native baseline, not the size of an installed Artim CLI. DuckDB includes
JSON and Parquet because this bundled version needs the latter to read Zstd.
Extension auto-installation is disabled.

## Workload

The fixture uses Artim's ArtifactRow serializer. Each size has an original
catalog and an updated catalog with 100 more artifacts. The v2 and segmented
inputs contain the same JSONL records. Compressed segments hold up to 10,000
rows each and the delta is always a separate segment. No network or blobs.
Each engine checks **every returned ID** against deterministic expectations
before and after the append. Each query returns 5% of rows.

```sql
SELECT _artim_id FROM artifacts WHERE width = 960 AND format = 'onnx'
```

- native parses v2 records in Rust and filters without SQL.
- glue calls the current Artim SQL reader against the local v2 store.
  Both v2 paths open and verify the full catalog on each query.
- scan and sqlite use the same rusqlite cache with JSON text, virtual columns
  and a unique ID constraint. Only sqlite has the covering index on
  (width, format, _artim_id). Each batch imports in a single transaction.
- direct uses an in-memory DuckDB view over read_json_auto with union_by_name.
  The append extends the view via UNION ALL BY NAME.
- persist materializes DuckDB columns using CREATE TABLE AS. The delta uses
  an explicit ALTER TABLE for the known new column, then INSERT BY NAME.
  Both DuckDB modes set four threads.

SQLite and DuckDB consume **already local**, trusted compressed segments.
Snapshot resolution, transfer and digest verification for these paths are
outside this microbenchmark. See ../sqlite for verification, snapshot
isolation, lazy file sync and rollback tests. Both SQLite modes and both
DuckDB modes validate the new field and the nested epoch on appended rows.
The lab does not implement general schema migration.

## CSV

- init_ms is wall time for a new process, empty database, first query and
  shutdown. The OS page cache is not cleared. setup_ms and first_ms are
  internal engine setup and first select times.
- reopen_ms is the median of five new processes with unchanged metadata.
  repeat_ms is the median of ten more queries after one warmup in one process.
  The program extracts and sorts the selected IDs. Process times also include
  generating the expected IDs and checking results.
- delta_setup_ms measures engine setup including import where applicable.
  delta_query_ms is the first filter after the append. append_ms includes
  startup, result validation and shutdown. The extra schema check runs in a
  separate process after the append.
  No import step is needed for v2 or a direct view.
- init_rss_mib is the process high-water RSS after the first select, before
  teardown. db_kib is the closed database size after append, excluding inputs.
- nested_ms is the median of five repeated sums of metrics.epoch, excluding
  warmup. SQLite extracts the field from JSON, DuckDB uses a typed struct.
  Neither has an index on epoch. Blank cells indicate an unmeasured case.

Cold and append figures are single samples. Use repeated runs for trends.

## Reference run

See [results.csv](results.csv) for per-cell medians of three runs on Linux
x86-64, Intel Core Ultra 9 285K, Rust 1.100.1, 14 build jobs. The following
are stripped executable sizes in bytes, including the shared fixture code.

| Build | Bytes | MiB above native |
|---|---:|---:|
| native | 1934888 | 0 |
| sqlite | 4385888 | 2.34 |
| glue | 11867120 | 9.47 |
| duck | 52837400 | 48.54 |

First feature build observations during development were about 25 s for
SQLite, 14 s for GlueSQL and 150 s for DuckDB. These shared a Cargo target
with previously built dependencies, included some contention and lock waits,
and preceded final harness edits. Do not use these as clean CI build estimates.
