# GlueSQL over JSONL

```bash
cargo run --locked --release --manifest-path experiments/gluesql-jsonl/Cargo.toml
cargo test --locked --release --manifest-path experiments/gluesql-jsonl/Cargo.toml
```

The benchmark generates one JSON document per model release. GlueSQL 0.21.0 scans the
JSONL file without an index. The timed SQL combines equality and numeric range
filters, sorts the matching releases, and returns the latest five.

| Versions | Catalog bytes | Open + first query | Warm p50 | Warm p95 |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 15,507 | 1.341 ms | 0.312 ms | 0.620 ms |
| 10,000 | 1,911,014 | 28.487 ms | 27.040 ms | 27.313 ms |

Measured in a release build on an Intel Core Ultra 9 285K, with 200 warm samples
per size. Queries include SQL parsing and file scanning. Data is freshly written
to a local temporary directory before timing. This measures neither cold disk I/O
nor network fetches.

The test copies the old catalog into a new snapshot directory and appends four
releases there. An open reader continues to get the old results, and the new
snapshot can query the newly introduced boolean field. Older records return SQL
`NULL` for that field. The catalog uses a numeric `release_seq` for comparison
and sorting. This key represents publication order. SQL sorts version strings
lexicographically, as the test demonstrates with `1.9.0` and `1.10.0`.
