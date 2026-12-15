# Real model metadata

Run explicitly from the workspace root with Python 3.11+ and the zstd CLI
(the latter is used only to estimate compression savings).

```sh
cargo build --release --locked -p artim-cli
python3 labs/real-metadata/measure.py target/release/artim
```

Append one or more case names to select a subset, for example `gguf anima`.
The script uses the Artim HF importer with fixed commits, reads public
repository indexes and downloads small non-LFS files for hashing. Weights
remain external references. Publication and HTTP serving use temporary local
directories. Nothing is published to the Hub.

Each case starts with an empty registry. Successive rows with the same case
name append one variant at a time. The MiniLM inputs come from the workspace
example. Qwen3-32B includes 17 weight shards and seven companion files.
DeepSeek-V3 includes just the 163 weight shards to isolate file fanout.

Compare [before.csv](before.csv) with [results.csv](results.csv) for the
16 KiB single-segment listing policy. artifact_bytes and file_bytes measure the two
new JSONL segments. Add snapshot_bytes and head_bytes for the total metadata
written by that publication. zstd_bytes compares the same two segments
compressed separately at level 3 without checksums. The shared column counts
distinct digests referenced by earlier variants. Shared files still get
per-artifact path records. The script checks the SQL file count and that no
managed blob was created.

list_gets and list_bytes measure a new CLI process listing the whole registry
over loopback HTTP with a cold cache. The script checks the IDs, exactly three cold GETs (HEAD, snapshot and one
artifact segment), and one HEAD GET from a second process with the same cache. Counts
exclude HTTP headers, TLS, Git objects and any hosting API overhead.
Timestamps and digest strings can change compressed sizes slightly.
