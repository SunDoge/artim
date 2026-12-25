# File CLI

Use `artim --registry PATH` to select a local SQLite repository. It defaults
to the current directory. Set `ARTIM_REGISTRY` or set `registry` in the
nearest `.artim/config.toml` to avoid repeating the path.

```toml
registry = "./repo"
```

## Commands

| Command | Purpose |
| --- | --- |
| `artim init [PATH]` | Create a repository |
| `artim add FILE --metadata '{"step":10}'` | Import bytes and print a new file ID |
| `artim list` | List files, sizes, names and metadata |
| `artim bundle ROLE=FILE_ID ... [--metadata JSON]` | Create an artifact and print its ID |
| `artim bundle --id ARTIFACT_ID [ROLE=FILE_ID ...] [--metadata JSON]` | Replace supplied membership and patch metadata |
| `artim artifacts` | List artifacts |
| `artim inspect ID` | Inspect a file or artifact |
| `artim update ID --name NAME --file FILE` | Change the name or content while preserving the ID |
| `artim update ID --metadata '{"step":20}'` | Apply a JSON Merge Patch |
| `artim verify ID` | Verify size, SHA-256 and BLAKE3 |
| `artim get ID OUTPUT` | Export a verified file |
| `artim remove ID` | Delete a logical record |
| `artim gc --dry-run` | Preview unreferenced local blobs |
| `artim gc` | Reclaim unreferenced local blobs |
| `artim sql "SELECT * FROM file_index LIMIT 20"` | Run a single read-only SQLite query |
| `artim push REMOTE` | Publish pending file changes |
| `artim pull REMOTE [--metadata-only \| --id ID]` | Synchronize the index and selected content |
| `artim tui` | Browse local files and details with arrows and Tab, quit with q |
| `artim schema db` | Export the local tables, views and column declarations as JSON |
| `artim schema config` | Generate JSON Schema for the configuration file |
| `artim skills` | Print the embedded agent skill |
| `artim completion zsh --install` | Install shell completions |

File commands (except `init`), SQL, GC and sync support `--json`. SQL returns `columns`
and `rows`. Both schema commands support `--output PATH`. The database
schema describes SQLite columns. Custom properties remain in the JSON
`metadata` column.

See [local files](local.md) and [remote file logs](sync.md) for examples.
Set `ARTIM_HF_PROXY` or `ARTIM_HF_CACHE` to override the Hugging Face proxy
and cache directory. The default build includes `s3` and `tui`. SQLite
queries are always available.
