---
name: artim
description: Manage files and JSON metadata with Artim, query the local SQLite index, and synchronize files with Hugging Face, ModelScope, S3 or a local directory.
---

# Artim

Set `ARTIM_REGISTRY` to a local directory or use `artim --registry PATH`.
Use the remote URL as the argument to `local pull` or `local push`.
Use `--json` for structured command results.

## Find and retrieve files

For a remote file log, pull metadata first. A fresh directory avoids
conflicts with local edits. For an existing offline repository, start with
the schema or listing.

```sh
artim local pull "$remote" --metadata-only --json
artim schema db
artim local list --json
artim local sql "SELECT id, size FROM file_index WHERE metadata ->> 'format' = 'onnx'" --json
```

Select the exact ID from the results. Fetch a missing body by ID and
export it to a new path. Both pull modes refresh the whole index.

```sh
artim local pull "$remote" --id "$id" --json
artim local inspect "$id" --json
artim local get "$id" "$output" --json
```

## Change and synchronize files

Initialize a new offline repository with `artim local init`. Changes take
effect immediately in SQLite. Use `local push` to publish them when requested.

```sh
artim local add "$input" --metadata '{"step":10}' --json
artim local update "$id" --metadata '{"step":20}' --json
artim local push "$remote" --json
```

Keep credentials in the environment. Retry an interrupted push with the
same destination and options. On a history conflict, preserve local changes
and inspect the remote in a separate directory.
