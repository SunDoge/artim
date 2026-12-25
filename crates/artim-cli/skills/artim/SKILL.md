---
name: artim
description: Manage files and JSON metadata with Artim, query the local SQLite index, and synchronize files with Hugging Face, ModelScope, S3 or a local directory.
---

# Artim

Set `ARTIM_REGISTRY` to a local directory or use `artim --registry PATH`.
Use the remote URL as the argument to `pull` or `push`.
Use `--json` for structured command results.

## Find and retrieve files

For a remote file log, pull metadata first. A fresh directory avoids
conflicts with local edits. For an existing offline repository, start with
the schema or listing.

```sh
artim pull "$remote" --metadata-only --json
artim schema db
artim list --json
artim sql "SELECT id, size FROM file_index WHERE metadata ->> 'format' = 'onnx'" --json
```

Select the exact ID from the results. Fetch a missing body by ID and
export it to a new path. Both pull modes refresh the whole index.

```sh
artim pull "$remote" --id "$id" --json
artim inspect "$id" --json
artim get "$id" "$output" --json
```

## Retrieve a collection

Use `artim artifacts --json` to find collections. Inspect the chosen
`art_` ID with `artim inspect "$artifact" --json`. Each entry in `files`
has a role and file_id. Roles can repeat. Fetch all members together with
`artim pull "$remote" --id "$artifact" --json`, then export each file_id
with `artim get` to a distinct destination. A file ID pulls only that file.

## Change and synchronize files

Initialize a new offline repository with `artim init`. Changes take
effect immediately in SQLite. Use `push` to publish them when requested.

```sh
artim add "$input" --metadata '{"step":10}' --json
artim update "$id" --metadata '{"step":20}' --json
artim push "$remote" --json
```

Keep credentials in the environment. Retry an interrupted push with the
same destination and options. On a history conflict, preserve local changes
and inspect the remote in a separate directory.
