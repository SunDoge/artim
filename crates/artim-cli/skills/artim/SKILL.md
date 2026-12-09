---
name: artim
description: Use the Artim CLI to discover model versions and runnable groups in an Artim registry, inspect installation plans, and download the exact files for a selected snapshot.
---

# Artim

Use the registry URL supplied for the task with `--from`. Artim also accepts
`ARTIM_REGISTRY_URL` or `registry_url` in `.artim/config.toml`. For a local
registry, use `artim --registry PATH` with `status`, `models`, `inspect`, or
`plan`.

## Select a model version

```sh
artim --registry "$registry" list --name "$name" --json
```

Read `snapshot_id` and `models[].id` from the result. Each row's `model`
contains the version, custom metadata, and file references. Use `--version`
for exact labels and `--min-version` for a SemVer lower bound. If several
variants match, use their metadata to select one that fits the task.

```sh
artim --registry "$registry" pull --id "$model_id" --snapshot "$snapshot_id" --output "$destination" --json
```

The result contains the installed `destination`, `snapshot_id`, and file count.
JSON is on stdout. Read stderr for progress or diagnostics if a command fails.

## Select a runnable group

Use a group when multiple components must work together, such as an LLM and
a vision projector.

```sh
artim --registry "$registry" list --kind group --json
artim --registry "$registry" plan --group "$group_id" --snapshot "$snapshot_id" --json
artim --registry "$registry" pull --group "$group_id" --snapshot "$snapshot_id" --output "$destination" --json
```

Read `snapshot_id` and `groups[].group_id` from the listing. The plan lists
required files, sizes, and component entrypoints. Use the paths relative to
the installation directory to load each component. Planning uses metadata only.

## Query custom metadata

If the CLI has SQL enabled, use `artim --registry "$registry" sql --snapshot "$snapshot_id" --json`
with a read-only SELECT. Select `_artim_id` from `models` to get an ID for
`pull --id`. For example, pass
`SELECT _artim_id, format FROM artifacts WHERE format = 'onnx'` as the statement.
