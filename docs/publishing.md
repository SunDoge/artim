# Publishing artifacts

Use a local registry to stage artifacts and groups. Publish the snapshot locally or through a
[remote storage backend](backends.md).

Writer operations persist in `staging/writer.sqlite` until local publication.
The writer exports immutable plain JSONL segments, a snapshot and the
referenced managed blobs. The Hugging Face publisher verifies the upload before
advancing `HEAD`. Only the published files need to be distributed. See the
[storage format](storage-format.md) for the segment and migration rules.

## Local files and JSON records

An artifact owns a file manifest. Each entry stores a relative install path and an external
HTTP mirror or managed blob key. The artifact record may include extra JSON metadata,
an optional JSON Schema, provenance, licenses, and release notes.

With a local `optimizer.safetensors` file, create and publish a checkpoint as follows.
`store-blob` streams the file into the registry, computes its BLAKE3 digest,
and prints the JSON reference for `artifact.files[].blob`.

```bash
artim init ./registry
blob=$(artim --registry ./registry store-blob ./optimizer.safetensors)
cat > checkpoint.json <<EOF
{
  "id": "checkpoint:training@1.0.0",
  "artifact": {
    "kind": "checkpoint",
    "name": "training",
    "step": 400,
    "version": "1.0.0",
    "format": "safetensors",
    "files": [{"path": "optimizer.safetensors", "blob": $blob}]
  }
}
EOF
artim --registry ./registry add checkpoint.json
artim --registry ./registry publish
artim --registry ./registry status
```

Use a lowercase `kind` such as `dataset`, `checkpoint`, or a project-defined
identifier. The default is `model`, and `group` is reserved for installation
manifests. Existing JSON with a `model` document key can also be staged.

For an external file, supply a relative install `path` and a `blob` object
containing `size`, `digests` such as `sha256:<hex>`, and `uris`. The import
command builds these entries from upstream metadata.

## Import from Hugging Face

Import selected files from an existing Hugging Face model. LFS-backed weights are
referenced by their Hub-reported SHA-256 without downloading them at import time.
The importer loads one file index per repository and revision per manifest.
It fetches small Git files such as tokenizer configs to compute their SHA-256.
Every reference uses a commit-pinned URI and preserves the selected local path:

```toml
# artim.toml -- safe to commit; secrets are never read from this file.
schema = 1

[[artifacts]]
source = "hf://circlestone-labs/Anima@main"
name = "Anima-Turbo"
version = "1.1"
framework = "comfyui"
precision = "bf16"
strip_prefix = "split_files"
description = "Anima Turbo runtime bundle"
release_notes = "Initial Artim manifest"
files = [
  "split_files/diffusion_models/anima-turbo-v1.1.safetensors",
  "split_files/text_encoders/qwen_3_06b_base.safetensors",
  "split_files/vae/qwen_image_vae.safetensors",
]
```

Assuming the registry is initialized at `./registry`, import the selected files
from the manifest and publish:

```bash
artim --registry ./registry import
artim --registry ./registry publish
```

`artim import --artifact Anima-Turbo` selects one entry by name. An `[[artifacts]]` entry can set `kind` to import as another type. Existing `[[models]]` manifests are accepted.
`import-hf` remains available as the explicit one-off form:

```bash
cargo run -p artim-cli -- \
  --registry ./registry \
  import-hf circlestone-labs/Anima \
  --revision main \
  --name Anima-Turbo \
  --version 1.1 \
  --framework comfyui \
  --precision bf16 \
  --strip-prefix split_files \
  --proxy http://127.0.0.1:7890 \
  --include split_files/diffusion_models/anima-turbo-v1.1.safetensors \
  --include split_files/text_encoders/qwen_3_06b_base.safetensors \
  --include split_files/vae/qwen_image_vae.safetensors

cargo run -p artim-cli -- --registry ./registry publish
```

`--include` lists the files that form a runnable model.
`--strip-prefix split_files` preserves the useful ComfyUI paths below that directory. Public source
repositories need no token. Private sources use `HF_TOKEN`. Ordinary Git files
may be up to 8 MiB each at import time.

## Import from ModelScope

ModelScope model manifests can use `source = "ms://owner/repo@revision"`. Import reads the
selected files' SHA-256 digests and sizes from the pinned repository tree. See
[`examples/yolox-manga-text-detection/artim.toml`](../examples/yolox-manga-text-detection/artim.toml)
for a manifest that imports existing ONNX weights. Set `managed = true` on a ModelScope
manifest entry to copy the payload into `blobs/blake3/` after checking its upstream SHA-256.
The version then downloads from its own Registry. Use
`artim pull MODEL@VERSION --from ms://OWNER/REPO` to open a ModelScope Registry and fetch the selected version.

## Custom metadata and downloadable variants

Add model-specific fields directly to a `[[artifacts]]` table. The YOLOX example
records `arch = "yolox"`, `model_size = "nano"` or `"tiny"`, and input dimensions
as separate fields. It also records whether the ONNX model exposes an NMS threshold
input. Import preserves these fields in the model's JSON document, so SQL can select
records by their properties.

```bash
artim sql "SELECT _artim_id, model_size FROM models WHERE arch = 'yolox' AND exposes_nms_threshold = TRUE AND input_height = 960"
```

To distribute several formats or quantizations from one checkpoint, declare one
`[[artifacts]]` entry per downloadable variant. Give the entries the same
`source_checkpoint_id` and set `format` and `precision` independently. Put all
files needed by one variant in that entry's `files` list, including any external
ONNX data files or tokenizer configs. The checkpoint ID is a grouping field with
no separate checkpoint record required.

The [MiniLM example](../examples/all-minilm-l6-v2/artim.toml) imports three variants
from a pinned Hugging Face revision. After importing and publishing the manifest,
list their formats and precision with:

```bash
artim sql 'SELECT source_checkpoint_id, format, precision, _artim_size FROM models'
```

## Model schemas

An entry can set `schema = "model.schema.json"` to validate its final document at publication.
The path is relative to the manifest. Artim preserves the exact schema bytes with the model record,
and `artim inspect <object-id> --schema` prints them. Use self-contained schemas with local
references such as `#/$defs/...`.

## Licenses and provenance

To bind a license to a model version, add this table below its `[[artifacts]]` entry:

```toml
[[models.licenses]]
name = "Upstream license"
document = "./licenses/LICENSE.upstream.md"
source_uri = "https://example.com/upstream/pinned-revision/LICENSE.md"
# applies_to = "vae/decoder.safetensors" # optional installed artifact path
```

Import embeds the exact document bytes and their BLAKE3 digest in the model manifest, up to
1 MiB combined per model. The HF importer also records the resolved source commit and original
file paths. Use `ArtimReader::model_manifest` to read the documents without fetching weights.
Repository-root licenses and notices can also be published using `--hf-file`.

## Publish an installation group

A repository can publish an immutable group for each supported installation plan. For example,
save this manifest as `vision-q4.json` after staging the referenced components:

```json
{
  "mode": "vision",
  "quantization": "Q4_K_M",
  "runtime": { "name": "llama.cpp" },
  "recommended": true,
  "description": "Image and text input with the F16 vision projector.",
  "members": [
    { "name": "llm", "model_id": "model:llm@q4", "entrypoint": "model.gguf",
      "description": "Language model used for generation." },
    { "name": "vision", "model_id": "model:vision@f16", "entrypoint": "mmproj.gguf",
      "description": "Vision projector required for image input." }
  ]
}
```

```bash
artim --registry ./registry add-group group:vision-q4@1 vision-q4.json
artim --registry ./registry publish
```

Use the [CLI group commands](cli.md#groups-and-installation-plans) to inspect and
install the published combination. A new combination gets a new group ID. For a
DSpark build, publish a separate plan with `features: ["dspark"]`, the drafter
member, and the runtime version or build identifier in `runtime.version`.

Use `install_paths` on a member when a launcher requires a specific directory
layout. Map paths within the source model to paths relative to the group output.
For example, `"install_paths": {"source.gguf": "runtime/model.gguf"}` installs
that file as `runtime/model.gguf`. The same mapping resolves the member's
entrypoint. Files without a mapping keep their default component paths.
Set `preparation_bytes` on the group if the launcher needs additional space to
generate files after the download.
