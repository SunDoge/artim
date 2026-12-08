# Storage backends

Publish through one writer per registry. See the [storage format](storage-format.md) for the
snapshot and verification protocol.

## Hugging Face

Set `HF_TOKEN` in the environment or an ignored `.env` file to publish through
the Hugging Face commit API. See [`.env.example`](../.env.example) for the format.

```bash
cargo run -p artim-cli -- \
  --registry ./registry \
  publish \
  --hf-repo owner/repository \
  --hf-proxy http://127.0.0.1:7890 \
  --hf-file ./README.md=README.md \
  --hf-file ./LICENSE=LICENSE

cargo run -p artim-cli -- \
  sync-hf owner/repository ./hf-reader \
  --proxy http://127.0.0.1:7890
```

The HF publisher resolves the branch parent, optionally checks `--hf-expected-parent`, and
verifies reused files at that commit. It uploads and verifies new files in a preparation commit,
then advances Registry `HEAD` in a separate conditional commit. `sync-hf` pins a
branch or revision to a commit SHA, verifies immutable content, and only installs local `HEAD`
after all files needed by that snapshot are present. Public repositories can be read without a
token. Repeated `--hf-file LOCAL=REMOTE` flags add or replace small repository-level metadata in
the preparation commit. These paths cannot overlap the immutable Registry prefix.
New publications default to `artim/`. For an existing Hugging Face registry
under another prefix, pass `--hf-prefix` to `publish` or `--prefix` to `sync-hf`.

## ModelScope

Publish through ModelScope's native commit and LFS APIs (the CLI reads
`MODELSCOPE_API_TOKEN` from the environment or an ignored `.env` file):

```bash
cargo run -p artim-cli -- \
  --registry ./registry \
  publish \
  --ms-repo owner/repository \
  --ms-proxy http://127.0.0.1:7890

cargo run -p artim-cli -- \
  sync-ms owner/repository ./modelscope-reader \
  --proxy http://127.0.0.1:7890
```

ModelScope publication runs in `SingleWriter` mode because its commit API has no verified
expected-parent precondition. It uploads and verifies immutable content first, then commits only
`HEAD` as the publication boundary. Readers resolve a branch or tag through the ModelScope commits API, pin the
resulting commit SHA, and fetch only the catalogs the command needs. ModelScope LFS
uses its required SHA-256 OID while registry-owned content remains addressed by BLAKE3.
ModelScope also defaults to `artim/`. Use `--ms-prefix` to publish to another
prefix or `sync-ms --prefix` to read it.

## S3-compatible storage

Build the CLI with `cargo build --release -p artim-cli --features s3` to publish
to S3 and run signed SQL queries. Use an
existing bucket and configure `AWS_REGION` and standard AWS credentials. Set
`AWS_ENDPOINT_URL` for a custom endpoint. `AWS_ALLOW_HTTP=true` enables plain HTTP
for local test endpoints.

```bash
artim --registry ./registry publish-s3 s3://my-bucket/artim
artim sql --from s3://my-bucket/artim "SELECT name, version FROM models"
```

Artim uploads and verifies immutable files before updating the remote `HEAD`
with a conditional PUT (`If-None-Match: *` for the first snapshot, `If-Match`
on the observed ETag for subsequent updates) so concurrent writers fail with a
CAS conflict instead of silently clobbering `HEAD`. A public bucket or CDN can
serve the same keys to the HTTP reader. The S3 integration test is opt-in and
writes to a unique child prefix of `ARTIM_TEST_S3_TARGET`.

S3 publication, compaction, and GC coordinate through a conditional
`locks/mutation` object in the registry prefix. If a process is terminated
while holding it, confirm the owner has stopped before clearing the lock
object in the bucket. The lock has no automatic expiration.

## Large managed blobs

Managed blob uploads stream from disk. S3 uses multipart uploads above 16 MiB,
with at most two parts in flight, and streams the object back for verification.
ModelScope streams its LFS PUT, and Hugging Face uses the SDK's file-backed Xet
mode when negotiated by the Hub.
The Hugging Face SDK can buffer inline commits when the Hub selects regular storage
or declines Xet transfer.
