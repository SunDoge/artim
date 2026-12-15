use artim_core::model_group::ModelGroup;
use artim_core::{Artifact, ArtifactRecord, LicenseDocument, Model, ModelRecord, SnapshotReader};
use artim_huggingface::{
    HuggingFaceCheckout, HuggingFaceModelImportSpec, HuggingFaceModelImporter, HuggingFacePublisher,
};
use artim_modelscope::{ModelScopeCheckout, ModelScopePublisher, ModelScopeReadStore};
use artim_writer::{GcOptions, RegistryWriter, UploadEvent, UploadProgress};

use artim_reader::{ArtimReader, DownloadEvent, ModelVersion, ModelVersionFilter, ReaderBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu, ensure};
use std::{
    collections::HashMap,
    io::{IsTerminal, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use usage_rs::{Args, Cli, Config, Subcommands, ValueEnum, completion::Completion};

mod local;
#[cfg(feature = "tui")]
mod tui;

#[derive(Debug, Cli)]
#[usage(bin = "artim", version = env!("CARGO_PKG_VERSION"), about = "Publish, plan, and download artifacts", completion)]
struct App {
    /// Local registry directory or remote registry URL
    #[usage(long, global)]
    registry: Option<PathBuf>,
    #[usage(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommands)]
enum Command {
    Local(local::Options),
    Init(Init),
    Add(Add),
    StoreBlob(StoreBlob),
    AddGroup(AddGroup),
    Remove(Remove),
    Compact(Compact),
    Gc(Gc),
    Import(Import),
    ImportHf(ImportHf),
    Publish(Box<Publish>),
    #[cfg(feature = "s3")]
    PublishS3(PublishS3),
    SyncHf(SyncHf),
    SyncMs(SyncMs),
    Status(Status),
    Inspect(Inspect),
    #[cfg(feature = "sql")]
    Sql(SqlCommand),
    List(List),
    Models(Models),
    #[cfg(feature = "tui")]
    Tui(tui::Options),
    Groups(GroupSource),
    Plan(Plan),
    Pull(Pull),
    Schema(SchemaCommand),
    Skills(Skills),
    /// Generate or install shell completions
    Completion(Completion),
}

/// Operational settings loaded from environment variables and `.artim/config.toml`.
#[derive(Debug, Config, Deserialize, JsonSchema)]
#[serde(default)]
#[schemars(deny_unknown_fields)]
struct Settings {
    /// Local registry directory
    #[usage(env = "ARTIM_REGISTRY", default = ".")]
    registry: PathBuf,
    /// Default remote registry URL for read commands
    #[usage(env = "ARTIM_REGISTRY_URL")]
    registry_url: Option<String>,
    /// HTTP(S) proxy for Hugging Face metadata requests
    #[usage(env = "ARTIM_HF_PROXY")]
    hf_proxy: Option<String>,
    /// Hugging Face metadata cache directory
    #[usage(env = "ARTIM_HF_CACHE")]
    hf_cache: Option<PathBuf>,
    /// HTTP cache directory used by the read-only client
    #[usage(env = "ARTIM_READER_CACHE")]
    reader_cache: Option<PathBuf>,
    /// HTTP(S) proxy used by the read-only client
    #[usage(env = "ARTIM_READER_PROXY")]
    reader_proxy: Option<String>,
    /// Parent directory for downloaded models
    #[usage(env = "ARTIM_DOWNLOAD_DIR", default = "models")]
    download_dir: PathBuf,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            registry: PathBuf::from("."),
            registry_url: None,
            hf_proxy: None,
            hf_cache: None,
            reader_cache: None,
            reader_proxy: None,
            download_dir: PathBuf::from("models"),
        }
    }
}

/// Initialize a local registry
#[derive(Debug, Args)]
struct Init {
    path: Option<PathBuf>,
}
/// Stage an artifact from a JSON record
#[derive(Debug, Args)]
struct Add {
    file: PathBuf,
}
/// Stream a local artifact into the registry and print its JSON blob reference
#[derive(Debug, Args)]
struct StoreBlob {
    file: PathBuf,
}

/// Stage an immutable installation plan from a JSON group manifest
#[derive(Debug, Args)]
struct AddGroup {
    id: String,
    manifest: PathBuf,
}
/// Stage removal of a published artifact or group from the next snapshot
#[derive(Debug, Args)]
struct Remove {
    id: String,
    /// Remove an installation group
    #[usage(long)]
    group: bool,
}
/// Collapse snapshot history into a single root snapshot so removed objects can be garbage-collected
#[derive(Debug, Args)]
struct Compact {
    /// Optional remote S3 target (s3://bucket[/prefix]); defaults to the local registry
    #[cfg(feature = "s3")]
    #[usage(long)]
    target: Option<String>,
}
/// Delete unreachable snapshots, catalogs, and managed blobs
#[derive(Debug, Args)]
struct Gc {
    /// Optional remote S3 target (s3://bucket[/prefix]); defaults to the local registry
    #[cfg(feature = "s3")]
    #[usage(long)]
    target: Option<String>,
    /// Report unreachable objects without deleting them
    #[usage(long)]
    dry_run: bool,
    /// Minimum age in seconds before an unreachable object may be deleted (default: 3600)
    #[usage(long)]
    min_age_secs: Option<u64>,
}
/// Import artifacts declared by a project `artim.toml`
#[derive(Debug, Args)]
struct Import {
    /// Project manifest path
    #[usage(default = "artim.toml")]
    manifest: PathBuf,
    /// Import only this logical artifact name; repeat to select several
    #[usage(long)]
    artifact: Vec<String>,
    #[usage(long)]
    model: Vec<String>,
    /// Override the HTTP(S) proxy used for source repository API traffic
    #[usage(long)]
    proxy: Option<String>,
    /// Override the Hugging Face metadata cache directory
    #[usage(long)]
    cache: Option<PathBuf>,
}
/// Import selected Hugging Face LFS files as an external model manifest
#[derive(Debug, Args)]
struct ImportHf {
    /// Source Hugging Face model repository in owner/name form
    repository: String,
    /// Source branch, tag, or commit; it is resolved to an immutable commit
    #[usage(long, default = "main")]
    revision: String,
    /// Logical model name exposed to readers
    #[usage(long)]
    name: String,
    /// Logical immutable model version
    #[usage(long)]
    version: String,
    /// Repository-relative source file; repeat for every required runtime file
    #[usage(long)]
    include: Vec<String>,
    /// Remove this repository prefix from installed artifact paths
    #[usage(long)]
    strip_prefix: Option<String>,
    /// Stable Object ID; defaults to model:<name>@<version>
    #[usage(long)]
    object_id: Option<String>,
    #[usage(long)]
    precision: Option<String>,
    #[usage(long)]
    framework: Option<String>,
    #[usage(long)]
    description: Option<String>,
    #[usage(long)]
    release_notes: Option<String>,
    /// HTTP(S) proxy URL used for Hugging Face API traffic
    #[usage(long)]
    proxy: Option<String>,
    /// Hugging Face client cache directory
    #[usage(long)]
    cache: Option<PathBuf>,
}
/// Publish staged events as a new immutable snapshot
#[derive(Debug, Args)]
struct Publish {
    /// Also publish the resulting snapshot to this Hugging Face model repository (owner/name)
    #[usage(long)]
    hf_repo: Option<String>,
    /// Hugging Face branch used as the publication pointer
    #[usage(long, default = "main")]
    hf_branch: String,
    /// Directory prefix inside the Hugging Face repository
    #[usage(long, default = "artim")]
    hf_prefix: String,
    /// HTTP(S) proxy URL used for Hugging Face API traffic
    #[usage(long)]
    hf_proxy: Option<String>,
    /// Hugging Face client cache directory
    #[usage(long)]
    hf_cache: Option<PathBuf>,
    /// Require the Hugging Face branch to still point at this commit
    #[usage(long)]
    hf_expected_parent: Option<String>,
    /// Add or replace a repository file as LOCAL=REMOTE; repeat for README/LICENSE/NOTICE
    #[usage(long)]
    hf_file: Vec<String>,
    /// Also publish the resulting snapshot to this ModelScope model repository (owner/name)
    #[usage(long)]
    ms_repo: Option<String>,
    /// ModelScope branch used as the publication pointer
    #[usage(long, default = "master")]
    ms_branch: String,
    /// Directory prefix inside the ModelScope repository
    #[usage(long, default = "artim")]
    ms_prefix: String,
    /// HTTP(S) proxy URL used for ModelScope API traffic
    #[usage(long)]
    ms_proxy: Option<String>,
}
/// Publish the registry to an S3 bucket/prefix using one external writer
#[cfg(feature = "s3")]
#[derive(Debug, Args)]
struct PublishS3 {
    /// Destination s3://bucket[/prefix]. Connection settings use AWS environment variables.
    target: String,
}
/// Materialize a commit-pinned Hugging Face registry into a local directory
#[derive(Debug, Args)]
struct SyncHf {
    repository: String,
    destination: PathBuf,
    #[usage(long, default = "main")]
    revision: String,
    #[usage(long, default = "artim")]
    prefix: String,
    #[usage(long)]
    proxy: Option<String>,
    #[usage(long)]
    cache: Option<PathBuf>,
}
/// Open a commit-pinned ModelScope registry with an on-demand local cache
#[derive(Debug, Args)]
struct SyncMs {
    repository: String,
    destination: PathBuf,
    #[usage(long, default = "master")]
    revision: String,
    #[usage(long, default = "artim")]
    prefix: String,
    #[usage(long)]
    proxy: Option<String>,
}
/// Print the current snapshot
#[derive(Debug, Args)]
struct Status {
    /// Print the snapshot ID and sequence as JSON
    #[usage(long)]
    json: bool,
}
/// Inspect an object by ID
#[derive(Debug, Args)]
struct Inspect {
    id: String,
    #[usage(long)]
    snapshot: Option<String>,
    /// Print the JSON Schema attached to this object.
    #[usage(long)]
    schema: bool,
    /// Include the record ID, kind, and snapshot ID in the JSON output
    #[usage(long)]
    json: bool,
}
/// Run one read-only SQL query against the registry catalog
#[cfg(feature = "sql")]
#[derive(Debug, Args)]
struct SqlCommand {
    statement: String,
    /// Static HTTPS registry URL, ms://owner/repository[@revision], or s3://bucket[/prefix] with the s3 feature
    #[usage(long)]
    from: Option<String>,
    #[usage(long)]
    snapshot: Option<String>,
    #[usage(long)]
    proxy: Option<String>,
    /// Print compact JSON
    #[usage(long)]
    json: bool,
}

/// List published artifacts and installation groups
#[derive(Debug, Args)]
struct List {
    /// Read a historical snapshot
    #[usage(long)]
    snapshot: Option<String>,
    /// Override the HTTP(S) proxy
    #[usage(long)]
    proxy: Option<String>,
    /// Filter by artifact kind (e.g. model, dataset, checkpoint, or group)
    #[usage(long)]
    kind: Option<String>,
    /// Filter by name
    #[usage(long)]
    name: Option<String>,
    /// Match the exact stored version
    #[usage(long)]
    version: Option<String>,
    /// Match versions at or above this SemVer threshold
    #[usage(long)]
    min_version: Option<String>,
    /// Print machine-readable JSON
    #[usage(long)]
    json: bool,
}

/// List model versions with their variants, input resolutions, and download sizes
#[derive(Debug, Args)]
struct Models {
    #[usage(flatten)]
    source: RegistryReadOptions,
    #[usage(long)]
    name: Option<String>,
    /// Match the exact stored version string
    #[usage(long)]
    version: Option<String>,
    /// Match versions greater than or equal to this SemVer version
    #[usage(long)]
    min_version: Option<String>,
    /// Print model records with IDs and the pinned snapshot as JSON
    #[usage(long)]
    json: bool,
}

/// Select the registry snapshot for a read command.
#[derive(Debug, Default, Args)]
struct RegistryReadOptions {
    /// Static registry URL or ms://owner/repository[@revision]
    #[usage(long)]
    from: Option<String>,
    /// Read a historical snapshot
    #[usage(long)]
    snapshot: Option<String>,
    #[usage(long)]
    proxy: Option<String>,
}
/// List available installation plans as JSON
#[derive(Debug, Args)]
struct GroupSource {
    /// Static registry URL or ms://owner/repository[@revision]
    #[usage(long)]
    from: Option<String>,
    #[usage(long)]
    snapshot: Option<String>,
    #[usage(long)]
    cache: Option<PathBuf>,
    #[usage(long)]
    proxy: Option<String>,
    /// Print machine-readable JSON with the pinned snapshot
    #[usage(long)]
    json: bool,
}

/// Resolve a group to its exact files and loading entrypoints as JSON
#[derive(Debug, Args)]
struct Plan {
    #[usage(long)]
    group: String,
    #[usage(flatten)]
    source: GroupSource,
}

/// Download one artifact or an entire installation group
#[derive(Debug, Args)]
struct Pull {
    /// Artifact selector in name@version form
    model: Option<String>,
    /// Artifact or group ID returned by list
    #[usage(long)]
    id: Option<String>,
    /// Group manifest ID
    #[usage(long)]
    group: Option<String>,
    /// Read-only SQL query returning exactly one row with _artim_id
    #[cfg(feature = "sql")]
    #[usage(long)]
    sql: Option<String>,
    /// Open this historical snapshot through the verified parent chain
    #[usage(long)]
    snapshot: Option<String>,
    /// Static registry URL or ms://owner/repository[@revision]
    #[usage(long)]
    from: Option<String>,
    /// Exact destination directory; defaults to <download-dir>/<name>/<version> or <download-dir>/<id>
    #[usage(long)]
    output: Option<PathBuf>,
    /// Override the immutable HTTP cache directory
    #[usage(long)]
    cache: Option<PathBuf>,
    /// Override the HTTP(S) proxy
    #[usage(long)]
    proxy: Option<String>,
    /// Print the installation result as JSON
    #[usage(long)]
    json: bool,
}

enum PullSelector<'a> {
    Group(&'a str),
    Version {
        name: &'a str,
        version: &'a str,
    },
    Id(&'a str),
    #[cfg(feature = "sql")]
    Sql(&'a str),
}

/// Print the Artim agent skill as a SKILL.md document
#[derive(Debug, Args)]
struct Skills;

#[derive(Serialize)]
struct SnapshotStatus<'a> {
    snapshot_id: &'a str,
    sequence: u64,
    published_at: Option<String>,
}

#[derive(Serialize)]
struct ModelListing<'a> {
    snapshot_id: &'a str,
    models: &'a [ModelRecord],
}

#[derive(Serialize)]
struct Listing<'a> {
    snapshot_id: &'a str,
    records: Vec<ListedRecord<'a>>,
}

#[derive(Serialize)]
struct ListedRecord<'a> {
    id: &'a str,
    kind: &'a str,
    name: &'a str,
    version: &'a str,
    description: &'a str,
    published_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    artifact: Option<&'a Artifact>,
}

#[derive(Serialize)]
struct GroupListing<'a> {
    snapshot_id: &'a str,
    groups: &'a [artim_reader::ListedGroup],
}

#[derive(Serialize)]
struct InspectedArtifact<'a> {
    snapshot_id: &'a str,
    kind: &'a str,
    id: &'a str,
    schema: &'a Option<String>,
    published_at: Option<String>,
    artifact: &'a Artifact,
}

#[derive(Serialize)]
struct InspectedGroup<'a> {
    snapshot_id: &'a str,
    kind: &'static str,
    #[serde(flatten)]
    record: &'a artim_core::registry::GroupRecord,
}

#[derive(Serialize)]
struct InstallationOutput<'a> {
    snapshot_id: &'a str,
    destination: &'a Path,
    files: usize,
    kind: &'a str,
    #[serde(flatten)]
    artifact: InstalledArtifact<'a>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum InstalledArtifact<'a> {
    Record { id: &'a str },
    Group { group_id: &'a str, models: usize },
}

/// Generate a machine-readable schema for Artim files
#[derive(Debug, Args)]
struct SchemaCommand {
    #[usage(value_enum)]
    kind: SchemaKind,
    /// Write to this path instead of standard output
    #[usage(long)]
    output: Option<PathBuf>,
    /// Remote registry for the database schema
    #[cfg(feature = "sql")]
    #[usage(long)]
    from: Option<String>,
    /// Snapshot to describe when exporting the database schema
    #[cfg(feature = "sql")]
    #[usage(long)]
    snapshot: Option<String>,
    /// HTTP(S) proxy when exporting a remote database schema
    #[cfg(feature = "sql")]
    #[usage(long)]
    proxy: Option<String>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum SchemaKind {
    /// JSON Schema for project `artim.toml` manifests
    Manifest,
    /// JSON Schema for `.artim/config.toml`
    Config,
    /// Export the tables and columns available in a registry snapshot
    #[cfg(feature = "sql")]
    Db,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(deny_unknown_fields)]
struct ProjectManifest {
    #[serde(default = "default_manifest_schema")]
    #[schemars(range(min = 1, max = 1))]
    schema: u32,
    #[schemars(length(min = 1))]
    #[serde(alias = "models")]
    artifacts: Vec<ManifestArtifact>,
}

#[derive(Debug, Deserialize, JsonSchema)]
struct ManifestArtifact {
    /// Artifact kind. Defaults to model when omitted.
    kind: Option<String>,
    /// `hf://owner/repository@revision` or `ms://owner/repository@revision`.
    source: String,
    /// Logical name. Omit both name and version for a record selected by its properties.
    #[serde(default)]
    name: String,
    #[serde(default)]
    version: String,
    #[schemars(length(min = 1))]
    files: Vec<String>,
    /// Copy and verify ModelScope files into the Registry's immutable Blob store.
    #[serde(default)]
    managed: bool,
    strip_prefix: Option<String>,
    /// Required when name and version are omitted.
    object_id: Option<String>,
    /// Shared identifier for artifacts derived from the same checkpoint.
    #[schemars(length(min = 1))]
    source_checkpoint_id: Option<String>,
    /// Artifact format, for example onnx or safetensors.
    #[schemars(length(min = 1))]
    format: Option<String>,
    precision: Option<String>,
    framework: Option<String>,
    description: Option<String>,
    release_notes: Option<String>,
    /// Optional JSON Schema path, relative to the manifest.
    schema: Option<PathBuf>,
    #[serde(default)]
    licenses: Vec<ManifestLicense>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ManifestLicense {
    name: String,
    /// Local copy of the original document, relative to this manifest.
    document: PathBuf,
    source_uri: String,
    spdx_expression: Option<String>,
    /// Installed artifact path. Omit to attach to the whole model.
    applies_to: Option<String>,
}

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(transparent)]
    Local { source: local::Error },
    #[snafu(display("invalid group manifest {}: {source}", path.display()))]
    ReadGroupManifest {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[snafu(display("failed to resolve Artim configuration"))]
    ConfigLayer {
        source: usage_rs::config::LayerError,
    },
    #[snafu(display("invalid Artim configuration"))]
    ConfigRead {
        source: usage_rs::config::ReadErrors,
    },
    #[snafu(display("could not write {output} to standard output: {source}"))]
    Stdout {
        source: std::io::Error,
        output: &'static str,
    },
    #[snafu(display("could not generate or install shell completions: {source}"))]
    Completion { source: usage_rs::completion::Error },
    #[snafu(display("could not determine the current directory"))]
    CurrentDirectory { source: std::io::Error },
    #[snafu(display("registry operation failed: {source}"))]
    Registry { source: artim_core::registry::Error },
    #[snafu(display("registry write failed: {source}"))]
    Writer { source: artim_writer::Error },
    #[cfg(feature = "s3")]
    #[snafu(display("S3 configuration failed: {source}"))]
    S3 { source: artim_core::s3::Error },
    #[snafu(display("Hugging Face operation failed: {source}"))]
    HuggingFace { source: artim_huggingface::Error },
    #[snafu(display("HF_TOKEN must be set when --hf-repo is used"))]
    MissingHuggingFaceToken { source: std::env::VarError },
    #[snafu(display("ModelScope operation failed: {source}"))]
    ModelScope { source: artim_modelscope::Error },
    #[snafu(display("MODELSCOPE_API_TOKEN must be set to publish to ModelScope"))]
    MissingModelScopeToken { source: std::env::VarError },
    #[snafu(display("I/O error while reading {}", path.display()))]
    Read {
        source: std::io::Error,
        path: PathBuf,
    },
    #[snafu(display("{} is not a valid model record", path.display()))]
    Decode {
        source: serde_json::Error,
        path: PathBuf,
    },
    #[snafu(display("{} is not a valid Artim project manifest", path.display()))]
    Manifest {
        source: toml::de::Error,
        path: PathBuf,
    },
    #[snafu(display("unsupported artim.toml schema {schema}; expected schema = 1"))]
    ManifestSchema { schema: u32 },
    #[snafu(display(
        "model source {source_value:?} is invalid; expected hf://owner/repository[@revision]"
    ))]
    ModelSource { source_value: String },
    #[snafu(display("ModelScope manifest import does not yet support license attachments"))]
    ModelScopeLicenses,
    #[snafu(display("managed import currently requires an ms:// source"))]
    UnsupportedManagedSource,
    #[snafu(display("model {name:?} has no files; declare every required runtime file"))]
    EmptyModelFiles { name: String },
    #[snafu(display(
        "manifest model from {model_source:?} must provide both name and version, or provide only object_id"
    ))]
    InvalidManifestModelIdentity { model_source: String },
    #[snafu(display("manifest model from {model_source:?} has an empty {field}"))]
    EmptyVariantField {
        model_source: String,
        field: &'static str,
    },
    #[snafu(display("manifest selector {name:?} did not match any model"))]
    MissingManifestModel { name: String },
    #[snafu(display("failed to encode or decode JSON document: {source}"))]
    Document { source: serde_json::Error },
    #[snafu(display("choose either --version or --min-version"))]
    ConflictingVersionFilters,
    #[snafu(display("object {id:?} has no attached JSON Schema"))]
    NoDocumentSchema { id: String },
    #[snafu(display("registry record {id:?} was not found in this snapshot"))]
    MissingRecord { id: String },
    #[snafu(display("command requires a local registry directory, got {url:?}"))]
    RemoteWriteRegistry { url: String },
    #[snafu(display("model selector {selector:?} is invalid; expected name@version"))]
    ModelSelector { selector: String },
    #[snafu(display(
        "provide exactly one selector: name@version, --id, --group, or --sql when enabled"
    ))]
    MissingPullSelector,
    #[snafu(display("license document {} must contain 1 to {} bytes", path.display(), artim_huggingface::MAX_LICENSE_BYTES))]
    LicenseSize { path: PathBuf },
    #[snafu(display("invalid --hf-file {value:?}; expected LOCAL=REMOTE"))]
    HuggingFaceFile { value: String },
    #[snafu(display("read-only client operation failed: {source}"))]
    Reader { source: artim_reader::Error },
    #[cfg(feature = "tui")]
    #[snafu(transparent)]
    Tui { source: tui::Error },
    #[snafu(display("failed to serialize {kind} JSON Schema"))]
    SchemaSerialize {
        source: serde_json::Error,
        kind: &'static str,
    },
    #[snafu(display("failed to write generated schema to {target}"))]
    SchemaWrite {
        source: std::io::Error,
        target: String,
    },
}

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();
    if let Err(error) = entrypoint().await {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

async fn entrypoint() -> Result<(), Error> {
    let app = App::parse();
    if let Command::Completion(command) = &app.command {
        return command
            .run("artim", &mut std::io::stdout().lock())
            .context(CompletionSnafu);
    }
    if matches!(app.command, Command::Skills(_)) {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(include_bytes!("../skills/artim/SKILL.md"))
            .context(StdoutSnafu {
                output: "the Artim skill",
            })?;
        return stdout.flush().context(StdoutSnafu {
            output: "the Artim skill",
        });
    }
    run(app, load_settings()?).await
}

fn load_settings() -> Result<Settings, Error> {
    use usage_rs::config::{EnvLayer, FileLayer, FileScope, Format, Layers, resolve};

    let cwd = std::env::current_dir().context(CurrentDirectorySnafu)?;
    let environment = EnvLayer::from_process();
    let project = FileLayer::find_up(".artim/config.toml", cwd, None, FileScope::Project)
        .as_format(Format::Toml);
    let resolved = resolve(
        Settings::SETTINGS_REGISTRY,
        Layers::new().then(&environment).then(&project),
    )
    .context(ConfigLayerSnafu)?;
    for warning in usage_rs::config::explain::warnings(&resolved) {
        eprintln!("warning: {warning}");
    }
    Settings::read(&resolved).context(ConfigReadSnafu)
}

async fn run(app: App, settings: Settings) -> Result<(), Error> {
    let registry_explicit = app.registry.is_some();
    let remote_registry = app
        .registry
        .as_deref()
        .unwrap_or(&settings.registry)
        .to_str()
        .filter(|s| s.contains("://"))
        .map(str::to_owned);
    let registry_root = if remote_registry.is_some() {
        PathBuf::from(".")
    } else {
        app.registry
            .clone()
            .unwrap_or_else(|| settings.registry.clone())
    };
    let mut settings = settings;
    if let Some(url) = &remote_registry {
        ensure!(
            matches!(
                &app.command,
                Command::List(_)
                    | Command::Models(_)
                    | Command::Groups(_)
                    | Command::Plan(_)
                    | Command::Pull(_)
                    | Command::Inspect(_)
                    | Command::Status(_)
                    | Command::Schema(_)
            ) || is_optional_read_command(&app.command),
            RemoteWriteRegistrySnafu { url }
        );
        settings.registry_url = Some(url.clone());
    }
    let registry_explicit = registry_explicit && remote_registry.is_none();
    if let Command::Init(command) = &app.command {
        let path = command.path.as_ref().unwrap_or(&registry_root);
        RegistryWriter::init(path).await.context(WriterSnafu)?;
        println!("initialized {}", path.display());
        return Ok(());
    }
    if let Command::Local(options) = app.command {
        return Ok(local::run(options, &registry_root)?);
    }
    let writer = RegistryWriter::open_local(&registry_root);
    match app.command {
        Command::Local(_) | Command::Init(_) | Command::Skills(_) | Command::Completion(_) => {
            unreachable!()
        }
        Command::Add(command) => {
            let bytes = tokio::fs::read(&command.file).await.context(ReadSnafu {
                path: &command.file,
            })?;
            let object: ArtifactRecord = serde_json::from_slice(&bytes).context(DecodeSnafu {
                path: &command.file,
            })?;
            println!(
                "{}",
                writer.stage_artifact(object).await.context(WriterSnafu)?
            );
        }
        Command::StoreBlob(command) => {
            let blob = writer
                .store_blob_file(&command.file)
                .await
                .context(WriterSnafu)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&blob).context(DocumentSnafu)?
            );
        }
        Command::AddGroup(command) => {
            let bytes = tokio::fs::read(&command.manifest)
                .await
                .context(ReadSnafu {
                    path: &command.manifest,
                })?;
            let manifest: ModelGroup =
                serde_json::from_slice(&bytes).context(ReadGroupManifestSnafu {
                    path: command.manifest,
                })?;
            println!(
                "{}",
                writer
                    .stage_group(command.id, manifest)
                    .await
                    .context(WriterSnafu)?
            );
        }
        Command::Remove(command) => {
            let id = if command.group {
                writer
                    .stage_remove_group(command.id)
                    .await
                    .context(WriterSnafu)?
            } else {
                writer
                    .stage_remove_artifact(command.id)
                    .await
                    .context(WriterSnafu)?
            };
            println!("{id}");
        }
        Command::Compact(command) => {
            #[cfg(feature = "s3")]
            let snapshot = if let Some(target) = command.target {
                let store = artim_core::s3::S3Store::from_env(&target).context(S3Snafu)?;
                artim_writer::compact_store(&store)
                    .await
                    .context(WriterSnafu)?
            } else {
                writer.compact().await.context(WriterSnafu)?
            };
            #[cfg(not(feature = "s3"))]
            let snapshot = {
                let _ = command;
                writer.compact().await.context(WriterSnafu)?
            };
            println!("{} sequence={}", snapshot.snapshot_id, snapshot.sequence);
        }
        Command::Gc(command) => {
            let options = GcOptions {
                dry_run: command.dry_run,
                min_age: std::time::Duration::from_secs(command.min_age_secs.unwrap_or(3600)),
            };
            #[cfg(feature = "s3")]
            let report = if let Some(target) = command.target {
                let store = artim_core::s3::S3Store::from_env(&target).context(S3Snafu)?;
                artim_writer::gc_store(&store, options)
                    .await
                    .context(WriterSnafu)?
            } else {
                writer.gc(options).await.context(WriterSnafu)?
            };
            #[cfg(not(feature = "s3"))]
            let report = writer.gc(options).await.context(WriterSnafu)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&report).context(DocumentSnafu)?
            );
        }
        Command::Import(command) => {
            let bytes = tokio::fs::read_to_string(&command.manifest)
                .await
                .context(ReadSnafu {
                    path: &command.manifest,
                })?;
            let manifest: ProjectManifest = toml::from_str(&bytes).context(ManifestSnafu {
                path: &command.manifest,
            })?;
            ensure!(
                manifest.schema == 1,
                ManifestSchemaSnafu {
                    schema: manifest.schema,
                }
            );
            let mut selected = command
                .artifact
                .iter()
                .chain(&command.model)
                .map(|name| (name.as_str(), false))
                .collect::<HashMap<_, _>>();
            let proxy = command.proxy.clone().or(settings.hf_proxy.clone());
            let cache = command.cache.or(settings.hf_cache.clone());
            let token = std::env::var("HF_TOKEN").ok();
            let mut imported = Vec::new();
            let mut hf_indexes = HashMap::new();
            for model in manifest.artifacts {
                if !selected.is_empty() && !selected.contains_key(model.name.as_str()) {
                    continue;
                }
                if let Some(found) = selected.get_mut(model.name.as_str()) {
                    *found = true;
                }
                ensure!(
                    !model.files.is_empty(),
                    EmptyModelFilesSnafu { name: model.name }
                );
                ensure!(
                    model.name.is_empty() == model.version.is_empty()
                        && !model
                            .object_id
                            .as_ref()
                            .is_some_and(|id| id.trim().is_empty())
                        && !(model.name.is_empty() && model.object_id.is_none()),
                    InvalidManifestModelIdentitySnafu {
                        model_source: model.source,
                    }
                );
                let schema = if let Some(path) = model.schema {
                    let path = command
                        .manifest
                        .parent()
                        .unwrap_or_else(|| Path::new("."))
                        .join(path);
                    Some(
                        tokio::fs::read_to_string(&path)
                            .await
                            .context(ReadSnafu { path: &path })?,
                    )
                } else {
                    None
                };
                let kind = model.kind.as_deref().unwrap_or(Artifact::MODEL_KIND);
                let object_id = model
                    .object_id
                    .unwrap_or_else(|| format!("{kind}:{}@{}", model.name, model.version));
                let mut extra = model.extra;
                if let Some(kind) = model.kind {
                    extra.insert("kind".into(), kind.into());
                }
                for (field, value) in [
                    ("source_checkpoint_id", model.source_checkpoint_id),
                    ("format", model.format),
                ] {
                    if let Some(value) = value {
                        ensure!(
                            !value.trim().is_empty(),
                            EmptyVariantFieldSnafu {
                                model_source: &model.source,
                                field,
                            }
                        );
                        extra.insert(field.to_owned(), value.into());
                    }
                }
                let file_count = model.files.len();
                if let Some(source) = model.source.strip_prefix("ms://") {
                    ensure!(model.licenses.is_empty(), ModelScopeLicensesSnafu);
                    let (repository, revision) =
                        source.rsplit_once('@').unwrap_or((source, "master"));
                    let ms_token = std::env::var("MODELSCOPE_API_TOKEN").ok();
                    let (object, commit) = artim_modelscope::import_model(
                        artim_modelscope::ModelScopeImport {
                            repository,
                            revision,
                            token: ms_token.as_deref(),
                            proxy: command.proxy.as_deref(),
                            files: &model.files,
                            strip_prefix: model.strip_prefix.as_deref(),
                            managed_registry: model.managed.then_some(&writer),
                        },
                        object_id.clone(),
                        Model {
                            name: model.name,
                            version: model.version,
                            precision: model.precision.unwrap_or_default(),
                            framework: model.framework.unwrap_or_default(),
                            description: model.description.unwrap_or_default(),
                            release_notes: model.release_notes.unwrap_or_default(),
                            ..Default::default()
                        },
                    )
                    .await
                    .context(ModelScopeSnafu)?;
                    let object = into_model_document(object, extra, schema)?;
                    imported.push((object_id, file_count, object, commit));
                    continue;
                }
                let source = parse_huggingface_source(&model.source)?;
                ensure!(!model.managed, UnsupportedManagedSourceSnafu);
                let mut importer =
                    HuggingFaceModelImporter::new(&source.repository).revision(&source.revision);
                if let Some(token) = &token {
                    importer = importer.token(token);
                }
                if let Some(prefix) = model.strip_prefix {
                    importer = importer.strip_prefix(prefix);
                }
                if let Some(proxy) = &proxy {
                    importer = importer.proxy(proxy);
                }
                if let Some(cache) = &cache {
                    importer = importer.cache_dir(cache);
                }
                let mut remaining = artim_huggingface::MAX_LICENSE_BYTES;
                for license in model.licenses {
                    use tokio::io::AsyncReadExt;
                    let path = command
                        .manifest
                        .parent()
                        .unwrap_or_else(|| Path::new("."))
                        .join(license.document);
                    let mut content = Vec::new();
                    tokio::fs::File::open(&path)
                        .await
                        .context(ReadSnafu { path: &path })?
                        .take((remaining + 1) as u64)
                        .read_to_end(&mut content)
                        .await
                        .context(ReadSnafu { path: &path })?;
                    ensure!(
                        !content.is_empty() && content.len() <= remaining,
                        LicenseSizeSnafu { path }
                    );
                    remaining -= content.len();
                    importer = importer.license(
                        license.applies_to,
                        LicenseDocument {
                            name: license.name,
                            source_uri: license.source_uri,
                            spdx_expression: license.spdx_expression.unwrap_or_default(),
                            content,
                            ..Default::default()
                        },
                    );
                }
                let index = match hf_indexes.entry(source) {
                    std::collections::hash_map::Entry::Occupied(index) => index.into_mut(),
                    std::collections::hash_map::Entry::Vacant(index) => {
                        index.insert(importer.load_index().await.context(HuggingFaceSnafu)?)
                    }
                };
                let result = importer
                    .import_model_from_index(
                        HuggingFaceModelImportSpec {
                            object_id: object_id.clone(),
                            name: model.name,
                            version: model.version,
                            precision: model.precision.unwrap_or_default(),
                            framework: model.framework.unwrap_or_default(),
                            description: model.description.unwrap_or_default(),
                            release_notes: model.release_notes.unwrap_or_default(),
                            files: model.files,
                            ..Default::default()
                        },
                        index,
                    )
                    .await
                    .context(HuggingFaceSnafu)?;
                let object = into_model_document(result.object, extra, schema)?;
                imported.push((object_id, file_count, object, result.commit_oid));
            }
            if let Some((name, _)) = selected.into_iter().find(|(_, found)| !found) {
                return MissingManifestModelSnafu { name }.fail();
            }
            for (object_id, file_count, object, commit) in imported {
                let event_id = writer.stage_artifact(object).await.context(WriterSnafu)?;
                println!("{event_id} object={object_id} source_commit={commit} files={file_count}");
            }
        }
        Command::ImportHf(command) => {
            let file_count = command.include.len();
            let object_id = command
                .object_id
                .unwrap_or_else(|| format!("model:{}@{}", command.name, command.version));
            let mut importer =
                HuggingFaceModelImporter::new(&command.repository).revision(&command.revision);
            if let Ok(token) = std::env::var("HF_TOKEN") {
                importer = importer.token(token);
            }
            if let Some(prefix) = command.strip_prefix {
                importer = importer.strip_prefix(prefix);
            }
            if let Some(proxy) = command.proxy.or(settings.hf_proxy.clone()) {
                importer = importer.proxy(proxy);
            }
            if let Some(cache) = command.cache.or(settings.hf_cache.clone()) {
                importer = importer.cache_dir(cache);
            }
            let imported = importer
                .import_model(HuggingFaceModelImportSpec {
                    object_id: object_id.clone(),
                    name: command.name,
                    version: command.version,
                    precision: command.precision.unwrap_or_default(),
                    framework: command.framework.unwrap_or_default(),
                    description: command.description.unwrap_or_default(),
                    release_notes: command.release_notes.unwrap_or_default(),
                    files: command.include,
                    ..Default::default()
                })
                .await
                .context(HuggingFaceSnafu)?;
            let event_id = writer
                .stage_model(imported.object)
                .await
                .context(WriterSnafu)?;
            println!(
                "{event_id} object={object_id} source_commit={} files={file_count}",
                imported.commit_oid
            );
        }
        Command::Publish(command) => {
            let snapshot = writer.publish().await.context(WriterSnafu)?;
            println!("{} sequence={}", snapshot.snapshot_id, snapshot.sequence);
            if let Some(repository_id) = command.hf_repo {
                let token = std::env::var("HF_TOKEN").context(MissingHuggingFaceTokenSnafu)?;
                let cache = command
                    .hf_cache
                    .or(settings.hf_cache.clone())
                    .unwrap_or_else(|| registry_root.join(".artim-hf-cache"));
                let mut publisher = HuggingFacePublisher::new(&registry_root, repository_id, token)
                    .branch(command.hf_branch)
                    .prefix(command.hf_prefix)
                    .cache_dir(cache);
                if let Some(proxy) = command.hf_proxy.or(settings.hf_proxy.clone()) {
                    publisher = publisher.proxy(proxy);
                }
                for value in command.hf_file {
                    let (local, remote) = parse_huggingface_file(&value)?;
                    publisher = publisher.repository_file(local, remote);
                }
                let publication = publisher
                    .publish_with_progress(
                        &snapshot,
                        command.hf_expected_parent.as_deref(),
                        &terminal_upload_progress("Hugging Face"),
                    )
                    .await
                    .context(HuggingFaceSnafu)?;
                println!(
                    "huggingface commit={} branch={} repo={}",
                    publication.commit_oid, publication.branch, publication.repository_id
                );
            }
            if let Some(repository_id) = command.ms_repo {
                let token =
                    std::env::var("MODELSCOPE_API_TOKEN").context(MissingModelScopeTokenSnafu)?;
                let mut publisher = ModelScopePublisher::new(&registry_root, repository_id, token)
                    .branch(command.ms_branch)
                    .prefix(command.ms_prefix);
                if let Some(proxy) = command.ms_proxy {
                    publisher = publisher.proxy(proxy);
                }
                let publication = publisher
                    .publish_with_progress(&snapshot, &terminal_upload_progress("ModelScope"))
                    .await
                    .context(ModelScopeSnafu)?;
                println!(
                    "modelscope commit={} branch={} repo={}",
                    publication.commit_id, publication.branch, publication.repository_id
                );
            }
        }
        #[cfg(feature = "s3")]
        Command::PublishS3(command) => {
            let target = artim_core::s3::S3Store::from_env(&command.target).context(S3Snafu)?;
            let snapshot = writer.publish().await.context(WriterSnafu)?;
            writer
                .export_to_with_progress(&snapshot, &target, &terminal_upload_progress("S3"))
                .await
                .context(WriterSnafu)?;
            println!(
                "{} sequence={} destination={}",
                snapshot.snapshot_id, snapshot.sequence, command.target
            );
        }
        Command::SyncHf(command) => {
            let token = std::env::var("HF_TOKEN").ok();
            let cache = command
                .cache
                .or(settings.hf_cache.clone())
                .unwrap_or_else(|| command.destination.join(".artim-hf-cache"));
            let mut checkout =
                HuggingFaceCheckout::new(&command.destination, command.repository, token)
                    .revision(command.revision)
                    .prefix(command.prefix)
                    .cache_dir(cache);
            if let Some(proxy) = command.proxy.or(settings.hf_proxy.clone()) {
                checkout = checkout.proxy(proxy);
            }
            let result = checkout.sync().await.context(HuggingFaceSnafu)?;
            let reader = SnapshotReader::open_local(&result.root, None)
                .await
                .context(RegistrySnafu)?;
            println!(
                "{} snapshot={} sequence={} commit={}",
                result.root.display(),
                reader.snapshot().snapshot_id,
                reader.snapshot().sequence,
                result.commit_oid
            );
        }
        Command::SyncMs(command) => {
            let token = std::env::var("MODELSCOPE_API_TOKEN").ok();
            let mut checkout =
                ModelScopeCheckout::new(&command.destination, command.repository, token)
                    .revision(command.revision)
                    .prefix(command.prefix);
            if let Some(proxy) = command.proxy {
                checkout = checkout.proxy(proxy);
            }
            let store = checkout.open_store().await.context(ModelScopeSnafu)?;
            let commit = store.commit_id().to_owned();
            let reader = SnapshotReader::open_store(std::sync::Arc::new(store))
                .await
                .context(RegistrySnafu)?;
            println!(
                "{} snapshot={} sequence={} commit={}",
                command.destination.display(),
                reader.snapshot().snapshot_id,
                reader.snapshot().sequence,
                commit
            );
        }
        Command::Status(command) => {
            let reader = open_catalog_reader(
                &registry_root,
                registry_explicit,
                &settings,
                RegistryReadOptions::default(),
            )
            .await?;
            let snapshot = reader.snapshot();
            if command.json {
                print_json(
                    &SnapshotStatus {
                        snapshot_id: &snapshot.snapshot_id,
                        sequence: snapshot.sequence,
                        published_at: snapshot.published_at.map(|time| time.to_string()),
                    },
                    true,
                )?;
            } else {
                println!("{} sequence={}", snapshot.snapshot_id, snapshot.sequence);
            }
        }
        Command::Inspect(command) => {
            let reader = open_catalog_reader(
                &registry_root,
                registry_explicit,
                &settings,
                RegistryReadOptions {
                    snapshot: command.snapshot,
                    ..Default::default()
                },
            )
            .await?;
            if let Some(record) = reader.get(&command.id).await.context(ReaderSnafu)? {
                if command.schema {
                    let schema = record
                        .schema
                        .ok_or(Error::NoDocumentSchema { id: command.id })?;
                    return write_schema(schema.as_bytes(), None).await;
                }
                if command.json {
                    print_json(
                        &InspectedArtifact {
                            snapshot_id: &reader.snapshot().snapshot_id,
                            kind: &record.artifact.kind,
                            id: &record.id,
                            schema: &record.schema,
                            published_at: record.published_at.map(|time| time.to_string()),
                            artifact: &record.artifact,
                        },
                        true,
                    )?;
                } else {
                    print_json(&record.artifact, false)?;
                }
            } else if !command.schema
                && let Some(group) = reader
                    .groups()
                    .await
                    .context(ReaderSnafu)?
                    .iter()
                    .find(|group| group.id == command.id)
            {
                if command.json {
                    print_json(
                        &InspectedGroup {
                            snapshot_id: &reader.snapshot().snapshot_id,
                            kind: Artifact::GROUP_KIND,
                            record: group,
                        },
                        true,
                    )?;
                } else {
                    print_json(&group.manifest, false)?;
                }
            } else {
                return MissingRecordSnafu { id: command.id }.fail();
            }
        }
        #[cfg(feature = "sql")]
        Command::Sql(command) => {
            let source = RegistryReadOptions {
                from: command.from,
                snapshot: command.snapshot,
                proxy: command.proxy,
            };
            let reader =
                open_catalog_reader(&registry_root, registry_explicit, &settings, source).await?;
            let output = reader.sql(&command.statement).await.context(ReaderSnafu)?;
            print_json(&output, command.json)?;
        }
        Command::List(command) => {
            print_listing(&registry_root, registry_explicit, &settings, command).await?;
        }
        Command::Models(command) => {
            ensure!(
                command.version.is_none() || command.min_version.is_none(),
                ConflictingVersionFiltersSnafu
            );
            let filter = match (command.version, command.min_version) {
                (Some(version), _) => Some(ModelVersionFilter::Exact(version)),
                (None, Some(version)) => {
                    Some(ModelVersionFilter::at_least(&version).context(ReaderSnafu)?)
                }
                (None, None) => None,
            };
            let (snapshot_id, objects) = load_model_catalog(
                &registry_root,
                registry_explicit,
                &settings,
                command.source,
                command.name.as_deref(),
                filter.as_ref(),
            )
            .await?;
            if command.json {
                print_json(
                    &ModelListing {
                        snapshot_id: &snapshot_id,
                        models: &objects,
                    },
                    true,
                )?;
            } else {
                print_models(&objects)?;
            }
        }
        #[cfg(feature = "tui")]
        Command::Tui(options) => {
            tui::ensure_terminal()?;
            let (snapshot_id, objects) = load_model_catalog(
                &registry_root,
                registry_explicit,
                &settings,
                options.source,
                options.name.as_deref(),
                None,
            )
            .await?;
            tui::run(snapshot_id, objects)?;
        }
        Command::Groups(source) => {
            print_group_info(&registry_root, registry_explicit, &settings, source, None).await?;
        }
        Command::Plan(command) => {
            print_group_info(
                &registry_root,
                registry_explicit,
                &settings,
                command.source,
                Some(&command.group),
            )
            .await?;
        }
        Command::Pull(command) => {
            #[cfg(feature = "sql")]
            let sql = command.sql.as_deref();
            #[cfg(not(feature = "sql"))]
            let sql = None::<&str>;
            let selector = match (
                command.model.as_deref(),
                command.id.as_deref(),
                command.group.as_deref(),
                sql,
            ) {
                (Some(model), None, None, None) => {
                    let (name, version) = parse_model_selector(model)?;
                    PullSelector::Version { name, version }
                }
                (None, Some(id), None, None) if !id.trim().is_empty() => PullSelector::Id(id),
                (None, None, Some(id), None) if !id.trim().is_empty() => PullSelector::Group(id),
                #[cfg(feature = "sql")]
                (None, None, None, Some(query)) if !query.trim().is_empty() => {
                    PullSelector::Sql(query)
                }
                _ => return MissingPullSelectorSnafu.fail(),
            };
            let url = registry_source(command.from, registry_explicit, &settings);
            let label = url
                .as_deref()
                .unwrap_or_else(|| registry_root.to_str().unwrap_or("."));
            let builder =
                ArtimReader::builder(label).on_download_event(download_progress_callback());
            let reader = open_registry_reader(
                &registry_root,
                url.as_deref(),
                builder,
                command.snapshot,
                command.cache.or(settings.reader_cache),
                command.proxy.or(settings.reader_proxy),
            )
            .await?;
            match selector {
                PullSelector::Group(id) => {
                    pull_group(
                        &reader,
                        id,
                        command.output,
                        &settings.download_dir,
                        command.json,
                    )
                    .await?;
                }
                PullSelector::Id(id) => {
                    pull_by_id(
                        &reader,
                        id,
                        command.output,
                        &settings.download_dir,
                        command.json,
                    )
                    .await?;
                }
                #[cfg(feature = "sql")]
                PullSelector::Sql(query) => {
                    let id = reader
                        .select_artifact_id(query)
                        .await
                        .context(ReaderSnafu)?;
                    pull_by_id(
                        &reader,
                        &id,
                        command.output,
                        &settings.download_dir,
                        command.json,
                    )
                    .await?;
                }
                PullSelector::Version { name, version } => {
                    let destination = command.output.unwrap_or_else(|| {
                        settings
                            .download_dir
                            .join(safe_path_component(name))
                            .join(safe_path_component(version))
                    });
                    let record = reader
                        .find_artifact_version(name, version)
                        .await
                        .context(ReaderSnafu)?;
                    pull_by_id(
                        &reader,
                        &record.id,
                        Some(destination),
                        &settings.download_dir,
                        command.json,
                    )
                    .await?;
                }
            }
        }
        Command::Schema(command) => {
            let bytes = match command.kind {
                SchemaKind::Manifest => json_schema::<ProjectManifest>("manifest")?,
                SchemaKind::Config => json_schema::<Settings>("configuration")?,
                #[cfg(feature = "sql")]
                SchemaKind::Db => {
                    let schema =
                        database_schema(&command, &registry_root, registry_explicit, &settings)
                            .await?;
                    let mut bytes = serde_json::to_vec_pretty(&schema)
                        .context(SchemaSerializeSnafu { kind: "database" })?;
                    bytes.push(b'\n');
                    bytes
                }
            };
            write_schema(&bytes, command.output.as_deref()).await?;
        }
    }
    Ok(())
}

async fn pull_by_id(
    reader: &ArtimReader,
    id: &str,
    output: Option<PathBuf>,
    download_dir: &Path,
    json: bool,
) -> Result<(), Error> {
    let Some(record) = reader.get(id).await.context(ReaderSnafu)? else {
        if reader
            .groups()
            .await
            .context(ReaderSnafu)?
            .iter()
            .any(|group| group.id == id)
        {
            return pull_group(reader, id, output, download_dir, json).await;
        }
        return MissingRecordSnafu { id }.fail();
    };
    let destination = output.unwrap_or_else(|| download_dir.join(safe_path_component(id)));
    let blobs = reader
        .download_artifact(id, &destination)
        .await
        .context(ReaderSnafu)?;
    if json {
        print_json(
            &InstallationOutput {
                snapshot_id: &reader.snapshot().snapshot_id,
                destination: &destination,
                files: blobs.len(),
                kind: &record.artifact.kind,
                artifact: InstalledArtifact::Record { id },
            },
            true,
        )
    } else {
        println!(
            "{id} files={} destination={}",
            blobs.len(),
            destination.display()
        );
        Ok(())
    }
}

async fn pull_group(
    reader: &ArtimReader,
    id: &str,
    output: Option<PathBuf>,
    download_dir: &Path,
    json: bool,
) -> Result<(), Error> {
    let destination = output.unwrap_or_else(|| download_dir.join(safe_path_component(id)));
    let models = reader
        .download_model_group(id, &destination)
        .await
        .context(ReaderSnafu)?;
    if json {
        print_json(
            &InstallationOutput {
                snapshot_id: &reader.snapshot().snapshot_id,
                destination: &destination,
                files: models.iter().map(|model| model.blobs.len()).sum(),
                kind: Artifact::GROUP_KIND,
                artifact: InstalledArtifact::Group {
                    group_id: id,
                    models: models.len(),
                },
            },
            true,
        )
    } else {
        println!(
            "{id} components={} destination={}",
            models.len(),
            destination.display()
        );
        Ok(())
    }
}

#[cfg(feature = "sql")]
async fn database_schema(
    command: &SchemaCommand,
    registry_root: &Path,
    registry_explicit: bool,
    settings: &Settings,
) -> Result<artim_reader::sql_schema::DatabaseSchema, Error> {
    let source = RegistryReadOptions {
        from: command.from.clone(),
        snapshot: command.snapshot.clone(),
        proxy: command.proxy.clone(),
    };
    let reader = open_catalog_reader(registry_root, registry_explicit, settings, source).await?;
    reader.database_schema().await.context(ReaderSnafu)
}

async fn load_model_catalog(
    registry_root: &Path,
    registry_explicit: bool,
    settings: &Settings,
    source: RegistryReadOptions,
    name: Option<&str>,
    filter: Option<&ModelVersionFilter>,
) -> Result<(String, Vec<ModelRecord>), Error> {
    let reader = open_catalog_reader(registry_root, registry_explicit, settings, source).await?;
    let objects = reader
        .find_models(name, filter)
        .await
        .context(ReaderSnafu)?;
    Ok((reader.snapshot().snapshot_id.clone(), objects))
}

async fn print_group_info(
    registry_root: &Path,
    registry_explicit: bool,
    settings: &Settings,
    source: GroupSource,
    group_id: Option<&str>,
) -> Result<(), Error> {
    let url = registry_source(source.from, registry_explicit, settings);
    let label = url
        .as_deref()
        .unwrap_or_else(|| registry_root.to_str().unwrap_or("."));
    let reader = open_registry_reader(
        registry_root,
        url.as_deref(),
        ArtimReader::builder(label),
        source.snapshot,
        source.cache.or_else(|| settings.reader_cache.clone()),
        source.proxy.or_else(|| settings.reader_proxy.clone()),
    )
    .await?;
    if let Some(id) = group_id {
        print_json(
            &reader.group_plan(id).await.context(ReaderSnafu)?,
            source.json,
        )
    } else {
        let groups = reader.model_groups().await.context(ReaderSnafu)?;
        print_groups(&reader.snapshot().snapshot_id, &groups, source.json)
    }
}

fn print_groups(
    snapshot_id: &str,
    groups: &[artim_reader::ListedGroup],
    json: bool,
) -> Result<(), Error> {
    if json {
        print_json(
            &GroupListing {
                snapshot_id,
                groups,
            },
            true,
        )
    } else {
        print_json(&groups, false)
    }
}

fn print_json(value: &impl Serialize, compact: bool) -> Result<(), Error> {
    let output = if compact {
        serde_json::to_string(value)
    } else {
        serde_json::to_string_pretty(value)
    }
    .context(DocumentSnafu)?;
    writeln!(std::io::stdout().lock(), "{output}").context(StdoutSnafu { output: "JSON" })
}

fn is_optional_read_command(command: &Command) -> bool {
    match command {
        #[cfg(feature = "tui")]
        Command::Tui(_) => true,
        #[cfg(feature = "sql")]
        Command::Sql(_) => true,
        _ => false,
    }
}

fn registry_source(
    from: Option<String>,
    registry_explicit: bool,
    settings: &Settings,
) -> Option<String> {
    from.or_else(|| {
        (!registry_explicit)
            .then(|| settings.registry_url.clone())
            .flatten()
    })
}

async fn open_catalog_reader(
    root: &Path,
    registry_explicit: bool,
    settings: &Settings,
    source: RegistryReadOptions,
) -> Result<ArtimReader, Error> {
    let url = registry_source(source.from, registry_explicit, settings);
    let label = url
        .as_deref()
        .unwrap_or_else(|| root.to_str().unwrap_or("."));
    open_registry_reader(
        root,
        url.as_deref(),
        ArtimReader::builder(label),
        source.snapshot,
        settings.reader_cache.clone(),
        source.proxy.or_else(|| settings.reader_proxy.clone()),
    )
    .await
}

async fn open_registry_reader(
    root: &Path,
    url: Option<&str>,
    mut builder: ReaderBuilder,
    snapshot: Option<String>,
    cache: Option<PathBuf>,
    proxy: Option<String>,
) -> Result<ArtimReader, Error> {
    if let Some(snapshot) = snapshot {
        builder = builder.snapshot(snapshot);
    }
    if let Some(path) = &cache {
        builder = builder.cache_dir(path);
    }
    if let Some(proxy) = &proxy {
        builder = builder.proxy(proxy);
    }
    if let Some(url) = url {
        return open_remote_reader(url, builder, cache, proxy).await;
    }
    builder
        .open_direct_store(Arc::new(artim_core::LocalStore::new(root)))
        .await
        .context(ReaderSnafu)
}

async fn print_listing(
    root: &Path,
    registry_explicit: bool,
    settings: &Settings,
    command: List,
) -> Result<(), Error> {
    ensure!(
        command.version.is_none() || command.min_version.is_none(),
        ConflictingVersionFiltersSnafu
    );
    let filter = match (command.version, command.min_version) {
        (Some(version), _) => Some(ModelVersionFilter::Exact(version)),
        (_, Some(version)) => Some(ModelVersionFilter::at_least(&version).context(ReaderSnafu)?),
        _ => None,
    };
    let source = RegistryReadOptions {
        from: None,
        snapshot: command.snapshot,
        proxy: command.proxy,
    };
    let reader = open_catalog_reader(root, registry_explicit, settings, source).await?;
    let artifacts = if command.kind.as_deref() == Some(Artifact::GROUP_KIND) {
        Vec::new()
    } else {
        reader.artifact_summaries().await.context(ReaderSnafu)?
    };
    let groups = if command
        .kind
        .as_deref()
        .is_none_or(|kind| kind == Artifact::GROUP_KIND)
        && filter.is_none()
    {
        reader.groups().await.context(ReaderSnafu)?
    } else {
        &[]
    };
    let records = artifacts
        .iter()
        .filter(|record| {
            command
                .kind
                .as_ref()
                .is_none_or(|kind| record.artifact.kind == *kind)
        })
        .filter(|record| {
            command
                .name
                .as_ref()
                .is_none_or(|name| record.artifact.name == *name)
        })
        .filter(|record| {
            filter
                .as_ref()
                .is_none_or(|filter| filter.matches(&record.artifact.version))
        })
        .map(|record| ListedRecord {
            id: record.id,
            kind: &record.artifact.kind,
            name: &record.artifact.name,
            version: &record.artifact.version,
            description: &record.artifact.description,
            published_at: record.published_at.map(|time| time.to_string()),
            size: Some(record.size),
            artifact: Some(record.artifact),
        })
        .chain(
            groups
                .iter()
                .filter(|group| {
                    command
                        .name
                        .as_ref()
                        .is_none_or(|name| group.manifest.runtime.name == *name)
                })
                .map(|group| ListedRecord {
                    id: &group.id,
                    kind: Artifact::GROUP_KIND,
                    name: &group.manifest.runtime.name,
                    version: "",
                    description: group.manifest.description.as_deref().unwrap_or_default(),
                    published_at: group.published_at.map(|time| time.to_string()),
                    size: None,
                    artifact: None,
                }),
        )
        .collect();
    let listing = Listing {
        snapshot_id: &reader.snapshot().snapshot_id,
        records,
    };
    if command.json {
        return print_json(&listing, true);
    }
    println!("KIND\tID\tNAME\tVERSION\tBYTES");
    for record in listing.records {
        println!(
            "{}\t{}\t{}\t{}\t{}",
            record.kind,
            record.id,
            record.name,
            record.version,
            record.size.map(|size| size.to_string()).unwrap_or_default(),
        );
    }
    Ok(())
}

async fn open_remote_reader(
    url: &str,
    mut builder: ReaderBuilder,
    cache: Option<PathBuf>,
    proxy: Option<String>,
) -> Result<ArtimReader, Error> {
    #[cfg(feature = "s3")]
    if url.starts_with("s3://") {
        let store = artim_core::s3::S3Store::from_env(url).context(S3Snafu)?;
        return builder
            .open_direct_store(Arc::new(store))
            .await
            .context(ReaderSnafu);
    }
    if let Some(source) = url.strip_prefix("ms://") {
        let token = std::env::var("MODELSCOPE_API_TOKEN").ok();
        let store = Arc::new(open_modelscope_store(source, cache, proxy, token.clone()).await?);
        if let Some(token) = token {
            builder = builder.bearer_token(token);
        }
        let file_urls = Arc::clone(&store);
        builder
            .open_with_store(store, move |key| file_urls.file_url(key))
            .await
            .context(ReaderSnafu)
    } else {
        if let Ok(token) = std::env::var("ARTIM_BEARER_TOKEN") {
            builder = builder.bearer_token(token);
        }
        builder.open().await.context(ReaderSnafu)
    }
}

async fn open_modelscope_store(
    source: &str,
    cache: Option<PathBuf>,
    proxy: Option<String>,
    token: Option<String>,
) -> Result<ModelScopeReadStore, Error> {
    let (repository, revision) = source.rsplit_once('@').unwrap_or((source, "master"));
    let cache = cache.unwrap_or_else(|| std::env::temp_dir().join("artim-modelscope"));
    let mut checkout = ModelScopeCheckout::new(cache, repository, token).revision(revision);
    if let Some(proxy) = proxy {
        checkout = checkout.proxy(proxy);
    }
    checkout.open_store().await.context(ModelScopeSnafu)
}

fn into_model_document(
    mut record: ModelRecord,
    extra: serde_json::Map<String, serde_json::Value>,
    schema: Option<String>,
) -> Result<ModelRecord, Error> {
    let mut document: serde_json::Map<String, serde_json::Value> =
        serde_json::to_value(&record.artifact)
            .and_then(serde_json::from_value)
            .context(DocumentSnafu)?;
    document.extend(extra);
    record.artifact =
        serde_json::from_value(serde_json::Value::Object(document)).context(DocumentSnafu)?;
    record.schema = schema;
    Ok(record)
}

fn model_property<'a>(model: &'a Model, key: &str) -> &'a str {
    model
        .metadata
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
}

fn print_models(objects: &[ModelRecord]) -> Result<(), Error> {
    let models = objects
        .iter()
        .map(ModelVersion::from_record)
        .collect::<Result<Vec<_>, _>>()
        .context(ReaderSnafu)?;
    let name_width = models
        .iter()
        .map(|model| model.name.chars().count())
        .max()
        .unwrap_or(0)
        .max(5);
    let version_width = models
        .iter()
        .map(|model| model.version.chars().count())
        .max()
        .unwrap_or(0)
        .max(7);
    let variant_width = models
        .iter()
        .map(|model| model.variant.chars().count())
        .max()
        .unwrap_or(0)
        .max(7);
    let show_names = models.is_empty()
        || models
            .iter()
            .any(|model| !model.name.is_empty() || !model.version.is_empty());
    let show_ids = models
        .iter()
        .any(|model| model.name.is_empty() && model.version.is_empty());
    let show_variant = models.iter().any(|model| !model.variant.is_empty());
    let properties: Vec<_> = [("arch", "ARCH"), ("model_size", "MODEL SIZE")]
        .into_iter()
        .filter_map(|(key, label)| {
            let width = objects
                .iter()
                .map(|record| model_property(&record.artifact, key).chars().count())
                .max()
                .unwrap_or_default();
            (width > 0).then_some((key, label, width.max(label.len())))
        })
        .collect();
    if show_names {
        print!("{:<name_width$}  {:<version_width$}  ", "MODEL", "VERSION");
    }
    for &(_, label, width) in &properties {
        print!("{label:<width$}  ");
    }
    if show_variant {
        print!("{:<variant_width$}  ", "VARIANT");
    }
    println!(
        "{:<12}  {:<11}{}",
        "INPUT (px)",
        "DOWNLOAD",
        if show_ids { "  OBJECT ID" } else { "" }
    );
    for (object, model) in objects.iter().zip(models) {
        let input = if model.input_width > 0 && model.input_height > 0 {
            format!("{}x{}", model.input_width, model.input_height)
        } else {
            "-".into()
        };
        if show_names {
            print!(
                "{:<name_width$}  {:<version_width$}  ",
                model.name, model.version
            );
        }
        for &(key, _, width) in &properties {
            let value = model_property(&object.artifact, key);
            let value = if value.is_empty() { "-" } else { value };
            print!("{value:<width$}  ");
        }
        if show_variant {
            let variant = if model.variant.is_empty() {
                "-"
            } else {
                &model.variant
            };
            print!("{variant:<variant_width$}  ");
        }
        let size = format!("{:.2} MiB", model.total_size as f64 / 1_048_576.0);
        print!("{input:<12}  {size:<11}");
        if show_ids {
            print!("  {}", model.object_id);
        }
        println!();
    }
    Ok(())
}

fn json_schema<T: JsonSchema>(kind: &'static str) -> Result<Vec<u8>, Error> {
    let schema = schemars::schema_for!(T);
    let mut bytes = serde_json::to_vec_pretty(&schema).context(SchemaSerializeSnafu { kind })?;
    bytes.push(b'\n');
    Ok(bytes)
}

async fn write_schema(bytes: &[u8], output: Option<&Path>) -> Result<(), Error> {
    if let Some(path) = output {
        tokio::fs::write(path, bytes)
            .await
            .context(SchemaWriteSnafu {
                target: path.display().to_string(),
            })?;
    } else {
        let mut stdout = std::io::stdout().lock();
        stdout.write_all(bytes).context(SchemaWriteSnafu {
            target: "standard output",
        })?;
        stdout.flush().context(SchemaWriteSnafu {
            target: "standard output",
        })?;
    }
    Ok(())
}

const fn default_manifest_schema() -> u32 {
    1
}

#[derive(Eq, PartialEq, Hash)]
struct HuggingFaceSource {
    repository: String,
    revision: String,
}

fn parse_huggingface_source(value: &str) -> Result<HuggingFaceSource, Error> {
    let source = value
        .strip_prefix("hf://")
        .ok_or_else(|| Error::ModelSource {
            source_value: value.to_owned(),
        })?;
    let (repository, revision) = source
        .rsplit_once('@')
        .map_or((source, "main"), |(repository, revision)| {
            (repository, revision)
        });
    let valid_repository = repository.split('/').count() == 2
        && repository.split('/').all(|component| !component.is_empty());
    ensure!(
        valid_repository && !revision.is_empty(),
        ModelSourceSnafu {
            source_value: value,
        }
    );
    Ok(HuggingFaceSource {
        repository: repository.to_owned(),
        revision: revision.to_owned(),
    })
}

fn parse_model_selector(selector: &str) -> Result<(&str, &str), Error> {
    selector
        .rsplit_once('@')
        .filter(|(name, version)| !name.is_empty() && !version.is_empty())
        .ok_or_else(|| Error::ModelSelector {
            selector: selector.to_owned(),
        })
}

fn parse_huggingface_file(value: &str) -> Result<(PathBuf, String), Error> {
    let (local, remote) = value
        .split_once('=')
        .filter(|(local, remote)| !local.is_empty() && !remote.is_empty())
        .ok_or_else(|| Error::HuggingFaceFile {
            value: value.to_owned(),
        })?;
    Ok((PathBuf::from(local), remote.to_owned()))
}

fn safe_path_component(value: &str) -> String {
    let value = value
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
                character
            } else {
                '_'
            }
        })
        .collect::<String>();
    if value.is_empty() {
        "_".to_owned()
    } else {
        value
    }
}

fn terminal_upload_progress(backend: &'static str) -> UploadProgress {
    if !std::io::stderr().is_terminal()
        || std::env::var_os("TERM").is_some_and(|term| term == "dumb")
    {
        return UploadProgress::default();
    }
    let line = Mutex::new(UploadLine::default());
    UploadProgress::new(move |event| {
        let Ok(mut line) = line.lock() else {
            return;
        };
        let status = match event {
            UploadEvent::Preparing => "preparing upload".into(),
            UploadEvent::Bytes {
                path,
                completed,
                total,
            } if total > 0 => {
                let percent = completed.min(total).saturating_mul(100) / total;
                if line.last_percent == Some(percent) && line.last_path.as_deref() == path {
                    return;
                }
                line.last_percent = Some(percent);
                if line.last_path.as_deref() != path {
                    line.last_path = path.map(str::to_owned);
                }
                let filled = (percent / 5) as usize;
                let file = path.map_or_else(String::new, |path| {
                    let name: String = path
                        .rsplit('/')
                        .next()
                        .unwrap_or_default()
                        .chars()
                        .filter(|ch| !ch.is_control())
                        .take(12)
                        .collect();
                    format!(" {name}")
                });
                format!(
                    "[{}{}] {percent:>3}%{file}",
                    "#".repeat(filled),
                    "-".repeat(20 - filled)
                )
            }
            UploadEvent::Bytes { .. } => return,
            UploadEvent::CommittingFiles => "committing uploaded files".into(),
            UploadEvent::Verifying => "verifying files".into(),
            UploadEvent::PublishingHead => "publishing HEAD".into(),
            UploadEvent::Complete => {
                line.clear();
                return;
            }
        };
        if line.status != status {
            let _ = write!(std::io::stderr(), "\r\x1b[2K{backend}: {status}");
            line.status = status;
        }
    })
}

#[derive(Default)]
struct UploadLine {
    status: String,
    last_percent: Option<u64>,
    last_path: Option<String>,
}

impl UploadLine {
    fn clear(&mut self) {
        if !self.status.is_empty() {
            let _ = write!(std::io::stderr(), "\r\x1b[2K");
            self.status.clear();
        }
        self.last_percent = None;
        self.last_path = None;
    }
}

impl Drop for UploadLine {
    fn drop(&mut self) {
        self.clear();
    }
}

fn download_progress_callback() -> impl Fn(&DownloadEvent) + Send + Sync + 'static {
    let reported = Arc::new(Mutex::new(HashMap::<(String, String), u64>::new()));
    move |event| match event {
        DownloadEvent::ModelStarted {
            object_id,
            files,
            total_bytes,
        } => eprintln!(
            "downloading {object_id}: {files} files, {} bytes",
            total_bytes
        ),
        DownloadEvent::Progress {
            object_id,
            path,
            downloaded_bytes,
            total_bytes,
            ..
        } if *total_bytes > 0 => {
            let percent = downloaded_bytes.saturating_mul(100) / total_bytes;
            let bucket = percent / 5;
            if let Ok(mut reported) = reported.lock() {
                let key = (object_id.clone(), path.clone());
                if reported.get(&key).copied() != Some(bucket) {
                    reported.insert(key, bucket);
                    eprintln!("  {path}: {percent}% ({downloaded_bytes}/{total_bytes})");
                }
            }
        }
        DownloadEvent::Resuming { path, offset, .. } => {
            eprintln!("  {path}: resuming at {offset} bytes");
        }
        DownloadEvent::FileCompleted { path, size, .. } => {
            eprintln!("  {path}: complete ({size} bytes)");
        }
        DownloadEvent::MirrorFailed {
            path, uri, error, ..
        } => eprintln!("  {path}: mirror {uri} failed: {error}"),
        DownloadEvent::ModelCompleted {
            files, total_bytes, ..
        } => eprintln!("download complete: {files} files, {total_bytes} bytes"),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modelscope_cli_uses_ms_names() {
        let args = [
            "publish",
            "--ms-repo=owner/model",
            "--ms-branch=dev",
            "--ms-prefix=registry",
            "--ms-proxy=http://127.0.0.1:7890",
        ]
        .map(std::ffi::OsStr::new);
        let Command::Publish(command) = App::parse_from(&args).unwrap().command else {
            panic!("expected publish command");
        };
        assert_eq!(command.ms_repo.as_deref(), Some("owner/model"));
        assert_eq!(command.ms_branch, "dev");
        assert_eq!(command.ms_prefix, "registry");
        assert_eq!(command.ms_proxy.as_deref(), Some("http://127.0.0.1:7890"));

        let args = ["sync-ms", "owner/model", "./registry"].map(std::ffi::OsStr::new);
        let Command::SyncMs(command) = App::parse_from(&args).unwrap().command else {
            panic!("expected ModelScope sync command");
        };
        assert_eq!(command.repository, "owner/model");
        assert_eq!(command.destination, Path::new("./registry"));
        assert_eq!(command.prefix, "artim");

        let args = ["publish"].map(std::ffi::OsStr::new);
        let Command::Publish(command) = App::parse_from(&args).unwrap().command else {
            panic!("expected publish command");
        };
        assert_eq!(command.hf_prefix, "artim");
        assert_eq!(command.ms_prefix, "artim");

        for flag in [
            "--modelscope-repo",
            "--modelscope-branch",
            "--modelscope-prefix",
            "--modelscope-proxy",
        ] {
            let args = ["publish", flag, "value"].map(std::ffi::OsStr::new);
            assert!(App::parse_from(&args).is_err());
        }
        let args = ["sync-modelscope", "owner/model", "./registry"].map(std::ffi::OsStr::new);
        assert!(App::parse_from(&args).is_err());
    }

    #[test]
    fn parses_hugging_face_source_with_default_revision() {
        let source = parse_huggingface_source("hf://owner/repository").unwrap();
        assert_eq!(source.repository, "owner/repository");
        assert_eq!(source.revision, "main");
    }

    #[test]
    fn parses_hugging_face_source_with_revision() {
        let source = parse_huggingface_source("hf://owner/repository@refs/pr/7").unwrap();
        assert_eq!(source.repository, "owner/repository");
        assert_eq!(source.revision, "refs/pr/7");
    }

    #[test]
    fn parses_model_selector_at_last_separator() {
        assert_eq!(
            parse_model_selector("family@variant@1.2.0").unwrap(),
            ("family@variant", "1.2.0")
        );
    }

    #[test]
    fn parses_hugging_face_repository_file() {
        assert_eq!(
            parse_huggingface_file("./NOTICE.md=NOTICE.md").unwrap(),
            (PathBuf::from("./NOTICE.md"), "NOTICE.md".to_owned())
        );
        assert!(parse_huggingface_file("NOTICE.md").is_err());
    }

    #[test]
    fn manifest_rejects_unknown_keys() {
        let error = toml::from_str::<ProjectManifest>(
            r#"
            schema = 1
            unexpected = true
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("unknown field"));
    }
}
