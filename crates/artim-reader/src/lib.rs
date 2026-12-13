//! Minimal client SDK for querying a static Artim registry over HTTP and
//! downloading model blobs from their declared mirrors.

use artim_core::{
    Algorithm, ArtifactFile, ArtifactRecord, BlobRef, Digest, LocalStore, Model, ModelRecord,
    ObjectStore, ReadStore, Snapshot, SnapshotReader, store::Error as StoreError,
};
use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::{
    Client, StatusCode,
    header::{AUTHORIZATION, CONTENT_RANGE, HeaderMap, HeaderValue, RANGE, USER_AGENT},
};
use sha2::{Digest as _, Sha256};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    fs::OpenOptions,
    io::{AsyncReadExt, AsyncWriteExt},
    sync::RwLock,
};

mod blob_cache;
mod group_plan;
mod installation;
#[cfg(feature = "sql")]
pub mod sql;
#[cfg(feature = "sql")]
pub mod sql_schema;

pub use artim_core::model_group::{GroupMember, GroupRuntime, ModelGroup};
pub use group_plan::{
    Error as GroupPlanError, GroupPlan, ListedGroup, PlannedComponent, group_plan,
    group_plan_with_cache, list_model_groups,
};
pub use installation::{
    Error as InstallationError, INSTALLATION_RECEIPT, InstalledFile, ModelInstallation,
    model_installation,
};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("invalid registry base URL {url:?}"))]
    InvalidBaseUrl { url: String },
    #[snafu(display("failed to build HTTP client"))]
    HttpClient { source: reqwest::Error },
    #[snafu(display("HTTP request failed while {operation}"))]
    Http {
        source: reqwest::Error,
        operation: &'static str,
    },
    #[snafu(display("HTTP {status} while {operation} {url}"))]
    HttpStatus {
        operation: &'static str,
        url: String,
        status: StatusCode,
    },
    #[snafu(display("invalid Content-Range {value:?} from {url}; expected start {expected}"))]
    InvalidContentRange {
        url: String,
        value: String,
        expected: u64,
    },
    #[snafu(display("invalid bearer token header"))]
    InvalidToken {
        source: reqwest::header::InvalidHeaderValue,
    },
    #[snafu(display("registry query failed"))]
    Registry { source: artim_core::registry::Error },
    #[cfg(feature = "sql")]
    #[snafu(display("artifact catalog SQL failed: {source}"))]
    Sql { source: sql::Error },
    #[cfg(feature = "sql")]
    #[snafu(transparent)]
    SqlSchema { source: sql_schema::Error },
    #[snafu(display("artifact {id:?} was not found"))]
    ModelNotFound { id: String },
    #[snafu(transparent)]
    GroupPlan { source: group_plan::Error },
    #[snafu(display("multiple artifacts matched {name:?} version {version:?}"))]
    AmbiguousModelVersion { name: String, version: String },
    #[snafu(display(
        "invalid minimum version {version:?}: {source}; use an exact version for labels"
    ))]
    InvalidMinimumVersion {
        source: semver::Error,
        version: String,
    },
    #[snafu(display("invalid JSON model document for object {id:?}: {source}"))]
    InvalidModelDocument {
        source: serde_json::Error,
        id: String,
    },
    #[snafu(display("artifact {id:?} has no files"))]
    NoModelFiles { id: String },
    #[snafu(display("model artifact path {path:?} is invalid: {reason}"))]
    InvalidArtifactPath { path: String, reason: String },
    #[snafu(display("model artifact path {path:?} is declared more than once"))]
    DuplicateArtifactPath { path: String },
    #[snafu(display("download path contains a symbolic link: {}", path.display()))]
    UnsafeDownloadPath { path: PathBuf },
    #[snafu(display("blob has no digest"))]
    MissingDigest,
    #[snafu(display("blob has no supported mirror"))]
    MissingHttpMirror,
    #[snafu(display("could not read registry blob {key}: {source}"))]
    BlobStore { source: StoreError, key: String },
    #[snafu(display("all mirrors failed for blob {digest}: {last_error}"))]
    MirrorsFailed { digest: String, last_error: String },
    #[snafu(display("downloaded blob size {actual} differs from declared size {expected}"))]
    SizeMismatch { expected: u64, actual: u64 },
    #[snafu(display("downloaded blob digest mismatch: expected {expected}, got {actual}"))]
    DigestMismatch { expected: String, actual: String },
    #[snafu(transparent)]
    Installation { source: installation::Error },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct DownloadedBlob {
    pub path: PathBuf,
    pub source_uri: String,
    pub size: u64,
    pub digest: String,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct ModelVersion {
    pub object_id: String,
    pub name: String,
    pub version: String,
    pub description: String,
    pub release_notes: String,
    pub precision: String,
    pub framework: String,
    pub variant: String,
    pub input_width: u32,
    pub input_height: u32,
    pub total_size: u64,
    pub files: Vec<ModelFile>,
}

/// Basic version selection with no SQL engine.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ModelVersionFilter {
    Exact(String),
    AtLeast(semver::Version),
}

impl ModelVersionFilter {
    /// Compare by SemVer precedence. Short numeric releases and a `v` prefix are accepted.
    pub fn at_least(version: &str) -> Result<Self> {
        parse_version(version)
            .map(Self::AtLeast)
            .context(InvalidMinimumVersionSnafu { version })
    }

    pub fn matches(&self, version: &str) -> bool {
        match self {
            Self::Exact(expected) => version == expected,
            Self::AtLeast(minimum) => {
                parse_version(version).is_ok_and(|version| version.cmp_precedence(minimum).is_ge())
            }
        }
    }
}

impl ModelVersion {
    pub fn from_record(record: &ModelRecord) -> Result<Self> {
        model_version(record)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct ModelFile {
    pub path: String,
    pub description: String,
    pub executable: bool,
    pub size: u64,
    pub media_type: String,
    pub digests: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct DownloadedModel {
    pub model: ModelVersion,
    pub blobs: Vec<DownloadedBlob>,
}

/// A download lifecycle notification. Callbacks run synchronously on the
/// download task and should hand off expensive work rather than block.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
#[non_exhaustive]
pub enum DownloadEvent {
    ModelStarted {
        object_id: String,
        files: usize,
        total_bytes: u64,
    },
    FileStarted {
        object_id: String,
        path: String,
        total_bytes: u64,
    },
    MirrorStarted {
        object_id: String,
        path: String,
        uri: String,
        attempt: usize,
    },
    Resuming {
        object_id: String,
        path: String,
        uri: String,
        attempt: usize,
        offset: u64,
        total_bytes: u64,
    },
    Progress {
        object_id: String,
        path: String,
        uri: String,
        attempt: usize,
        downloaded_bytes: u64,
        total_bytes: u64,
    },
    Verifying {
        object_id: String,
        path: String,
        downloaded_bytes: u64,
    },
    MirrorFailed {
        object_id: String,
        path: String,
        uri: String,
        attempt: usize,
        error: String,
    },
    FileCompleted {
        object_id: String,
        path: String,
        source_uri: String,
        size: u64,
    },
    ModelCompleted {
        object_id: String,
        files: usize,
        total_bytes: u64,
    },
}

type DownloadCallback = Arc<dyn Fn(&DownloadEvent) + Send + Sync + 'static>;
type FileUrl = Box<dyn Fn(&str) -> String + Send + Sync>;

pub struct ArtimReader {
    reader: SnapshotReader,
    #[cfg(feature = "sql")]
    sql_cache: PathBuf,
    base_url: String,
    registry_client: Client,
    blob_client: Client,
    blob_cache: blob_cache::BlobCache,
    download_callback: Option<DownloadCallback>,
    file_url: Option<FileUrl>,
    blob_store: Option<Arc<dyn ReadStore>>,
}

#[derive(Clone, Debug)]
struct Mirror {
    uri: String,
    registry_origin: bool,
    store_key: bool,
}

#[derive(Clone, Debug)]
struct ManifestFile {
    path: PathBuf,
    blob: BlobRef,
    executable: bool,
}

struct PreparedModel {
    metadata: ModelVersion,
    files: Vec<ManifestFile>,
}

struct FileDownloadContext<'a> {
    object_id: &'a str,
    relative_path: &'a str,
    expected_size: u64,
    digests: &'a [Digest],
    target: &'a Path,
    executable: bool,
}

pub struct ReaderBuilder {
    base_url: String,
    cache_dir: Option<PathBuf>,
    bearer_token: Option<String>,
    proxy: Option<String>,
    download_callback: Option<DownloadCallback>,
    snapshot_id: Option<String>,
}

#[derive(Clone)]
struct HttpStore {
    base_url: String,
    client: Client,
    cache: LocalStore,
    memory: Arc<RwLock<HashMap<String, Vec<u8>>>>,
}

impl ArtimReader {
    /// Open a static HTTP/CDN registry. The URL points at the directory that
    /// contains `HEAD`, `snapshots/`, and `catalogs/`.
    pub async fn open(base_url: impl Into<String>) -> Result<Self> {
        ReaderBuilder::new(base_url).open().await
    }

    pub fn builder(base_url: impl Into<String>) -> ReaderBuilder {
        ReaderBuilder::new(base_url)
    }

    pub fn snapshot(&self) -> &Snapshot {
        self.reader.snapshot()
    }

    pub async fn get(&self, id: &str) -> Result<Option<ArtifactRecord>> {
        self.reader.get(id).await.context(RegistrySnafu)
    }

    pub async fn artifact_summaries(
        &self,
    ) -> Result<Vec<artim_core::registry::ArtifactSummary<'_>>> {
        self.reader
            .artifact_summaries()
            .await
            .context(RegistrySnafu)
    }

    pub async fn artifacts(&self) -> Result<Vec<ArtifactRecord>> {
        self.reader.artifacts().await.context(RegistrySnafu)
    }

    pub async fn groups(&self) -> Result<&[artim_core::registry::GroupRecord]> {
        self.reader.groups().await.context(RegistrySnafu)
    }

    #[cfg(feature = "sql")]
    pub async fn database_schema(&self) -> Result<sql_schema::DatabaseSchema> {
        sql_schema::schema_for_catalogs(&self.reader.catalogs()).await
    }

    /// Execute one read-only SQL query against the pinned catalogs.
    #[cfg(feature = "sql")]
    pub async fn sql(&self, query: &str) -> Result<serde_json::Value> {
        sql::execute(&self.reader.catalogs(), query, Some(self.sql_cache.clone())).await
    }

    /// Select exactly one model by its `_artim_id` in the pinned snapshot.
    #[cfg(feature = "sql")]
    pub async fn select_artifact_id(&self, query: &str) -> Result<String> {
        sql::model_id(&self.sql(query).await?).context(SqlSnafu)
    }

    #[cfg(feature = "sql")]
    pub async fn select_model_id(&self, query: &str) -> Result<String> {
        self.select_artifact_id(query).await
    }

    /// List every immutable model version in the pinned Snapshot.
    pub async fn list_models(&self) -> Result<Vec<ModelVersion>> {
        self.find_model_versions(None, None).await
    }

    /// List all versions of one logical model name.
    pub async fn list_model_versions(&self, name: &str) -> Result<Vec<ModelVersion>> {
        self.find_model_versions(Some(name), None).await
    }

    /// List models by optional name and exact or minimum version.
    pub async fn find_model_versions(
        &self,
        name: Option<&str>,
        filter: Option<&ModelVersionFilter>,
    ) -> Result<Vec<ModelVersion>> {
        let objects = self.find_models(name, filter).await?;
        let mut models = objects
            .iter()
            .map(model_version)
            .collect::<Result<Vec<_>>>()?;
        models.sort_by(|left, right| {
            left.name
                .cmp(&right.name)
                .then_with(|| compare_versions(&left.version, &right.version))
                .then_with(|| left.object_id.cmp(&right.object_id))
        });
        Ok(models)
    }

    /// Return complete model objects for the basic version selection.
    pub async fn find_models(
        &self,
        name: Option<&str>,
        filter: Option<&ModelVersionFilter>,
    ) -> Result<Vec<ModelRecord>> {
        find_models(&self.reader, name, filter).await
    }

    pub async fn find_artifact_version(&self, name: &str, version: &str) -> Result<ArtifactRecord> {
        let matches = self
            .artifacts()
            .await?
            .into_iter()
            .filter(|record| record.artifact.name == name && record.artifact.version == version)
            .collect();
        select_exact_model(matches, name, version)
    }

    /// Download one exact version of a logical model.
    pub async fn download_model_version(
        &self,
        name: &str,
        version: &str,
        destination: impl AsRef<Path>,
    ) -> Result<DownloadedModel> {
        let object = self.exact_model_object(name, version).await?;
        self.download_model_object(&object, destination.as_ref())
            .await
    }

    /// Read the exact model manifest, including provenance and license documents,
    /// without downloading artifact files.
    pub async fn model_manifest(&self, name: &str, version: &str) -> Result<Model> {
        Ok(self.exact_model_object(name, version).await?.artifact)
    }

    /// Read the complete model document, including project-defined fields.
    pub async fn model_document(&self, name: &str, version: &str) -> Result<serde_json::Value> {
        let record = self.exact_model_object(name, version).await?;
        serde_json::to_value(&record.artifact).context(InvalidModelDocumentSnafu { id: record.id })
    }

    async fn exact_model_object(&self, name: &str, version: &str) -> Result<ModelRecord> {
        let filter = ModelVersionFilter::Exact(version.into());
        let objects = self.find_models(Some(name), Some(&filter)).await?;
        select_exact_model(objects, name, version)
    }

    /// Read the immutable group manifest from the pinned snapshot.
    pub async fn model_group(&self, group_id: &str) -> Result<ModelGroup> {
        Ok(group_plan::read_group(&self.reader, group_id).await?)
    }

    /// Resolve the group into an exact file plan without requesting artifact blobs.
    pub async fn group_plan(&self, group_id: &str) -> Result<GroupPlan> {
        let plan = group_plan(&self.reader, group_id).await?;
        Ok(group_plan::estimate_download(plan, &self.blob_cache).await)
    }

    /// List group manifests in the pinned snapshot without loading artifact files.
    pub async fn model_groups(&self) -> Result<Vec<ListedGroup>> {
        Ok(list_model_groups(&self.reader).await?)
    }

    /// Download a group using the same installed paths as the plan.
    pub async fn download_model_group(
        &self,
        group_id: &str,
        destination: impl AsRef<Path>,
    ) -> Result<Vec<DownloadedModel>> {
        let destination = destination.as_ref();
        let (plan, models, mapped) = group_plan::resolve_group(&self.reader, group_id).await?;
        reject_symlink_if_present(destination).await?;
        for part in &plan.components {
            for file in &part.files {
                ensure_safe_download_path(destination, &file.path, &destination.join(&file.path))
                    .await?;
            }
        }
        let _installation_lock = installation::begin(destination).await?;
        let mut installed = Vec::new();
        let mut downloaded = Vec::with_capacity(models.len());
        for (part, model) in plan.components.iter().zip(models) {
            let member = if mapped {
                let member = self.install_model_files(model, destination).await?;
                self.emit_model_completed(&member);
                member
            } else {
                self.install_model(model, &destination.join(&part.name))
                    .await?
            };
            installed.extend(member.blobs.iter().zip(&part.files).map(|(blob, file)| {
                InstalledFile {
                    path: file.path.clone(),
                    size: blob.size,
                    digest: blob.digest.clone(),
                }
            }));
            downloaded.push(member);
        }
        installation::complete(
            destination,
            &ModelInstallation {
                object_id: plan.group_id,
                snapshot_id: plan.snapshot_id,
                files: installed,
            },
        )
        .await?;
        Ok(downloaded)
    }

    /// Download every file declared by the model.
    /// Each blob uses mirror fallback and is atomically installed only after
    /// its declared size and all declared digests have been verified.
    pub async fn download_artifact(
        &self,
        id: &str,
        destination: impl AsRef<Path>,
    ) -> Result<Vec<DownloadedBlob>> {
        let object = self
            .reader
            .get(id)
            .await
            .context(RegistrySnafu)?
            .context(ModelNotFoundSnafu { id })?;
        Ok(self
            .download_model_object(&object, destination.as_ref())
            .await?
            .blobs)
    }

    pub async fn download_model(
        &self,
        id: &str,
        destination: impl AsRef<Path>,
    ) -> Result<Vec<DownloadedBlob>> {
        self.download_artifact(id, destination).await
    }

    async fn download_model_object(
        &self,
        object: &ModelRecord,
        destination: &Path,
    ) -> Result<DownloadedModel> {
        self.install_model(prepare_model(object)?, destination)
            .await
    }

    async fn install_model(
        &self,
        model: PreparedModel,
        destination: &Path,
    ) -> Result<DownloadedModel> {
        let lock = installation::begin(destination).await?;
        let downloaded = self.install_model_files(model, destination).await?;
        installation::complete(
            destination,
            &ModelInstallation {
                object_id: downloaded.model.object_id.clone(),
                snapshot_id: self.snapshot().snapshot_id.clone(),
                files: downloaded
                    .model
                    .files
                    .iter()
                    .zip(&downloaded.blobs)
                    .map(|(file, blob)| InstalledFile {
                        path: file.path.clone(),
                        size: blob.size,
                        digest: blob.digest.clone(),
                    })
                    .collect(),
            },
        )
        .await?;
        drop(lock);
        self.emit_model_completed(&downloaded);
        Ok(downloaded)
    }

    async fn install_model_files(
        &self,
        model: PreparedModel,
        destination: &Path,
    ) -> Result<DownloadedModel> {
        let PreparedModel {
            metadata,
            files: manifest,
        } = model;
        let id = &metadata.object_id;
        let total_bytes = manifest.iter().map(|file| file.blob.size).sum();
        self.emit(DownloadEvent::ModelStarted {
            object_id: id.clone(),
            files: manifest.len(),
            total_bytes,
        });
        let mut downloaded = Vec::with_capacity(manifest.len());
        for file in manifest {
            let relative_path = file.path.to_string_lossy().into_owned();
            self.emit(DownloadEvent::FileStarted {
                object_id: id.clone(),
                path: relative_path.clone(),
                total_bytes: file.blob.size,
            });
            let target = destination.join(&file.path);
            let blob = self
                .download_blob_to(
                    id,
                    &relative_path,
                    &file.blob,
                    destination,
                    &target,
                    file.executable,
                )
                .await?;
            downloaded.push(blob);
        }
        Ok(DownloadedModel {
            model: metadata,
            blobs: downloaded,
        })
    }

    fn emit_model_completed(&self, downloaded: &DownloadedModel) {
        self.emit(DownloadEvent::ModelCompleted {
            object_id: downloaded.model.object_id.clone(),
            files: downloaded.blobs.len(),
            total_bytes: downloaded.model.total_size,
        });
    }

    async fn download_blob_to(
        &self,
        object_id: &str,
        relative_path: &str,
        blob: &BlobRef,
        download_root: &Path,
        target: &Path,
        executable: bool,
    ) -> Result<DownloadedBlob> {
        let digests = &blob.digests;
        let primary = digests.first().context(MissingDigestSnafu)?;
        ensure_safe_download_path(download_root, relative_path, target).await?;
        let parent = target.parent().unwrap_or_else(|| Path::new("."));
        tokio::fs::create_dir_all(parent).await.context(IoSnafu {
            operation: "creating artifact file directory",
            path: parent,
        })?;
        let mut last_error = String::new();
        let context = FileDownloadContext {
            object_id,
            relative_path,
            expected_size: blob.size,
            digests,
            target,
            executable,
        };
        if reuse_installed_blob(&context).await? {
            return Ok(self.completed_blob(
                &context,
                primary,
                format!("installed:{}", blob_cache::digest_id(primary)),
            ));
        }
        if let Ok(Some(source_uri)) = self.blob_cache.restore(&context).await {
            let _ = tokio::fs::remove_file(partial_path(target)).await;
            return Ok(self.completed_blob(&context, primary, source_uri));
        }
        let mirrors: Vec<_> = blob
            .uris
            .iter()
            .filter_map(|uri| self.resolve_mirror(uri))
            .collect();
        ensure!(!mirrors.is_empty(), MissingHttpMirrorSnafu);
        for (index, mirror) in mirrors.into_iter().enumerate() {
            let attempt = index + 1;
            self.emit(DownloadEvent::MirrorStarted {
                object_id: object_id.to_owned(),
                path: relative_path.to_owned(),
                uri: mirror.uri.clone(),
                attempt,
            });
            let result = if mirror.store_key {
                self.download_stored_blob(&context, &mirror.uri, attempt)
                    .await
            } else {
                self.download_mirror(&context, &mirror, attempt).await
            };
            match result {
                Ok(()) => {
                    let _ = self.blob_cache.remember(&context).await;
                    return Ok(self.completed_blob(&context, primary, mirror.uri));
                }
                Err(error) => {
                    last_error = error.to_string();
                    self.emit(DownloadEvent::MirrorFailed {
                        object_id: object_id.to_owned(),
                        path: relative_path.to_owned(),
                        uri: mirror.uri,
                        attempt,
                        error: last_error.clone(),
                    });
                }
            }
        }
        MirrorsFailedSnafu {
            digest: primary.to_string(),
            last_error,
        }
        .fail()
    }

    async fn download_stored_blob(
        &self,
        context: &FileDownloadContext<'_>,
        key: &str,
        attempt: usize,
    ) -> Result<()> {
        let mut input = self
            .blob_store
            .as_ref()
            .expect("store mirror has a store")
            .open(key)
            .await
            .context(BlobStoreSnafu { key })?;
        let parent = context.target.parent().unwrap_or_else(|| Path::new("."));
        let (file, temporary) = tempfile::NamedTempFile::new_in(parent)
            .context(IoSnafu {
                operation: "creating temporary blob",
                path: parent,
            })?
            .into_parts();
        let mut output = tokio::fs::File::from_std(file);
        let mut size = 0;
        let mut sha256 = Sha256::new();
        let mut blake3 = blake3::Hasher::new();
        let mut buffer = vec![0; 1024 * 1024];
        loop {
            let read = input.read(&mut buffer).await.context(IoSnafu {
                operation: "reading registry blob",
                path: key,
            })?;
            if read == 0 {
                break;
            }
            size += read as u64;
            ensure!(
                size <= context.expected_size,
                SizeMismatchSnafu {
                    expected: context.expected_size,
                    actual: size,
                }
            );
            let bytes = &buffer[..read];
            sha256.update(bytes);
            blake3.update(bytes);
            output.write_all(bytes).await.context(IoSnafu {
                operation: "writing temporary blob",
                path: &temporary,
            })?;
            self.emit(DownloadEvent::Progress {
                object_id: context.object_id.to_owned(),
                path: context.relative_path.to_owned(),
                uri: key.to_owned(),
                attempt,
                downloaded_bytes: size,
                total_bytes: context.expected_size,
            });
        }
        ensure!(
            size == context.expected_size,
            SizeMismatchSnafu {
                expected: context.expected_size,
                actual: size,
            }
        );
        verify_download_digests(context.digests, &sha256, &blake3)?;
        set_executable(&output, &temporary, context.executable).await?;
        output.sync_all().await.context(IoSnafu {
            operation: "syncing temporary blob",
            path: &temporary,
        })?;
        drop(output);
        temporary
            .persist(context.target)
            .map_err(|error| error.error)
            .context(IoSnafu {
                operation: "installing verified blob",
                path: context.target,
            })?;
        Ok(())
    }

    fn completed_blob(
        &self,
        context: &FileDownloadContext<'_>,
        digest: &Digest,
        source_uri: String,
    ) -> DownloadedBlob {
        self.emit(DownloadEvent::FileCompleted {
            object_id: context.object_id.to_owned(),
            path: context.relative_path.to_owned(),
            source_uri: source_uri.clone(),
            size: context.expected_size,
        });
        DownloadedBlob {
            path: context.target.to_owned(),
            source_uri,
            size: context.expected_size,
            digest: blob_cache::digest_id(digest),
        }
    }

    async fn download_mirror(
        &self,
        context: &FileDownloadContext<'_>,
        mirror: &Mirror,
        attempt: usize,
    ) -> Result<()> {
        let had_partial = tokio::fs::metadata(partial_path(context.target))
            .await
            .is_ok_and(|metadata| metadata.len() > 0);
        let result = self.download_mirror_once(context, mirror, attempt).await;
        if had_partial && matches!(&result, Err(Error::DigestMismatch { .. })) {
            return self.download_mirror_once(context, mirror, attempt).await;
        }
        result
    }

    async fn download_mirror_once(
        &self,
        context: &FileDownloadContext<'_>,
        mirror: &Mirror,
        attempt: usize,
    ) -> Result<()> {
        let client = if mirror.registry_origin {
            &self.registry_client
        } else {
            &self.blob_client
        };
        let temporary = partial_path(context.target);
        let result = async {
            let (mut size, mut sha256, mut blake3) =
                hash_partial(&temporary, context.expected_size).await?;
            if size > 0 {
                self.emit(DownloadEvent::Resuming {
                    object_id: context.object_id.to_owned(),
                    path: context.relative_path.to_owned(),
                    uri: mirror.uri.clone(),
                    attempt,
                    offset: size,
                    total_bytes: context.expected_size,
                });
            }

            if size == context.expected_size
                && (size > 0
                    || tokio::fs::try_exists(&temporary).await.context(IoSnafu {
                        operation: "checking completed partial blob",
                        path: &temporary,
                    })?)
            {
                verify_download_digests(context.digests, &sha256, &blake3)?;
                let file = OpenOptions::new()
                    .write(true)
                    .open(&temporary)
                    .await
                    .context(IoSnafu {
                        operation: "opening completed partial blob",
                        path: &temporary,
                    })?;
                set_executable(&file, &temporary, context.executable).await?;
                tokio::fs::rename(&temporary, context.target)
                    .await
                    .context(IoSnafu {
                        operation: "installing verified blob",
                        path: context.target,
                    })?;
                return Ok(());
            }

            let mut request = client.get(&mirror.uri);
            if size > 0 {
                request = request.header(RANGE, format!("bytes={size}-"));
            }
            let response = request.send().await.context(HttpSnafu {
                operation: "requesting blob mirror",
            })?;
            let status = response.status();
            let append = size > 0 && status == StatusCode::PARTIAL_CONTENT;
            if append {
                validate_content_range(&response, size, context.expected_size, &mirror.uri)?;
            } else if size > 0 && status.is_success() {
                // A mirror may legally ignore Range. Restart safely from byte
                // zero using its complete response instead of appending it.
                size = 0;
                sha256 = Sha256::new();
                blake3 = blake3::Hasher::new();
            } else if !status.is_success() {
                return HttpStatusSnafu {
                    operation: "downloading blob mirror",
                    url: &mirror.uri,
                    status,
                }
                .fail();
            }

            let mut options = OpenOptions::new();
            options.create(true).write(true);
            if append {
                options.append(true);
            } else {
                options.truncate(true);
            }
            let mut file = options.open(&temporary).await.context(IoSnafu {
                operation: "opening partial blob",
                path: &temporary,
            })?;
            let mut stream = response.bytes_stream();
            while let Some(chunk) = stream.next().await {
                if chunk.is_err() {
                    // Tokio file writes may still be pending when the stream fails.
                    file.flush().await.context(IoSnafu {
                        operation: "flushing interrupted partial blob",
                        path: &temporary,
                    })?;
                }
                let chunk = chunk.context(HttpSnafu {
                    operation: "streaming blob mirror",
                })?;
                size = size.saturating_add(chunk.len() as u64);
                sha256.update(&chunk);
                blake3.update(&chunk);
                file.write_all(&chunk).await.context(IoSnafu {
                    operation: "writing temporary blob",
                    path: &temporary,
                })?;
                self.emit(DownloadEvent::Progress {
                    object_id: context.object_id.to_owned(),
                    path: context.relative_path.to_owned(),
                    uri: mirror.uri.clone(),
                    attempt,
                    downloaded_bytes: size,
                    total_bytes: context.expected_size,
                });
            }
            file.sync_all().await.context(IoSnafu {
                operation: "syncing temporary blob",
                path: &temporary,
            })?;
            ensure!(
                size == context.expected_size,
                SizeMismatchSnafu {
                    expected: context.expected_size,
                    actual: size,
                }
            );
            self.emit(DownloadEvent::Verifying {
                object_id: context.object_id.to_owned(),
                path: context.relative_path.to_owned(),
                downloaded_bytes: size,
            });
            verify_download_digests(context.digests, &sha256, &blake3)?;
            set_executable(&file, &temporary, context.executable).await?;
            tokio::fs::rename(&temporary, context.target)
                .await
                .context(IoSnafu {
                    operation: "installing verified blob",
                    path: context.target,
                })?;
            Ok(())
        }
        .await;
        if result.as_ref().is_err_and(partial_is_invalid) {
            let _ = tokio::fs::remove_file(&temporary).await;
        }
        result
    }

    fn resolve_mirror(&self, uri: &str) -> Option<Mirror> {
        if uri.starts_with("https://") || uri.starts_with("http://") {
            return Some(Mirror {
                uri: uri.to_owned(),
                registry_origin: !self.base_url.is_empty() && uri.starts_with(&self.base_url),
                store_key: false,
            });
        }
        if self.blob_store.is_some() {
            // Only content-addressed managed registry keys may use direct store access.
            let digest = uri.strip_prefix("blobs/blake3/")?;
            return (digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()))
                .then(|| Mirror {
                    uri: uri.to_owned(),
                    registry_origin: false,
                    store_key: true,
                });
        }
        let relative = uri.trim_start_matches('/');
        (!relative.is_empty() && !relative.split('/').any(|part| part == "..")).then(|| Mirror {
            uri: self.file_url.as_ref().map_or_else(
                || format!("{}{relative}", self.base_url),
                |file_url| file_url(relative),
            ),
            registry_origin: true,
            store_key: false,
        })
    }

    fn emit(&self, event: DownloadEvent) {
        if let Some(callback) = &self.download_callback {
            callback(&event);
        }
    }
}

impl ReaderBuilder {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            cache_dir: None,
            bearer_token: None,
            proxy: None,
            download_callback: None,
            snapshot_id: None,
        }
    }

    pub fn cache_dir(mut self, path: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(path.into());
        self
    }

    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    /// Resolve a historical snapshot through the digest chain anchored by HEAD.
    pub fn snapshot(mut self, id: impl Into<String>) -> Self {
        self.snapshot_id = Some(id.into());
        self
    }

    /// Receive download lifecycle and byte-progress events. The callback is
    /// invoked on the async download task, so it should return quickly.
    pub fn on_download_event(
        mut self,
        callback: impl Fn(&DownloadEvent) + Send + Sync + 'static,
    ) -> Self {
        self.download_callback = Some(Arc::new(callback));
        self
    }

    fn http_store(&self) -> Result<HttpStore> {
        let base_url = normalize_base_url(&self.base_url)?;
        let registry_client = build_client(self.bearer_token.as_deref(), self.proxy.as_deref())?;
        let cache_dir = self.cache_path(&base_url);
        Ok(HttpStore {
            base_url,
            client: registry_client,
            cache: LocalStore::new(cache_dir),
            memory: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    fn cache_path(&self, base_url: &str) -> PathBuf {
        self.cache_dir.clone().unwrap_or_else(|| {
            std::env::temp_dir()
                .join("artim-reader")
                .join(blake3::hash(base_url.as_bytes()).to_hex().as_str())
        })
    }

    /// Query a static registry using only HEAD, snapshot metadata, and the requested catalogs.
    #[cfg(feature = "sql")]
    pub async fn sql(self, query: &str) -> Result<serde_json::Value> {
        let store = self.http_store()?;
        let catalogs =
            artim_core::registry::CatalogReader::open(&store, self.snapshot_id.as_deref())
                .await
                .context(RegistrySnafu)?;
        sql::execute(&catalogs, query, Some(store.cache.root().to_owned())).await
    }

    #[cfg(feature = "sql")]
    pub async fn database_schema(self) -> Result<sql_schema::DatabaseSchema> {
        let store = self.http_store()?;
        sql_schema::schema_for_store(&store, self.snapshot_id.as_deref()).await
    }

    pub async fn open(self) -> Result<ArtimReader> {
        let store = self.http_store()?;
        let base_url = store.base_url.clone();
        let registry_client = store.client.clone();
        // Blob mirrors use a separate client without registry credentials.
        let blob_client = build_client(None, self.proxy.as_deref())?;
        self.finish_open(
            Arc::new(store),
            base_url,
            registry_client,
            blob_client,
            None,
        )
        .await
    }

    /// Open a backend-specific store and resolve its relative blob keys to HTTP URLs.
    pub async fn open_with_store(
        self,
        store: Arc<dyn ReadStore>,
        file_url: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Result<ArtimReader> {
        let registry_client = build_client(self.bearer_token.as_deref(), self.proxy.as_deref())?;
        let blob_client = build_client(None, self.proxy.as_deref())?;
        self.finish_open(
            store,
            String::new(),
            registry_client,
            blob_client,
            Some(Box::new(file_url)),
        )
        .await
    }

    /// Open a registry whose managed blobs can be streamed directly from its store.
    pub async fn open_direct_store(self, store: Arc<dyn ReadStore>) -> Result<ArtimReader> {
        let client = build_client(None, self.proxy.as_deref())?;
        let mut reader = self
            .finish_open(
                Arc::clone(&store),
                String::new(),
                client.clone(),
                client,
                None,
            )
            .await?;
        reader.blob_store = Some(store);
        Ok(reader)
    }

    async fn finish_open(
        self,
        store: Arc<dyn ReadStore>,
        base_url: String,
        registry_client: Client,
        blob_client: Client,
        file_url: Option<FileUrl>,
    ) -> Result<ArtimReader> {
        let cache_key = if base_url.is_empty() {
            &self.base_url
        } else {
            &base_url
        };
        let cache = self.cache_path(cache_key);
        let blob_cache = blob_cache::BlobCache::new(&cache);
        let reader = match self.snapshot_id {
            Some(id) => SnapshotReader::open_store_at(store, &id).await,
            None => SnapshotReader::open_store(store).await,
        }
        .context(RegistrySnafu)?;
        Ok(ArtimReader {
            reader,
            #[cfg(feature = "sql")]
            sql_cache: cache,
            base_url,
            registry_client,
            blob_client,
            blob_cache,
            download_callback: self.download_callback,
            file_url,
            blob_store: None,
        })
    }
}

#[async_trait]
impl ReadStore for HttpStore {
    async fn get(&self, key: &str) -> std::result::Result<Vec<u8>, StoreError> {
        if let Some(bytes) = self.memory.read().await.get(key).cloned() {
            return Ok(bytes);
        }
        if key != "HEAD" && self.cache.exists(key).await? {
            return self.cache.get(key).await;
        }
        let url = self.url(key);
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(|source| remote_error(source, "requesting HTTP registry object", key))?;
        let status = response.status();
        if !status.is_success() {
            return Err(remote_error(
                Error::HttpStatus {
                    operation: "reading registry object",
                    url,
                    status,
                },
                "reading HTTP registry object",
                key,
            ));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|source| remote_error(source, "reading HTTP registry body", key))?
            .to_vec();
        if key == "HEAD" {
            self.memory
                .write()
                .await
                .insert(key.to_owned(), bytes.clone());
        } else {
            self.cache.put_immutable(key, &bytes).await?;
        }
        Ok(bytes)
    }

    async fn exists(&self, key: &str) -> std::result::Result<bool, StoreError> {
        if self.memory.read().await.contains_key(key) || self.cache.exists(key).await? {
            return Ok(true);
        }
        let response = self
            .client
            .head(self.url(key))
            .send()
            .await
            .map_err(|source| remote_error(source, "checking HTTP registry object", key))?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        if !response.status().is_success() {
            return Err(remote_error(
                std::io::Error::other(format!("HTTP {}", response.status())),
                "checking HTTP registry object",
                key,
            ));
        }
        Ok(true)
    }
}

impl HttpStore {
    fn url(&self, key: &str) -> String {
        format!("{}{key}", self.base_url)
    }
}

fn build_client(token: Option<&str>, proxy: Option<&str>) -> Result<Client> {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static(concat!("artim-reader/", env!("CARGO_PKG_VERSION"))),
    );
    if let Some(token) = token {
        let mut value =
            HeaderValue::from_str(&format!("Bearer {token}")).context(InvalidTokenSnafu)?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }
    let mut builder = Client::builder().default_headers(headers);
    if let Some(proxy) = proxy {
        builder = builder.proxy(reqwest::Proxy::all(proxy).context(HttpClientSnafu)?);
    }
    builder.build().context(HttpClientSnafu)
}

fn normalize_base_url(value: &str) -> Result<String> {
    ensure!(
        (value.starts_with("https://") || value.starts_with("http://")),
        InvalidBaseUrlSnafu { url: value }
    );
    Ok(format!("{}/", value.trim_end_matches('/')))
}

fn model_version(object: &ModelRecord) -> Result<ModelVersion> {
    let model = &object.artifact;
    let files = manifest_file_metadata(model)?;
    let total_size = files.iter().map(|file| file.size).sum();
    Ok(ModelVersion {
        object_id: object.id.clone(),
        name: model.name.clone(),
        version: model.version.clone(),
        description: model.description.clone(),
        release_notes: model.release_notes.clone(),
        precision: model.precision.clone(),
        framework: model.framework.clone(),
        variant: model.variant.clone(),
        input_width: model.input_width,
        input_height: model.input_height,
        total_size,
        files,
    })
}

fn prepare_model(object: &ModelRecord) -> Result<PreparedModel> {
    let metadata = model_version(object)?;
    let files = object
        .artifact
        .files
        .iter()
        .map(|file| ManifestFile {
            path: PathBuf::from(&file.path),
            blob: file.blob.clone(),
            executable: file.executable,
        })
        .collect::<Vec<_>>();
    ensure!(!files.is_empty(), NoModelFilesSnafu { id: &object.id });
    Ok(PreparedModel { metadata, files })
}

fn manifest_file_metadata(model: &Model) -> Result<Vec<ModelFile>> {
    validate_manifest_paths(&model.files)?;
    model
        .files
        .iter()
        .map(|file| {
            let blob = &file.blob;
            ensure!(!blob.digests.is_empty(), MissingDigestSnafu);
            Ok(ModelFile {
                path: file.path.clone(),
                description: file.description.clone(),
                executable: file.executable,
                size: blob.size,
                media_type: blob.media_type.clone(),
                digests: blob.digests.iter().map(Digest::tagged).collect(),
            })
        })
        .collect()
}

fn validate_manifest_paths(files: &[ArtifactFile]) -> Result<()> {
    let mut paths = HashSet::with_capacity(files.len());
    let mut portable_paths = HashSet::with_capacity(files.len());
    for file in files {
        validate_artifact_path(&file.path)?;
        ensure!(
            paths.insert(file.path.as_str()),
            DuplicateArtifactPathSnafu { path: &file.path }
        );
        let portable = file.path.to_ascii_lowercase();
        ensure!(
            portable_paths.insert(portable),
            InvalidArtifactPathSnafu {
                path: &file.path,
                reason: "case-insensitive path collision",
            }
        );
    }
    Ok(())
}

fn validate_artifact_path(path: &str) -> Result<()> {
    let invalid = |reason: &'static str| InvalidArtifactPathSnafu { path, reason };
    ensure!(!path.is_empty(), invalid("path is empty"));
    ensure!(
        !path.starts_with('/') && !path.contains('\\'),
        invalid("path must be a relative POSIX path")
    );
    ensure!(
        !path
            .split('/')
            .next()
            .is_some_and(|component| component.eq_ignore_ascii_case(installation::STATE_DIR)),
        invalid("path is reserved for installation state")
    );
    ensure!(
        !path.chars().any(char::is_control),
        invalid("path contains a control character")
    );
    for component in path.split('/') {
        ensure!(
            !component.is_empty() && component != "." && component != "..",
            invalid("path contains an empty, current, or parent component")
        );
        ensure!(
            !component.contains(':') && !component.ends_with(['.', ' ']),
            invalid("path component is not portable")
        );
        ensure!(
            !component.to_ascii_lowercase().ends_with(".artim-part"),
            invalid("path is reserved for partial downloads")
        );
    }
    Ok(())
}

fn partial_path(target: &Path) -> PathBuf {
    let mut path = target.as_os_str().to_os_string();
    path.push(".artim-part");
    PathBuf::from(path)
}

async fn ensure_safe_download_path(
    download_root: &Path,
    relative_path: &str,
    target: &Path,
) -> Result<()> {
    let mut current = download_root.to_owned();
    reject_symlink_if_present(&current).await?;
    let mut components = relative_path.split('/').peekable();
    while let Some(component) = components.next() {
        current.push(component);
        if components.peek().is_some() {
            reject_symlink_if_present(&current).await?;
        }
    }
    reject_symlink_if_present(&partial_path(target)).await
}

async fn reject_symlink_if_present(path: &Path) -> Result<()> {
    match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            UnsafeDownloadPathSnafu { path }.fail()
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(Error::Io {
            source,
            operation: "checking download path safety",
            path: path.to_owned(),
        }),
    }
}

async fn hash_partial(path: &Path, expected_size: u64) -> Result<(u64, Sha256, blake3::Hasher)> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((0, Sha256::new(), blake3::Hasher::new()));
        }
        Err(source) => {
            return Err(Error::Io {
                source,
                operation: "opening partial blob for resume",
                path: path.to_owned(),
            });
        }
    };
    let length = file
        .metadata()
        .await
        .context(IoSnafu {
            operation: "reading partial blob metadata",
            path,
        })?
        .len();
    if length > expected_size {
        drop(file);
        tokio::fs::remove_file(path).await.context(IoSnafu {
            operation: "removing oversized partial blob",
            path,
        })?;
        return Ok((0, Sha256::new(), blake3::Hasher::new()));
    }
    hash_blob_file(file, path, expected_size).await
}

async fn reuse_installed_blob(context: &FileDownloadContext<'_>) -> Result<bool> {
    let path = context.target;
    let meta = installation::missing_as_none(tokio::fs::symlink_metadata(path).await).context(
        IoSnafu {
            operation: "checking existing artifact file",
            path,
        },
    )?;
    if !meta.is_some_and(|meta| meta.is_file() && meta.len() == context.expected_size) {
        return Ok(false);
    }
    let file = tokio::fs::File::open(path).await.context(IoSnafu {
        operation: "opening existing artifact file",
        path,
    })?;
    let (size, sha256, blake3) = hash_blob_file(file, path, context.expected_size).await?;
    if size != context.expected_size
        || verify_download_digests(context.digests, &sha256, &blake3).is_err()
    {
        return Ok(false);
    }
    if context.executable {
        let file = tokio::fs::File::open(path).await.context(IoSnafu {
            operation: "opening existing artifact to set permissions",
            path,
        })?;
        set_executable(&file, path, true).await?;
    }
    let _ = tokio::fs::remove_file(partial_path(path)).await;
    Ok(true)
}

async fn hash_blob_file(
    mut file: tokio::fs::File,
    path: &Path,
    expected_size: u64,
) -> Result<(u64, Sha256, blake3::Hasher)> {
    let mut sha256 = Sha256::new();
    let mut blake3 = blake3::Hasher::new();
    let mut bytes = vec![0_u8; 1024 * 1024];
    let mut hashed = 0_u64;
    loop {
        let read = file.read(&mut bytes).await.context(IoSnafu {
            operation: "hashing blob file",
            path,
        })?;
        if read == 0 {
            break;
        }
        hashed += read as u64;
        if hashed > expected_size {
            break;
        }
        sha256.update(&bytes[..read]);
        blake3.update(&bytes[..read]);
    }
    Ok((hashed, sha256, blake3))
}

fn validate_content_range(
    response: &reqwest::Response,
    expected: u64,
    expected_total: u64,
    url: &str,
) -> Result<()> {
    let value = response
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let parsed = value.strip_prefix("bytes ").and_then(|value| {
        let (range, total) = value.split_once('/')?;
        let (start, end) = range.split_once('-')?;
        Some((
            start.parse::<u64>().ok()?,
            end.parse::<u64>().ok()?,
            total.parse::<u64>().ok()?,
        ))
    });
    ensure!(
        matches!(parsed, Some((start, end, total)) if start == expected && end >= start && end < total && total == expected_total),
        InvalidContentRangeSnafu {
            url,
            value,
            expected,
        }
    );
    Ok(())
}

fn verify_download_digests(
    expected_digests: &[Digest],
    sha256: &Sha256,
    blake3: &blake3::Hasher,
) -> Result<()> {
    let sha256: [u8; 32] = sha256.clone().finalize().into();
    let blake3 = *blake3.clone().finalize().as_bytes();
    for expected in expected_digests {
        let actual = match expected.algorithm() {
            Algorithm::Sha256 => sha256,
            Algorithm::Blake3 => blake3,
        };
        ensure!(
            expected.as_bytes() == &actual,
            DigestMismatchSnafu {
                expected: expected.to_string(),
                actual: hex_string(&actual),
            }
        );
    }
    Ok(())
}

fn partial_is_invalid(error: &Error) -> bool {
    matches!(error, Error::DigestMismatch { .. })
        || matches!(
            error,
            Error::SizeMismatch { expected, actual } if actual > expected
        )
}

fn select_exact_model(objects: Vec<ModelRecord>, name: &str, version: &str) -> Result<ModelRecord> {
    let mut matching = objects.into_iter();
    let object = matching.next().context(ModelNotFoundSnafu {
        id: format!("{name}@{version}"),
    })?;
    ensure!(
        matching.next().is_none(),
        AmbiguousModelVersionSnafu { name, version }
    );
    Ok(object)
}

fn compare_versions(left: &str, right: &str) -> std::cmp::Ordering {
    match (parse_version(left), parse_version(right)) {
        (Ok(a), Ok(b)) => a.cmp_precedence(&b).then_with(|| left.cmp(right)),
        (Ok(_), Err(_)) => std::cmp::Ordering::Less,
        (Err(_), Ok(_)) => std::cmp::Ordering::Greater,
        (Err(_), Err(_)) => left.cmp(right),
    }
}

fn parse_version(value: &str) -> std::result::Result<semver::Version, semver::Error> {
    let value = value.strip_prefix('v').unwrap_or(value);
    let (core, suffix) = value.split_at(value.find(['-', '+']).unwrap_or(value.len()));
    match core.split('.').count() {
        1 => semver::Version::parse(&format!("{core}.0.0{suffix}")),
        2 => semver::Version::parse(&format!("{core}.0{suffix}")),
        _ => semver::Version::parse(value),
    }
}

/// Run the basic model selector against a pinned local or remote snapshot.
pub async fn find_models(
    reader: &SnapshotReader,
    name: Option<&str>,
    filter: Option<&ModelVersionFilter>,
) -> Result<Vec<ModelRecord>> {
    let models = reader.models().await.context(RegistrySnafu)?;
    Ok(models
        .into_iter()
        .filter(|record| {
            let model = &record.artifact;
            name.is_none_or(|name| model.name == name)
                && filter.is_none_or(|filter| filter.matches(&model.version))
        })
        .collect())
}

async fn set_executable(file: &tokio::fs::File, path: &Path, executable: bool) -> Result<()> {
    if !executable {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let mut permissions = file
            .metadata()
            .await
            .context(IoSnafu {
                operation: "reading artifact file permissions",
                path,
            })?
            .permissions();
        permissions.set_mode(permissions.mode() | 0o100);
        file.set_permissions(permissions).await.context(IoSnafu {
            operation: "setting artifact file executable bit",
            path,
        })?;
        file.sync_all().await.context(IoSnafu {
            operation: "syncing artifact file permissions",
            path,
        })?;
    }
    #[cfg(not(unix))]
    let _ = (file, path);
    Ok(())
}

fn remote_error(
    source: impl std::error::Error + Send + Sync + 'static,
    operation: &'static str,
    key: &str,
) -> StoreError {
    StoreError::Remote {
        source: Box::new(source),
        operation,
        key: key.to_owned(),
    }
}

fn hex_string(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut result = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        result.push(HEX[(byte >> 4) as usize] as char);
        result.push(HEX[(byte & 0x0f) as usize] as char);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn artifact(path: &str) -> ArtifactFile {
        ArtifactFile {
            path: path.into(),
            ..Default::default()
        }
    }

    #[test]
    fn artifact_paths_must_stay_inside_the_download_root() {
        for path in ["", "/etc/passwd", "../secret", "a/../secret", "a\\b"] {
            assert!(validate_artifact_path(path).is_err(), "accepted {path:?}");
        }
        assert!(validate_artifact_path("tokenizer/tokenizer.json").is_ok());
    }

    #[test]
    fn artifact_paths_reject_portable_collisions() {
        assert!(
            validate_manifest_paths(&[artifact("Config.json"), artifact("config.json")]).is_err()
        );
        assert!(
            validate_manifest_paths(&[artifact("config.json"), artifact("config.json")]).is_err()
        );
    }
}
