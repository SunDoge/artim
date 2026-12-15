use artim_core::{
    ArtifactFile, ArtifactSource, BlobRef, LicenseDocument, Model, ModelRecord, Snapshot,
    digest::{Algorithm, Digest as ContentHash, ParseDigestError, blake3, sha256},
    registry::SnapshotReader,
    registry::{FileRef, snapshot_key},
    store::{ByteReader, Error as StoreError, LocalStore, ObjectStore, ReadStore, hash_reader},
};
use artim_writer::{
    BackendCapabilities, HeadUpdateCapability, PublicationReceipt, SnapshotPublisher, UploadEvent,
    UploadProgress, registry::Publication, sync_store,
};
use async_trait::async_trait;
use futures_util::{TryStreamExt, stream};
use hf_hub::{
    HFClient,
    repository::{AddSource, CommitOperation},
};

use reqwest::{
    StatusCode,
    header::{AUTHORIZATION, HeaderMap, HeaderValue, USER_AGENT},
};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::{HashMap, HashSet},
    io,
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;

const DEFAULT_BRANCH: &str = "main";
const DEFAULT_PREFIX: &str = "artim";
pub const MAX_LICENSE_BYTES: usize = 1024 * 1024;
const MAX_INLINE_IMPORT_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Hugging Face operation {operation} failed: {source}"))]
    Hub {
        source: hf_hub::HFError,
        operation: &'static str,
    },
    #[snafu(display("failed to build Hugging Face HTTP client"))]
    Http { source: reqwest::Error },
    #[snafu(display("Hugging Face HTTP operation {operation} failed for {path:?}: {source}"))]
    ImportHttp {
        source: reqwest::Error,
        operation: &'static str,
        path: String,
    },
    #[snafu(display("Hugging Face returned HTTP {status} for imported file {path:?}"))]
    ImportHttpStatus { path: String, status: StatusCode },
    #[snafu(display("HF_TOKEN cannot be represented as an HTTP Authorization header"))]
    InvalidTokenHeader {
        source: reqwest::header::InvalidHeaderValue,
    },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
    #[snafu(display("invalid Hugging Face model repository ID {repo_id:?}; expected owner/name"))]
    InvalidRepoId { repo_id: String },
    #[snafu(display("invalid repository path prefix {prefix:?}"))]
    InvalidPrefix { prefix: String },
    #[snafu(display("Hugging Face branch {branch:?} did not report a commit SHA"))]
    MissingRevision { branch: String },
    #[snafu(display("Hugging Face commit response did not contain a commit SHA"))]
    MissingCommitOid,
    #[snafu(display(
        "could not confirm HEAD update after verifying parent commit {parent}: {source}; check the branch HEAD before retrying"
    ))]
    HeadUpdate {
        source: hf_hub::HFError,
        parent: String,
    },
    #[snafu(display(
        "remote HEAD at {commit} already has sequence {remote_sequence}; cannot publish a different snapshot at sequence {local_sequence}"
    ))]
    StaleSnapshot {
        commit: String,
        remote_sequence: u64,
        local_sequence: u64,
    },
    #[snafu(display("downloaded {path:?} has size {actual}, expected {expected}"))]
    SizeMismatch {
        path: String,
        expected: u64,
        actual: u64,
    },
    #[snafu(display("local registry storage operation failed"))]
    Store { source: artim_core::store::Error },
    #[snafu(display("failed to open remote Snapshot Reader"))]
    Registry { source: artim_core::registry::Error },
    #[snafu(display("registry publication or copy failed: {source}"))]
    Writer { source: artim_writer::Error },
    #[snafu(display("Hugging Face branch changed: expected {expected}, found {actual}"))]
    PublishConflict { expected: String, actual: String },
    #[snafu(display("published file {path:?} differs from the source bytes at commit {commit}"))]
    Verification { path: String, commit: String },
    #[snafu(display("Hugging Face import requires at least one file"))]
    EmptyImport,
    #[snafu(display("invalid Hugging Face import path {path:?}: {reason}"))]
    InvalidImportPath { path: String, reason: String },
    #[snafu(display("Hugging Face repository does not contain {path:?} at commit {commit}"))]
    ImportPathMissing { path: String, commit: String },
    #[snafu(display("Hugging Face import index belongs to a different repository or revision"))]
    WrongImportIndex,
    #[snafu(display("Hugging Face did not report a size for {path:?}"))]
    MissingImportSize { path: String },
    #[snafu(display("invalid Hugging Face file index for {repository:?}: {source}"))]
    ImportIndexJson {
        repository: String,
        source: serde_json::Error,
    },
    #[snafu(display("Hugging Face file {path:?} has neither an LFS SHA-256 nor a Git blob ID"))]
    MissingLfsMetadata { path: String },
    #[snafu(display(
        "Hugging Face Git file {path:?} is {size} bytes, above the {MAX_INLINE_IMPORT_BYTES}-byte import limit"
    ))]
    InlineImportTooLarge { path: String, size: u64 },
    #[snafu(display("could not download pinned Hugging Face Git file {path:?}: {source}"))]
    InlineImportDownload {
        path: String,
        source: hf_hub::HFError,
    },
    #[snafu(display("Hugging Face file {path:?} has an invalid LFS SHA-256 digest"))]
    InvalidLfsDigest {
        source: ParseDigestError,
        path: String,
    },
    #[snafu(display(
        "Hugging Face file {path:?} reports inconsistent sizes: tree={tree_size}, LFS={lfs_size}"
    ))]
    InconsistentLfsSize {
        path: String,
        tree_size: u64,
        lfs_size: u64,
    },
    #[snafu(display("multiple imported files map to artifact path {path:?}"))]
    DuplicateArtifactPath { path: String },
    #[snafu(display("license attachment targets unknown installed artifact path {path:?}"))]
    UnknownLicensePath { path: String },
    #[snafu(display(
        "model license documents must contain 1 to {MAX_LICENSE_BYTES} bytes each and at most {MAX_LICENSE_BYTES} bytes in total"
    ))]
    InvalidLicenseSize,
    #[snafu(display("invalid Hugging Face publication path {path:?}: {reason}"))]
    InvalidPublicationPath { path: String, reason: String },
    #[snafu(display("multiple publication files map to repository path {path:?}"))]
    DuplicatePublicationPath { path: String },
    #[snafu(display("publication source {} is not a regular file", path.display()))]
    InvalidPublicationSource { path: PathBuf },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HuggingFacePublication {
    pub repository_id: String,
    pub commit_oid: String,
    pub branch: String,
    pub snapshot_id: String,
    pub sequence: u64,
}

struct HubUploadProgress(UploadProgress);

impl hf_hub::progress::ProgressHandler for HubUploadProgress {
    fn on_progress(&self, event: &hf_hub::progress::ProgressEvent) {
        use hf_hub::progress::{ProgressEvent, UploadEvent as HubEvent};
        match event {
            ProgressEvent::Upload(HubEvent::Start { total_bytes, .. }) => {
                self.0.emit(UploadEvent::Bytes {
                    path: None,
                    completed: 0,
                    total: *total_bytes,
                })
            }
            ProgressEvent::Upload(HubEvent::Progress {
                bytes_completed,
                total_bytes,
                ..
            }) => self.0.emit(UploadEvent::Bytes {
                path: None,
                completed: *bytes_completed,
                total: *total_bytes,
            }),
            ProgressEvent::Upload(HubEvent::Committing) => {
                self.0.emit(UploadEvent::CommittingFiles)
            }
            _ => {}
        }
    }
}

pub struct HuggingFacePublisher {
    source_root: PathBuf,
    repository_id: String,
    token: String,
    branch: String,
    prefix: String,
    proxy: Option<String>,
    cache_dir: Option<PathBuf>,
    repository_files: Vec<PublicationFile>,
}

pub struct HuggingFaceCheckout {
    destination: PathBuf,
    repository_id: String,
    token: Option<String>,
    revision: String,
    prefix: String,
    proxy: Option<String>,
    cache_dir: Option<PathBuf>,
}

/// Imports selected files from a pinned Hugging Face revision as external Blob references.
/// Uses upstream digests for LFS weights and hashes small Git files such as configs locally.
pub struct HuggingFaceModelImporter {
    repository_id: String,
    token: Option<String>,
    revision: String,
    strip_prefix: Option<String>,
    proxy: Option<String>,
    cache_dir: Option<PathBuf>,
    licenses: Vec<(Option<String>, LicenseDocument)>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HuggingFaceModelImportSpec {
    pub object_id: String,
    pub name: String,
    pub version: String,
    pub precision: String,
    pub framework: String,
    pub description: String,
    pub release_notes: String,
    pub files: Vec<String>,
    pub variant: String,
    pub input_width: u32,
    pub input_height: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct HuggingFaceModelImport {
    pub repository_id: String,
    pub source_revision: String,
    pub commit_oid: String,
    pub object: ModelRecord,
}

/// Metadata pinned once for a collection of model imports from the same source.
pub struct HuggingFaceImportIndex {
    repository: String,
    revision: String,
    commit: String,
    files: HashMap<String, ImportSibling>,
    inline_digests: HashMap<String, ContentHash>,
}

#[derive(serde::Deserialize)]
struct ImportRepositoryInfo {
    sha: String,
    siblings: Vec<ImportSibling>,
}

#[derive(serde::Deserialize)]
struct ImportSibling {
    rfilename: String,
    size: Option<u64>,
    #[serde(rename = "blobId")]
    blob_id: Option<String>,
    lfs: Option<ImportLfs>,
}

#[derive(serde::Deserialize)]
struct ImportLfs {
    size: Option<u64>,
    sha256: Option<String>,
}

struct ImportedFile {
    filename: String,
    size: u64,
    digest: ContentHash,
}

impl ImportSibling {
    fn size_and_digest(&self) -> Result<(u64, Option<ContentHash>)> {
        let path = self.rfilename.as_str();
        let size = self
            .size
            .or_else(|| self.lfs.as_ref().and_then(|lfs| lfs.size))
            .context(MissingImportSizeSnafu { path })?;
        if let Some(lfs) = &self.lfs {
            if let Some(lfs_size) = lfs.size {
                ensure!(
                    size == lfs_size,
                    InconsistentLfsSizeSnafu {
                        path,
                        tree_size: size,
                        lfs_size
                    }
                );
            }
            let hash = lfs
                .sha256
                .as_deref()
                .context(MissingLfsMetadataSnafu { path })?;
            let digest = ContentHash::parse_hex(Algorithm::Sha256, hash)
                .context(InvalidLfsDigestSnafu { path })?;
            return Ok((size, Some(digest)));
        }
        ensure!(
            self.blob_id.as_deref().is_some_and(
                |oid| oid.len() == 40 && oid.bytes().all(|byte| byte.is_ascii_hexdigit())
            ),
            MissingLfsMetadataSnafu { path }
        );
        ensure!(
            size <= MAX_INLINE_IMPORT_BYTES,
            InlineImportTooLargeSnafu { path, size }
        );
        Ok((size, None))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HuggingFaceCheckoutResult {
    pub root: PathBuf,
    pub repository_id: String,
    pub commit_oid: String,
    pub snapshot_id: String,
    pub sequence: u64,
}

#[derive(Clone)]
pub struct HuggingFaceReadStore {
    client: HFClient,
    owner: String,
    name: String,
    commit_oid: String,
    prefix: String,
    cache: LocalStore,
}

impl HuggingFacePublisher {
    pub fn new(
        source_root: impl Into<PathBuf>,
        repository_id: impl Into<String>,
        token: impl Into<String>,
    ) -> Self {
        Self {
            source_root: source_root.into(),
            repository_id: repository_id.into(),
            token: token.into(),
            branch: DEFAULT_BRANCH.into(),
            prefix: DEFAULT_PREFIX.into(),
            proxy: None,
            cache_dir: None,
            repository_files: Vec::new(),
        }
    }

    pub fn branch(mut self, branch: impl Into<String>) -> Self {
        self.branch = branch.into();
        self
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    pub fn cache_dir(mut self, cache_dir: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(cache_dir.into());
        self
    }

    /// Add or replace a small repository-level file, such as README, LICENSE,
    /// or NOTICE, in the preparation commit before publishing Registry HEAD.
    pub fn repository_file(
        mut self,
        local_path: impl Into<PathBuf>,
        path_in_repository: impl Into<String>,
    ) -> Self {
        self.repository_files.push(PublicationFile {
            expected: None,
            local_path: local_path.into(),
            remote_path: path_in_repository.into(),
        });
        self
    }

    pub async fn publish(
        &self,
        snapshot: &Snapshot,
        expected_parent: Option<&str>,
    ) -> Result<HuggingFacePublication> {
        self.publish_with_progress(snapshot, expected_parent, &UploadProgress::default())
            .await
    }

    pub async fn publish_with_progress<'a>(
        &self,
        snapshot: impl Into<Publication<'a>>,
        expected_parent: Option<&str>,
        progress: &UploadProgress,
    ) -> Result<HuggingFacePublication> {
        let snapshot = snapshot.into();
        let (snapshot_id, sequence) = snapshot.identity();
        progress.emit(UploadEvent::Preparing);
        validate_prefix(&self.prefix)?;
        let (owner, name) = split_repo_id(&self.repository_id)?;
        let client = self.client()?;
        let repository = client.model(owner, name);
        let info = repository
            .info()
            .revision(self.branch.clone())
            .send()
            .await
            .context(HubSnafu {
                operation: "reading model repository revision",
            })?;
        let existing: HashSet<_> = info
            .siblings
            .unwrap_or_default()
            .into_iter()
            .map(|entry| entry.rfilename)
            .collect();
        let parent = info.sha.context(MissingRevisionSnafu {
            branch: &self.branch,
        })?;
        if let Some(expected) = expected_parent
            && expected != parent
        {
            return PublishConflictSnafu {
                expected,
                actual: parent,
            }
            .fail();
        }
        let head_path = format!("{}/HEAD", self.prefix);
        let previous = if existing.contains(&head_path) {
            let bytes = download(&repository, &head_path, &parent).await?;
            let remote = snapshot.decode_head(&bytes).context(RegistrySnafu)?;
            ensure!(
                remote.sequence < sequence || remote.snapshot_id == snapshot_id,
                StaleSnapshotSnafu {
                    commit: parent,
                    remote_sequence: remote.sequence,
                    local_sequence: sequence,
                }
            );
            let key = snapshot_key(&remote.snapshot);
            let bytes = download(&repository, &format!("{}/{key}", self.prefix), &parent).await?;
            if FileRef::new(&bytes) != remote.snapshot {
                return Err(artim_core::registry::Error::DigestMismatch { key })
                    .context(RegistrySnafu);
            }
            Some(remote)
        } else {
            None
        };
        let (head_bytes, keys) = snapshot
            .files_since(&self.source_root, previous.as_ref())
            .await
            .context(WriterSnafu)?;
        let already_published = keys.is_empty();
        let files = keys
            .into_iter()
            .map(|(key, expected)| PublicationFile {
                expected: Some(expected),
                local_path: self.source_root.join(&key),
                remote_path: format!("{}/{key}", self.prefix),
            })
            .collect::<Vec<_>>();
        let mut pending = Vec::new();
        let mut reused = Vec::new();
        for file in &files {
            if existing.contains(&file.remote_path) {
                reused.push(file.clone());
            } else {
                pending.push(file.clone());
            }
        }
        let mut remote_paths = files
            .iter()
            .map(|file| file.remote_path.clone())
            .collect::<HashSet<_>>();
        for file in &self.repository_files {
            validate_publication_file(file, &self.prefix)?;
            ensure!(
                remote_paths.insert(file.remote_path.clone()),
                DuplicatePublicationPathSnafu {
                    path: &file.remote_path,
                }
            );
            pending.push(file.clone());
        }

        if !reused.is_empty() {
            progress.emit(UploadEvent::Verifying);
            verify_files(&repository, &reused, &parent).await?;
        }
        let mut verified_parent = parent;
        for batch in pending.chunks(64) {
            let preparation = repository
                .create_commit()
                .operations(batch.iter().map(publication_operation).collect())
                .commit_message(format!("Prepare Artim snapshot {}", snapshot_id))
                .revision(self.branch.clone())
                .parent_commit(verified_parent)
                .maybe_progress(
                    progress
                        .is_enabled()
                        .then(|| HubUploadProgress(progress.clone())),
                )
                .send()
                .await
                .context(HubSnafu {
                    operation: "preparing immutable registry files",
                })?;
            let preparation_oid = preparation.commit_oid.context(MissingCommitOidSnafu)?;
            progress.emit(UploadEvent::Verifying);
            verify_files(&repository, batch, &preparation_oid).await?;
            verified_parent = preparation_oid;
        }
        let commit_oid = if already_published {
            verified_parent
        } else {
            progress.emit(UploadEvent::PublishingHead);
            let commit = repository
                .create_commit()
                .operations(vec![CommitOperation::Add {
                    path_in_repo: head_path,
                    source: AddSource::bytes(head_bytes),
                }])
                .commit_message(format!(
                    "Publish Artim snapshot {} (sequence {})",
                    snapshot_id, sequence
                ))
                .revision(self.branch.clone())
                .parent_commit(verified_parent.clone())
                .send()
                .await
                .context(HeadUpdateSnafu {
                    parent: verified_parent,
                })?;
            commit.commit_oid.context(MissingCommitOidSnafu)?
        };

        progress.emit(UploadEvent::Complete);
        Ok(HuggingFacePublication {
            repository_id: self.repository_id.clone(),
            commit_oid,
            branch: self.branch.clone(),
            snapshot_id: snapshot_id.to_owned(),
            sequence,
        })
    }

    fn client(&self) -> Result<HFClient> {
        build_client(
            Some(self.token.clone()),
            self.proxy.as_deref(),
            self.cache_dir.as_deref(),
        )
    }
}

impl HuggingFaceModelImporter {
    pub fn new(repository_id: impl Into<String>) -> Self {
        Self {
            repository_id: repository_id.into(),
            token: None,
            revision: DEFAULT_BRANCH.into(),
            strip_prefix: None,
            proxy: None,
            cache_dir: None,
            licenses: Vec::new(),
        }
    }

    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    pub fn revision(mut self, revision: impl Into<String>) -> Self {
        self.revision = revision.into();
        self
    }

    /// Remove this repository path prefix from every imported artifact path.
    /// For example, `split_files` maps `split_files/vae/model.safetensors`
    /// to `vae/model.safetensors` in the local model tree.
    pub fn strip_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.strip_prefix = Some(prefix.into());
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    pub fn cache_dir(mut self, cache_dir: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(cache_dir.into());
        self
    }

    pub async fn load_index(&self) -> Result<HuggingFaceImportIndex> {
        let (owner, name) = split_repo_id(&self.repository_id)?;
        let mut url = reqwest::Url::parse("https://huggingface.co/")
            .expect("the Hugging Face endpoint is a valid base URL");
        url.path_segments_mut()
            .expect("the Hugging Face endpoint is hierarchical")
            .pop_if_empty()
            .extend([
                "api",
                "models",
                owner,
                name,
                "revision",
                self.revision.as_str(),
            ]);
        url.query_pairs_mut().append_pair("blobs", "true");
        let client = build_import_client(self.token.as_deref(), self.proxy.as_deref())?;
        let response = client.get(url).send().await.context(ImportHttpSnafu {
            operation: "loading a repository file index",
            path: &self.repository_id,
        })?;
        let status = response.status();
        ensure!(
            status.is_success(),
            ImportHttpStatusSnafu {
                path: &self.repository_id,
                status
            }
        );
        let bytes = response.bytes().await.context(ImportHttpSnafu {
            operation: "reading the repository file index",
            path: &self.repository_id,
        })?;
        let info: ImportRepositoryInfo =
            serde_json::from_slice(&bytes).context(ImportIndexJsonSnafu {
                repository: &self.repository_id,
            })?;
        ensure!(
            info.sha.len() == 40 && info.sha.bytes().all(|b| b.is_ascii_hexdigit()),
            MissingRevisionSnafu {
                branch: &self.revision
            }
        );
        let files = info
            .siblings
            .into_iter()
            .map(|file| (file.rfilename.clone(), file))
            .collect();
        Ok(HuggingFaceImportIndex {
            repository: self.repository_id.clone(),
            revision: self.revision.clone(),
            commit: info.sha,
            files,
            inline_digests: HashMap::new(),
        })
    }

    pub async fn import_model(
        &self,
        specification: HuggingFaceModelImportSpec,
    ) -> Result<HuggingFaceModelImport> {
        validate_import_spec(&specification, self.strip_prefix.as_deref())?;
        let mut index = self.load_index().await?;
        self.import_model_from_index(specification, &mut index)
            .await
    }

    pub async fn import_model_from_index(
        &self,
        specification: HuggingFaceModelImportSpec,
        index: &mut HuggingFaceImportIndex,
    ) -> Result<HuggingFaceModelImport> {
        validate_import_spec(&specification, self.strip_prefix.as_deref())?;
        ensure!(
            self.repository_id == index.repository && self.revision == index.revision,
            WrongImportIndexSnafu
        );
        let (owner, name) = split_repo_id(&self.repository_id)?;
        let mut file_licenses = HashMap::<String, Vec<LicenseDocument>>::new();
        let mut model_licenses = Vec::new();
        let mut remaining = MAX_LICENSE_BYTES;
        for (target, document) in &self.licenses {
            ensure!(
                !document.content.is_empty() && document.content.len() <= remaining,
                InvalidLicenseSizeSnafu
            );
            remaining -= document.content.len();
            if let Some(path) = target {
                let mut found = false;
                for source in &specification.files {
                    if artifact_path(source, self.strip_prefix.as_deref())? == *path {
                        found = true;
                        break;
                    }
                }
                ensure!(found, UnknownLicensePathSnafu { path });
                file_licenses
                    .entry(path.clone())
                    .or_default()
                    .push(document.clone());
            } else {
                model_licenses.push(document.clone());
            }
        }
        let client = build_client(
            self.token.clone(),
            self.proxy.as_deref(),
            self.cache_dir.as_deref(),
        )?;
        let repository = client.model(owner, name);
        let commit_oid = index.commit.clone();
        let mut entries = Vec::with_capacity(specification.files.len());
        for path in &specification.files {
            let metadata = index.files.get(path).context(ImportPathMissingSnafu {
                path,
                commit: &commit_oid,
            })?;
            let (size, digest) = metadata.size_and_digest()?;
            let digest = if let Some(digest) = digest {
                digest
            } else if let Some(digest) = index.inline_digests.get(path) {
                digest.clone()
            } else {
                let bytes = repository
                    .download_file_to_bytes()
                    .filename(path.clone())
                    .revision(commit_oid.clone())
                    .send()
                    .await
                    .context(InlineImportDownloadSnafu { path })?;
                let actual = bytes.len() as u64;
                ensure!(
                    actual == size,
                    SizeMismatchSnafu {
                        path,
                        expected: size,
                        actual,
                    }
                );
                let digest = sha256(&bytes);
                index.inline_digests.insert(path.clone(), digest.clone());
                digest
            };
            entries.push(ImportedFile {
                filename: path.clone(),
                size,
                digest,
            });
        }
        let object = build_imported_model(
            &self.repository_id,
            &commit_oid,
            self.strip_prefix.as_deref(),
            specification,
            entries,
            (model_licenses, file_licenses),
        )?;
        Ok(HuggingFaceModelImport {
            repository_id: self.repository_id.clone(),
            source_revision: self.revision.clone(),
            commit_oid,
            object,
        })
    }

    /// Attach a document to the whole model or to one installed artifact path.
    pub fn license(mut self, target: Option<String>, mut document: LicenseDocument) -> Self {
        document.digest = blake3(&document.content).into();
        self.licenses.push((target, document));
        self
    }
}

#[async_trait]
impl SnapshotPublisher for HuggingFacePublisher {
    type Error = Error;

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            head_update: HeadUpdateCapability::ConditionalUpdate,
            atomic_multi_file_commit: true,
            range_read: true,
            immutable_revision: true,
            external_blob_upload: true,
        }
    }

    async fn publish_snapshot(&self, snapshot: &Snapshot) -> Result<PublicationReceipt> {
        let publication = self.publish(snapshot, None).await?;
        Ok(PublicationReceipt {
            backend: "huggingface",
            repository: publication.repository_id,
            revision: publication.commit_oid,
            snapshot_id: publication.snapshot_id,
            sequence: publication.sequence,
        })
    }
}

impl HuggingFaceCheckout {
    pub fn new(
        destination: impl Into<PathBuf>,
        repository_id: impl Into<String>,
        token: Option<String>,
    ) -> Self {
        Self {
            destination: destination.into(),
            repository_id: repository_id.into(),
            token,
            revision: DEFAULT_BRANCH.into(),
            prefix: DEFAULT_PREFIX.into(),
            proxy: None,
            cache_dir: None,
        }
    }

    pub fn revision(mut self, revision: impl Into<String>) -> Self {
        self.revision = revision.into();
        self
    }

    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    pub fn cache_dir(mut self, cache_dir: impl Into<PathBuf>) -> Self {
        self.cache_dir = Some(cache_dir.into());
        self
    }

    pub async fn sync(&self) -> Result<HuggingFaceCheckoutResult> {
        let source = self.open_store().await?;
        let snapshot = sync_store(&source, &LocalStore::new(&self.destination))
            .await
            .context(WriterSnafu)?;
        Ok(HuggingFaceCheckoutResult {
            root: self.destination.clone(),
            repository_id: self.repository_id.clone(),
            commit_oid: source.commit_oid,
            snapshot_id: snapshot.snapshot_id,
            sequence: snapshot.sequence,
        })
    }

    pub async fn open_store(&self) -> Result<HuggingFaceReadStore> {
        validate_prefix(&self.prefix)?;
        let (owner, name) = split_repo_id(&self.repository_id)?;
        let client = build_client(
            self.token.clone(),
            self.proxy.as_deref(),
            self.cache_dir.as_deref(),
        )?;
        let repository = client.model(owner, name);
        let info = repository
            .info()
            .revision(self.revision.clone())
            .send()
            .await
            .context(HubSnafu {
                operation: "resolving reader revision",
            })?;
        let commit_oid = info.sha.context(MissingRevisionSnafu {
            branch: &self.revision,
        })?;
        Ok(HuggingFaceReadStore {
            client,
            owner: owner.to_owned(),
            name: name.to_owned(),
            cache: LocalStore::new(self.destination.join(".artim-hf-objects").join(&commit_oid)),
            commit_oid,
            prefix: self.prefix.clone(),
        })
    }

    pub async fn reader(&self) -> Result<SnapshotReader> {
        SnapshotReader::open_store(Arc::new(self.open_store().await?))
            .await
            .context(RegistrySnafu)
    }
}

impl HuggingFaceReadStore {
    pub fn commit_oid(&self) -> &str {
        &self.commit_oid
    }

    fn remote_path(&self, key: &str) -> String {
        format!("{}/{}", self.prefix, key)
    }

    async fn remote_get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        let remote_path = self.remote_path(key);
        let repository = self.client.model(&self.owner, &self.name);
        let request = repository
            .download_file_to_bytes()
            .filename(remote_path)
            .revision(self.commit_oid.clone());
        request
            .send()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|source| StoreError::Remote {
                source: Box::new(source),
                operation: "reading Hugging Face file",
                key: key.to_owned(),
            })
    }
}

#[async_trait]
impl ReadStore for HuggingFaceReadStore {
    async fn get(&self, key: &str) -> std::result::Result<Vec<u8>, StoreError> {
        if self.cache.exists(key).await? {
            return self.cache.get(key).await;
        }
        let bytes = self.remote_get(key).await?;
        self.cache.put_immutable(key, &bytes).await?;
        Ok(bytes)
    }

    async fn open(&self, key: &str) -> std::result::Result<Box<ByteReader<'static>>, StoreError> {
        if self.cache.exists(key).await? {
            return self.cache.open(key).await;
        }
        let repository = self.client.model(&self.owner, &self.name);
        let (_, stream) = repository
            .download_file_stream()
            .filename(self.remote_path(key))
            .revision(self.commit_oid.clone())
            .send()
            .await
            .map_err(|source| StoreError::Remote {
                source: Box::new(source),
                operation: "opening Hugging Face file stream",
                key: key.to_owned(),
            })?;
        Ok(Box::new(StreamReader::new(
            stream.map_err(io::Error::other),
        )))
    }

    async fn exists(&self, key: &str) -> std::result::Result<bool, StoreError> {
        if self.cache.exists(key).await? {
            return Ok(true);
        }
        self.get(key).await.map(|_| true)
    }
}

fn build_client(
    token: Option<String>,
    proxy: Option<&str>,
    cache_dir: Option<&Path>,
) -> Result<HFClient> {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static(concat!("artim/", env!("CARGO_PKG_VERSION"))),
    );
    let mut builder = reqwest::Client::builder().default_headers(headers);
    if let Some(proxy) = proxy {
        builder = builder.proxy(reqwest::Proxy::all(proxy).context(HttpSnafu)?);
    }
    let http = builder.build().context(HttpSnafu)?;
    let mut builder = HFClient::builder().client(http);
    if let Some(token) = token {
        builder = builder.token(token);
    }
    if let Some(cache_dir) = cache_dir {
        builder = builder.cache_dir(cache_dir);
    }
    builder.build().context(HubSnafu {
        operation: "building Hugging Face client",
    })
}

fn build_import_client(token: Option<&str>, proxy: Option<&str>) -> Result<reqwest::Client> {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static(concat!("artim/", env!("CARGO_PKG_VERSION"))),
    );
    if let Some(token) = token {
        let mut value =
            HeaderValue::from_str(&format!("Bearer {token}")).context(InvalidTokenHeaderSnafu)?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }
    let mut builder = reqwest::Client::builder()
        .default_headers(headers)
        .redirect(reqwest::redirect::Policy::none());
    if let Some(proxy) = proxy {
        builder = builder.proxy(reqwest::Proxy::all(proxy).context(HttpSnafu)?);
    }
    builder.build().context(HttpSnafu)
}

fn validate_import_spec(
    specification: &HuggingFaceModelImportSpec,
    strip_prefix: Option<&str>,
) -> Result<()> {
    ensure!(!specification.files.is_empty(), EmptyImportSnafu);
    ensure!(
        !specification.object_id.trim().is_empty(),
        InvalidImportPathSnafu {
            path: &specification.object_id,
            reason: "object ID must not be empty",
        }
    );
    ensure!(
        specification.name.trim().is_empty() == specification.version.trim().is_empty(),
        InvalidImportPathSnafu {
            path: &specification.object_id,
            reason: "provide both model name and version or omit both",
        }
    );
    if let Some(prefix) = strip_prefix {
        validate_repo_path(prefix.trim_matches('/'))?;
    }
    let mut sources = HashSet::new();
    let mut targets = HashSet::new();
    for source in &specification.files {
        validate_repo_path(source)?;
        ensure!(
            sources.insert(source),
            InvalidImportPathSnafu {
                path: source,
                reason: "source path was specified more than once",
            }
        );
        let target = artifact_path(source, strip_prefix)?;
        ensure!(
            targets.insert(target.clone()),
            DuplicateArtifactPathSnafu { path: target }
        );
    }
    Ok(())
}

fn validate_repo_path(path: &str) -> Result<()> {
    ensure!(
        !path.is_empty()
            && !path.starts_with('/')
            && !path.ends_with('/')
            && !path.contains('\\')
            && !path
                .split('/')
                .any(|component| component.is_empty() || component == "." || component == ".."),
        InvalidImportPathSnafu {
            path,
            reason: "expected a portable repository-relative file path",
        }
    );
    Ok(())
}

fn artifact_path(source: &str, strip_prefix: Option<&str>) -> Result<String> {
    let Some(prefix) = strip_prefix else {
        return Ok(source.to_owned());
    };
    let prefix = prefix.trim_matches('/');
    let expected = format!("{prefix}/");
    let target = source
        .strip_prefix(&expected)
        .ok_or_else(|| Error::InvalidImportPath {
            path: source.to_owned(),
            reason: format!("path is not below --strip-prefix {prefix:?}"),
        })?;
    validate_repo_path(target)?;
    Ok(target.to_owned())
}

fn build_imported_model(
    repository_id: &str,
    commit_oid: &str,
    strip_prefix: Option<&str>,
    specification: HuggingFaceModelImportSpec,
    entries: Vec<ImportedFile>,
    (licenses, mut file_licenses): (Vec<LicenseDocument>, HashMap<String, Vec<LicenseDocument>>),
) -> Result<ModelRecord> {
    let mut by_path = HashMap::new();
    for entry in entries {
        by_path.insert(entry.filename.clone(), entry);
    }

    let mut files = Vec::with_capacity(specification.files.len());
    for source_path in &specification.files {
        let entry = by_path
            .remove(source_path)
            .context(ImportPathMissingSnafu {
                path: source_path,
                commit: commit_oid,
            })?;
        let path = entry.filename;
        let target_path = artifact_path(&path, strip_prefix)?;
        files.push(ArtifactFile {
            licenses: file_licenses.remove(&target_path).unwrap_or_default(),
            path: target_path,
            blob: BlobRef {
                digests: vec![entry.digest],
                size: entry.size,
                media_type: media_type(&path).into(),
                uris: vec![model_resolve_url(repository_id, commit_oid, &path)],
            },
            description: format!("Imported from {repository_id}/{path}"),
            source: artifact_source(repository_id, commit_oid, path).into(),
            ..Default::default()
        });
    }

    let model = Model {
        name: specification.name,
        precision: specification.precision,
        framework: specification.framework,
        files,
        version: specification.version,
        description: specification.description,
        release_notes: specification.release_notes,
        source: artifact_source(repository_id, commit_oid, String::new()).into(),
        licenses,
        variant: specification.variant,
        input_width: specification.input_width,
        input_height: specification.input_height,
        ..Default::default()
    };
    Ok(ModelRecord {
        id: specification.object_id,
        artifact: model,
        schema: None,
        published_at: None,
    })
}

fn artifact_source(repository_id: &str, revision: &str, path: String) -> ArtifactSource {
    ArtifactSource {
        repository_uri: format!("https://huggingface.co/{repository_id}"),
        revision: revision.into(),
        path,
    }
}

fn model_resolve_url(repository_id: &str, commit_oid: &str, path: &str) -> String {
    let mut url = reqwest::Url::parse("https://huggingface.co/")
        .expect("the Hugging Face endpoint is a valid base URL");
    {
        let mut segments = url
            .path_segments_mut()
            .expect("the Hugging Face endpoint is a hierarchical URL");
        segments.pop_if_empty();
        segments.extend(repository_id.split('/'));
        segments.extend(["resolve", commit_oid]);
        segments.extend(path.split('/'));
    }
    url.into()
}

fn media_type(path: &str) -> &'static str {
    match Path::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
    {
        Some("safetensors") => "application/x-safetensors",
        Some("json") => "application/json",
        Some("md") => "text/markdown; charset=utf-8",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn download(
    repository: &hf_hub::repository::HFRepository<hf_hub::RepoTypeModel>,
    path: &str,
    revision: &str,
) -> Result<Vec<u8>> {
    repository
        .download_file_to_bytes()
        .filename(path.to_owned())
        .revision(revision.to_owned())
        .send()
        .await
        .context(HubSnafu {
            operation: "downloading registry file",
        })
        .map(|bytes| bytes.to_vec())
}

#[derive(Clone)]
struct PublicationFile {
    expected: Option<FileRef>,
    local_path: PathBuf,
    remote_path: String,
}

fn publication_operation(file: &PublicationFile) -> CommitOperation {
    CommitOperation::Add {
        path_in_repo: file.remote_path.clone(),
        source: AddSource::file(&file.local_path),
    }
}

fn validate_publication_file(file: &PublicationFile, registry_prefix: &str) -> Result<()> {
    ensure!(
        file.local_path.is_file(),
        InvalidPublicationSourceSnafu {
            path: &file.local_path,
        }
    );
    ensure!(
        !file.remote_path.is_empty()
            && !file.remote_path.starts_with('/')
            && !file.remote_path.ends_with('/')
            && !file.remote_path.contains('\\')
            && !file
                .remote_path
                .split('/')
                .any(|component| component.is_empty() || component == "." || component == ".."),
        InvalidPublicationPathSnafu {
            path: &file.remote_path,
            reason: "expected a portable repository-relative file path",
        }
    );
    ensure!(
        file.remote_path != registry_prefix
            && !file.remote_path.starts_with(&format!("{registry_prefix}/"))
            && !registry_prefix.starts_with(&format!("{}/", file.remote_path))
            && !file
                .remote_path
                .split('/')
                .any(|part| matches!(part, ".gitattributes" | ".git")),
        InvalidPublicationPathSnafu {
            path: &file.remote_path,
            reason: "repository file cannot overlap the immutable Registry prefix",
        }
    );
    Ok(())
}

fn split_repo_id(repo_id: &str) -> Result<(&str, &str)> {
    let (owner, name) = repo_id
        .split_once('/')
        .context(InvalidRepoIdSnafu { repo_id })?;
    ensure!(
        !owner.is_empty() && !name.is_empty() && !name.contains('/'),
        InvalidRepoIdSnafu { repo_id }
    );
    Ok((owner, name))
}

fn validate_prefix(prefix: &str) -> Result<()> {
    let path = Path::new(prefix);
    ensure!(
        !prefix.is_empty()
            && !path.is_absolute()
            && !path
                .components()
                .any(|component| !matches!(component, Component::Normal(_))),
        InvalidPrefixSnafu { prefix }
    );
    Ok(())
}

async fn verify_files(
    repository: &hf_hub::repository::HFRepository<hf_hub::RepoTypeModel>,
    files: &[PublicationFile],
    commit_oid: &str,
) -> Result<()> {
    stream::iter(files.iter().map(Ok))
        .try_for_each_concurrent(4, |file| async move {
            let expected = if let Some(reference) = &file.expected {
                reference.clone()
            } else {
                let mut local = tokio::fs::File::open(&file.local_path)
                    .await
                    .context(IoSnafu {
                        operation: "opening source file for verification",
                        path: &file.local_path,
                    })?;
                hash_reader(&mut local, Algorithm::Blake3)
                    .await
                    .context(IoSnafu {
                        operation: "hashing source file for verification",
                        path: &file.local_path,
                    })?
            };
            let (_, stream) = repository
                .download_file_stream()
                .filename(file.remote_path.clone())
                .revision(commit_oid.to_owned())
                .send()
                .await
                .context(HubSnafu {
                    operation: "verifying published file",
                })?;
            let mut remote = StreamReader::new(stream.map_err(io::Error::other))
                .take(expected.size.saturating_add(1));
            let actual = hash_reader(&mut remote, Algorithm::Blake3)
                .await
                .context(IoSnafu {
                    operation: "hashing published file",
                    path: Path::new(&file.remote_path),
                })?;
            ensure!(
                actual == expected,
                VerificationSnafu {
                    path: &file.remote_path,
                    commit: commit_oid,
                }
            );
            Ok(())
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn import_spec(files: Vec<String>) -> HuggingFaceModelImportSpec {
        HuggingFaceModelImportSpec {
            object_id: "model:anima-turbo@1.1".into(),
            name: "Anima-Turbo".into(),
            version: "1.1".into(),
            precision: "bf16".into(),
            framework: "comfyui".into(),
            description: "Fast Anima variant".into(),
            release_notes: "Pinned import".into(),
            files,
            ..Default::default()
        }
    }

    fn lfs_file(path: &str, size: u64, sha256: &str) -> ImportedFile {
        ImportedFile {
            filename: path.into(),
            size,
            digest: ContentHash::parse_hex(Algorithm::Sha256, sha256).unwrap(),
        }
    }

    #[test]
    fn rejects_repository_without_owner() {
        assert!(matches!(
            split_repo_id("model"),
            Err(Error::InvalidRepoId { .. })
        ));
    }

    #[test]
    fn repository_files_cannot_overlap_the_registry_or_escape_the_repository() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("README.md");
        std::fs::write(&source, b"metadata").unwrap();
        let file = |remote_path: &str| PublicationFile {
            expected: None,
            local_path: source.clone(),
            remote_path: remote_path.into(),
        };
        assert!(validate_publication_file(&file("README.md"), "artim").is_ok());
        assert!(matches!(
            validate_publication_file(&file("../README.md"), "artim"),
            Err(Error::InvalidPublicationPath { .. })
        ));
        assert!(matches!(
            validate_publication_file(&file("artim/HEAD"), "artim"),
            Err(Error::InvalidPublicationPath { .. })
        ));
    }

    #[test]
    fn imports_lfs_metadata_without_copying_payload_bytes() {
        let source = "split_files/diffusion_models/anima-turbo-v1.1.safetensors";
        let sha256 = "fba11953276b57edf59d1dc4f1857ac05aa079c56f982b4d7c20298d57d3f7eb";
        let specification = import_spec(vec![source.into()]);
        validate_import_spec(&specification, Some("split_files")).unwrap();
        let document = LicenseDocument {
            name: "Test license".into(),
            content: b"Original\r\n".as_slice().into(),
            ..Default::default()
        };
        let importer =
            HuggingFaceModelImporter::new("circlestone-labs/Anima").license(None, document);
        let (_, license) = importer.licenses.into_iter().next().unwrap();
        let object = build_imported_model(
            "circlestone-labs/Anima",
            "6e0b2da2112573380abfb6a1435a60a994b254f2",
            Some("split_files"),
            specification,
            vec![lfs_file(source, 4_182_230_656, sha256)],
            (vec![license], HashMap::new()),
        )
        .unwrap();

        let model = object.artifact;
        assert_eq!(model.name, "Anima-Turbo");
        assert_eq!(
            model.source.as_ref().unwrap().revision,
            "6e0b2da2112573380abfb6a1435a60a994b254f2"
        );
        assert_eq!(model.files[0].source.as_ref().unwrap().path, source);
        assert_eq!(model.licenses[0].content.as_slice(), b"Original\r\n");
        assert_eq!(
            model.licenses[0].digest.clone().unwrap(),
            blake3(b"Original\r\n")
        );
        assert_eq!(model.files.len(), 1);
        assert_eq!(
            model.files[0].path,
            "diffusion_models/anima-turbo-v1.1.safetensors"
        );
        let blob = &model.files[0].blob;
        assert_eq!(blob.size, 4_182_230_656);
        assert_eq!(
            blob.digests[0],
            ContentHash::parse_hex(Algorithm::Sha256, sha256).unwrap()
        );
        assert_eq!(
            blob.uris,
            [
                "https://huggingface.co/circlestone-labs/Anima/resolve/6e0b2da2112573380abfb6a1435a60a994b254f2/split_files/diffusion_models/anima-turbo-v1.1.safetensors"
            ]
        );
    }

    #[test]
    fn import_rejects_unsafe_duplicate_and_unidentified_files() {
        assert!(matches!(
            validate_import_spec(&import_spec(vec!["../weights.bin".into()]), None),
            Err(Error::InvalidImportPath { .. })
        ));
        assert!(matches!(
            validate_import_spec(
                &import_spec(vec!["weights.bin".into(), "weights.bin".into()]),
                None
            ),
            Err(Error::InvalidImportPath { .. })
        ));
        let mut file = ImportSibling {
            rfilename: "config.json".into(),
            size: Some(10),
            blob_id: None,
            lfs: None,
        };
        assert!(matches!(
            file.size_and_digest(),
            Err(Error::MissingLfsMetadata { .. })
        ));
        file.blob_id = Some("a".repeat(40));
        assert!(file.size_and_digest().unwrap().1.is_none());
        file.size = Some(MAX_INLINE_IMPORT_BYTES + 1);
        assert!(matches!(
            file.size_and_digest(),
            Err(Error::InlineImportTooLarge { .. })
        ));
        file.lfs = Some(ImportLfs {
            size: file.size,
            sha256: Some("a".repeat(40)),
        });
        assert!(matches!(
            file.size_and_digest(),
            Err(Error::InvalidLfsDigest { .. })
        ));
        file.lfs.as_mut().unwrap().sha256 = Some("a".repeat(64));
        assert!(file.size_and_digest().unwrap().1.is_some());
    }
}
