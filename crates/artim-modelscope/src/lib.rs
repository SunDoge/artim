//! Native ModelScope storage adapter for Artim.
//!
//! ModelScope is used as a commit-oriented object store: immutable registry
//! files are uploaded first and `HEAD` is committed last.  The Hub commit API
//! does not expose an expected-parent precondition, so publication deliberately
//! implements Artim's `SingleWriter` mode rather than claiming cross-process
//! compare-and-swap semantics.

use artim_core::{
    ArtifactFile, ArtifactSource, BlobRef, Model, ModelRecord, Snapshot,
    digest::{Algorithm, Digest as ContentHash, ParseDigestError},
    registry::{FileRef, SnapshotReader, snapshot_key},
    store::{Error as StoreError, LocalStore, ObjectStore, ReadStore, hash_reader},
};
use artim_writer::{
    BackendCapabilities, HeadUpdateCapability, PublicationReceipt, RegistryWriter,
    SnapshotPublisher, UploadEvent, UploadProgress, registry::Publication,
};
use async_trait::async_trait;
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64};
use futures_util::{StreamExt, TryStreamExt, stream};

use artim_core::store::ByteReader;
use reqwest::{
    Client, StatusCode,
    header::{AUTHORIZATION, COOKIE, HeaderMap, HeaderValue, USER_AGENT},
};
use serde::Serialize;
use serde_json::Value;
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::HashSet,
    io,
    path::{Component, Path, PathBuf},
    sync::Arc,
};
use tokio::io::AsyncReadExt;
use tokio_util::io::{ReaderStream, StreamReader};

const DEFAULT_ENDPOINT: &str = "https://www.modelscope.cn";
const DEFAULT_BRANCH: &str = "master";
const DEFAULT_PREFIX: &str = "artim";
const COMMIT_BATCH_SIZE: usize = 256;
const LFS_THRESHOLD: u64 = 64 * 1024;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("failed to build ModelScope HTTP client"))]
    HttpClient { source: reqwest::Error },
    #[snafu(display("ModelScope HTTP operation {operation} failed"))]
    Http {
        source: reqwest::Error,
        operation: &'static str,
    },
    #[snafu(display("ModelScope API operation {operation} returned HTTP {status}: {body}"))]
    Api {
        operation: &'static str,
        status: StatusCode,
        body: String,
    },
    #[snafu(display("ModelScope API operation {operation} returned an invalid response"))]
    InvalidResponse { operation: &'static str },
    #[snafu(display("invalid ModelScope API token header"))]
    InvalidToken {
        source: reqwest::header::InvalidHeaderValue,
    },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
    #[snafu(display("invalid ModelScope model repository ID {repo_id:?}; expected owner/name"))]
    InvalidRepoId { repo_id: String },
    #[snafu(display("invalid repository path prefix {prefix:?}"))]
    InvalidPrefix { prefix: String },
    #[snafu(display("registry source {} has no published HEAD", path.display()))]
    MissingHead { path: PathBuf },
    #[snafu(display("ModelScope commit response did not contain a commit ID"))]
    MissingCommitId,
    #[snafu(display("ModelScope rejected LFS object {oid}: {reason}"))]
    RejectedLfsObject { oid: String, reason: String },
    #[snafu(display("ModelScope revision {revision:?} does not exist"))]
    MissingRevision { revision: String },
    #[snafu(display("could not import ModelScope file {path:?}: {source}"))]
    ManagedImport {
        source: artim_writer::Error,
        path: String,
    },
    #[snafu(display("invalid content digest for {path:?}"))]
    InvalidDigest {
        source: ParseDigestError,
        path: String,
    },
    #[snafu(display("published file {path:?} differs from the source bytes at commit {commit}"))]
    Verification { path: String, commit: String },
    #[snafu(display("local registry storage operation failed"))]
    Store { source: artim_core::store::Error },
    #[snafu(display("failed to open remote Snapshot Reader"))]
    Registry { source: artim_core::registry::Error },
    #[snafu(display("registry publication or copy failed: {source}"))]
    Writer { source: artim_writer::Error },
    #[snafu(display("path is not valid UTF-8: {}", path.display()))]
    NonUtf8Path { path: PathBuf },
    #[snafu(display("invalid ModelScope import file {path:?}: {reason}"))]
    ImportFile { path: String, reason: &'static str },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub struct ModelScopeImport<'a> {
    pub repository: &'a str,
    pub revision: &'a str,
    pub token: Option<&'a str>,
    pub proxy: Option<&'a str>,
    pub files: &'a [String],
    pub strip_prefix: Option<&'a str>,
    pub managed_registry: Option<&'a RegistryWriter>,
}

/// Resolve selected repository files using the pinned tree metadata only.
pub async fn import_model(
    options: ModelScopeImport<'_>,
    object_id: String,
    mut model: Model,
) -> Result<(ModelRecord, String)> {
    let ModelScopeImport {
        repository,
        revision,
        token,
        proxy,
        files,
        strip_prefix,
        managed_registry,
    } = options;
    validate_repo_id(repository)?;
    ensure!(
        repository.split('/').all(|part| {
            part.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
                && part != "."
                && part != ".."
        }),
        InvalidRepoIdSnafu {
            repo_id: repository
        }
    );
    ensure!(
        !files.is_empty(),
        ImportFileSnafu {
            path: "",
            reason: "select at least one file",
        }
    );
    let client = build_client(token, proxy)?;
    let commit = resolve_revision(&client, DEFAULT_ENDPOINT, repository, revision).await?;
    let entries = list_entries(&client, DEFAULT_ENDPOINT, repository, &commit).await?;
    let source = ArtifactSource {
        repository_uri: format!("{DEFAULT_ENDPOINT}/models/{repository}"),
        revision: commit.clone(),
        ..Default::default()
    };
    let mut installed = HashSet::new();
    for path in files {
        let target = match strip_prefix {
            Some(prefix) => path
                .strip_prefix(prefix.trim_end_matches('/'))
                .and_then(|p| p.strip_prefix('/'))
                .context(ImportFileSnafu {
                    path,
                    reason: "outside strip_prefix",
                })?,
            None => path.as_str(),
        };
        ensure!(
            [path.as_str(), target].iter().all(|p| {
                !p.contains(['\\', ':'])
                    && p.split('/').all(|c| !c.is_empty() && c != "." && c != "..")
            }),
            ImportFileSnafu {
                path,
                reason: "expected a portable repository-relative path",
            }
        );
        ensure!(
            installed.insert(target.to_ascii_lowercase()),
            ImportFileSnafu {
                path,
                reason: "duplicate installed path",
            }
        );
        let entry = entries
            .iter()
            .find(|entry| {
                entry["Path"].as_str() == Some(path) && entry["Type"].as_str() == Some("blob")
            })
            .context(ImportFileSnafu {
                path,
                reason: "file missing at pinned commit",
            })?;
        let digest = entry["Sha256"].as_str().context(ImportFileSnafu {
            path,
            reason: "missing SHA-256",
        })?;
        let digest = ContentHash::parse_hex(Algorithm::Sha256, digest)
            .context(InvalidDigestSnafu { path })?;
        let size = entry["Size"].as_u64().context(ImportFileSnafu {
            path,
            reason: "missing file size",
        })?;
        let mut uri = reqwest::Url::parse(&format!(
            "{DEFAULT_ENDPOINT}/api/v1/models/{repository}/repo"
        ))
        .expect("validated ModelScope repository URL");
        uri.query_pairs_mut()
            .append_pair("Revision", &commit)
            .append_pair("FilePath", path);
        let mut blob = if let Some(registry) = managed_registry {
            let stream = download_response(&client, DEFAULT_ENDPOINT, repository, path, &commit)
                .await?
                .bytes_stream()
                .map_err(io::Error::other);
            let expected = FileRef {
                digest: digest.clone(),
                size,
            };
            let mut blob = registry
                .store_blob_stream(&mut StreamReader::new(Box::pin(stream)), Some(&expected))
                .await
                .context(ManagedImportSnafu { path })?;
            blob.digests.push(digest);
            blob
        } else {
            BlobRef {
                digests: vec![digest],
                size,
                uris: vec![uri.into()],
                ..Default::default()
            }
        };
        blob.media_type = if target.ends_with(".json") {
            "application/json"
        } else {
            "application/octet-stream"
        }
        .into();
        model.files.push(ArtifactFile {
            path: target.into(),
            blob,
            source: ArtifactSource {
                path: path.clone(),
                ..source.clone()
            }
            .into(),
            ..Default::default()
        });
    }
    model.source = source.into();
    Ok((
        ModelRecord {
            id: object_id,
            artifact: model,
            schema: None,
            published_at: None,
        },
        commit,
    ))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ModelScopePublication {
    pub repository_id: String,
    pub commit_id: String,
    pub branch: String,
    pub snapshot_id: String,
    pub sequence: u64,
}

pub struct ModelScopePublisher {
    source_root: PathBuf,
    repository_id: String,
    token: String,
    branch: String,
    prefix: String,
    endpoint: String,
    proxy: Option<String>,
}

pub struct ModelScopeCheckout {
    destination: PathBuf,
    repository_id: String,
    token: Option<String>,
    revision: String,
    prefix: String,
    endpoint: String,
    proxy: Option<String>,
}

#[derive(Clone)]
pub struct ModelScopeReadStore {
    client: Client,
    endpoint: String,
    repository_id: String,
    commit_id: String,
    prefix: String,
    cache: LocalStore,
}

impl ModelScopePublisher {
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
            endpoint: DEFAULT_ENDPOINT.into(),
            proxy: None,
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

    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into().trim_end_matches('/').to_owned();
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    /// Publish in `SingleWriter` mode. Immutable files are committed before
    /// the final commit that replaces the protocol-level `HEAD` pointer.
    pub async fn publish(&self, snapshot: &Snapshot) -> Result<ModelScopePublication> {
        self.publish_with_progress(snapshot, &UploadProgress::default())
            .await
    }

    pub async fn publish_with_progress<'a>(
        &self,
        snapshot: impl Into<Publication<'a>>,
        progress: &UploadProgress,
    ) -> Result<ModelScopePublication> {
        let snapshot = snapshot.into();
        let (snapshot_id, sequence) = snapshot.identity();
        progress.emit(UploadEvent::Preparing);
        validate_repo_id(&self.repository_id)?;
        validate_prefix(&self.prefix)?;
        let client = build_client(Some(&self.token), self.proxy.as_deref())?;
        let branch = format!("refs/heads/{}", self.branch);
        let parent =
            resolve_revision(&client, &self.endpoint, &self.repository_id, &branch).await?;
        let existing = list_paths(&client, &self.endpoint, &self.repository_id, &parent).await?;

        let head_path = format!("{}/HEAD", self.prefix);
        let previous = if existing.contains(&head_path) {
            let bytes = download(
                &client,
                &self.endpoint,
                &self.repository_id,
                &head_path,
                &parent,
            )
            .await?;
            let remote = snapshot.decode_head(&bytes).context(RegistrySnafu)?;
            let key = snapshot_key(&remote.snapshot);
            verify_file(
                &client,
                &self.endpoint,
                &self.repository_id,
                &parent,
                &format!("{}/{key}", self.prefix),
                &remote.snapshot,
            )
            .await?;
            Some(remote)
        } else {
            None
        };
        let (head_bytes, keys) = snapshot
            .files_since(&self.source_root, previous.as_ref())
            .await
            .context(WriterSnafu)?;

        let mut pending = Vec::new();
        let mut reused = Vec::new();
        for (key, expected) in &keys {
            let file = publication_file(&self.source_root, &self.prefix, key, expected)?;
            if existing.contains(&file.remote_path) {
                reused.push(file);
            } else {
                pending.push(file);
            }
        }
        if !reused.is_empty() {
            progress.emit(UploadEvent::Verifying);
            verify_files(
                &client,
                &self.endpoint,
                &self.repository_id,
                &parent,
                &reused,
            )
            .await?;
        }
        let mut last_commit = None;
        for batch in pending.chunks(COMMIT_BATCH_SIZE) {
            let operations: Vec<_> = stream::iter(batch.iter().map(prepare_operation))
                .buffered(4)
                .try_collect()
                .await?;
            upload_batch(
                &client,
                &self.endpoint,
                &self.repository_id,
                batch,
                &operations,
                progress,
            )
            .await?;
            progress.emit(UploadEvent::CommittingFiles);
            last_commit = Some(
                create_commit(
                    &client,
                    &self.endpoint,
                    &self.repository_id,
                    &self.branch,
                    operations,
                    &format!("Upload Artim snapshot {} immutable content", snapshot_id),
                )
                .await?,
            );
        }

        if let Some(commit) = last_commit.as_deref() {
            progress.emit(UploadEvent::Verifying);
            verify_files(
                &client,
                &self.endpoint,
                &self.repository_id,
                commit,
                &pending,
            )
            .await?;
        }

        let commit_id = if keys.is_empty() {
            parent
        } else {
            progress.emit(UploadEvent::PublishingHead);
            let head_operation = inline_operation(&head_path, &head_bytes);
            let commit_id = create_commit(
                &client,
                &self.endpoint,
                &self.repository_id,
                &self.branch,
                vec![head_operation],
                &format!(
                    "Publish Artim snapshot {} (sequence {})",
                    snapshot_id, sequence
                ),
            )
            .await?;
            verify_file(
                &client,
                &self.endpoint,
                &self.repository_id,
                &commit_id,
                &head_path,
                &FileRef::new(&head_bytes),
            )
            .await?;
            commit_id
        };

        progress.emit(UploadEvent::Complete);
        Ok(ModelScopePublication {
            repository_id: self.repository_id.clone(),
            commit_id,
            branch: self.branch.clone(),
            snapshot_id: snapshot_id.to_owned(),
            sequence,
        })
    }
}

#[async_trait]
impl SnapshotPublisher for ModelScopePublisher {
    type Error = Error;

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            head_update: HeadUpdateCapability::SingleWriter,
            atomic_multi_file_commit: false,
            range_read: true,
            immutable_revision: true,
            external_blob_upload: true,
        }
    }

    async fn publish_snapshot(&self, snapshot: &Snapshot) -> Result<PublicationReceipt> {
        let publication = self.publish(snapshot).await?;
        Ok(PublicationReceipt {
            backend: "modelscope",
            repository: publication.repository_id,
            revision: publication.commit_id,
            snapshot_id: publication.snapshot_id,
            sequence: publication.sequence,
        })
    }
}

impl ModelScopeCheckout {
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
            endpoint: DEFAULT_ENDPOINT.into(),
            proxy: None,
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

    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = endpoint.into().trim_end_matches('/').to_owned();
        self
    }

    pub fn proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }

    pub async fn open_store(&self) -> Result<ModelScopeReadStore> {
        validate_repo_id(&self.repository_id)?;
        validate_prefix(&self.prefix)?;
        let client = build_client(self.token.as_deref(), self.proxy.as_deref())?;
        let commit_id =
            resolve_revision(&client, &self.endpoint, &self.repository_id, &self.revision).await?;
        Ok(ModelScopeReadStore {
            client,
            endpoint: self.endpoint.clone(),
            repository_id: self.repository_id.clone(),
            cache: LocalStore::new(
                self.destination
                    .join(".artim-modelscope-objects")
                    .join(&commit_id),
            ),
            commit_id,
            prefix: self.prefix.clone(),
        })
    }

    pub async fn reader(&self) -> Result<SnapshotReader> {
        SnapshotReader::open_store(Arc::new(self.open_store().await?))
            .await
            .context(RegistrySnafu)
    }
}

impl ModelScopeReadStore {
    pub fn commit_id(&self) -> &str {
        &self.commit_id
    }

    pub fn file_url(&self, key: &str) -> String {
        let mut url = reqwest::Url::parse(&format!(
            "{}/api/v1/models/{}/repo",
            self.endpoint, self.repository_id
        ))
        .expect("ModelScope repository endpoint is valid");
        url.query_pairs_mut()
            .append_pair("Revision", &self.commit_id)
            .append_pair("FilePath", &format!("{}/{key}", self.prefix));
        url.into()
    }

    async fn remote_get(&self, key: &str) -> std::result::Result<Vec<u8>, StoreError> {
        let path = format!("{}/{}", self.prefix, key);
        download(
            &self.client,
            &self.endpoint,
            &self.repository_id,
            &path,
            &self.commit_id,
        )
        .await
        .map_err(|source| StoreError::Remote {
            source: Box::new(source),
            operation: "reading ModelScope file",
            key: key.to_owned(),
        })
    }
}

#[async_trait]
impl ReadStore for ModelScopeReadStore {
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
        let response = download_response(
            &self.client,
            &self.endpoint,
            &self.repository_id,
            &format!("{}/{}", self.prefix, key),
            &self.commit_id,
        )
        .await
        .map_err(|source| StoreError::Remote {
            source: Box::new(source),
            operation: "streaming ModelScope file",
            key: key.into(),
        })?;
        let stream = response.bytes_stream().map_err(io::Error::other);
        Ok(Box::new(StreamReader::new(Box::pin(stream))))
    }

    async fn exists(&self, key: &str) -> std::result::Result<bool, StoreError> {
        if self.cache.exists(key).await? {
            return Ok(true);
        }
        self.get(key).await.map(|_| true)
    }
}

fn build_client(token: Option<&str>, proxy: Option<&str>) -> Result<Client> {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static(concat!("artim/", env!("CARGO_PKG_VERSION"))),
    );
    if let Some(token) = token {
        let mut bearer =
            HeaderValue::from_str(&format!("Bearer {token}")).context(InvalidTokenSnafu)?;
        bearer.set_sensitive(true);
        headers.insert(AUTHORIZATION, bearer);
        let mut cookie =
            HeaderValue::from_str(&format!("m_session_id={token}")).context(InvalidTokenSnafu)?;
        cookie.set_sensitive(true);
        headers.insert(COOKIE, cookie);
    }
    let mut builder = Client::builder().default_headers(headers);
    if let Some(proxy) = proxy {
        builder = builder.proxy(reqwest::Proxy::all(proxy).context(HttpClientSnafu)?);
    }
    builder.build().context(HttpClientSnafu)
}

async fn list_paths(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    revision: &str,
) -> Result<HashSet<String>> {
    Ok(list_entries(client, endpoint, repository_id, revision)
        .await?
        .iter()
        .filter_map(|entry| {
            entry
                .get("Path")
                .or_else(|| entry.get("path"))
                .or_else(|| entry.get("Name"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect())
}

async fn list_entries(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    revision: &str,
) -> Result<Vec<Value>> {
    let url = format!("{endpoint}/api/v1/models/{repository_id}/repo/files");
    let response = client
        .get(url)
        .query(&[("Revision", revision), ("Recursive", "true")])
        .send()
        .await
        .context(HttpSnafu {
            operation: "listing repository files",
        })?;
    let value = response_json(response, "listing repository files").await?;
    let data = unwrap_data(&value);
    let entries = data
        .as_array()
        .or_else(|| data.get("Files").and_then(Value::as_array))
        .or_else(|| data.get("files").and_then(Value::as_array))
        .context(InvalidResponseSnafu {
            operation: "listing repository files",
        })?;
    Ok(entries.clone())
}

#[derive(Serialize)]
struct CommitAction<'a> {
    action: &'static str,
    path: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    size: u64,
    sha256: String,
    content: String,
    encoding: &'static str,
}

#[derive(Serialize)]
struct CommitRequest<'a> {
    commit_message: &'a str,
    actions: Vec<CommitAction<'a>>,
}

#[derive(Serialize)]
struct LfsBatchRequest<'a> {
    operation: &'static str,
    objects: Vec<LfsObject<'a>>,
}

#[derive(Serialize)]
struct LfsObject<'a> {
    oid: &'a str,
    size: u64,
}

async fn prepare_operation(file: &PublicationFile) -> Result<CommitAction<'_>> {
    let path = &file.remote_path;
    let size = file.expected.size;
    if is_lfs(path, size) {
        let reference = hash_file(&file.local_path, Algorithm::Sha256).await?;
        let oid = reference.digest.to_string();
        Ok(CommitAction {
            action: "create",
            path,
            kind: "lfs",
            size: reference.size,
            sha256: oid,
            content: String::new(),
            encoding: "",
        })
    } else {
        let bytes = tokio::fs::read(&file.local_path).await.context(IoSnafu {
            operation: "reading small inline publication file",
            path: &file.local_path,
        })?;
        Ok(inline_operation(path, &bytes))
    }
}

fn inline_operation<'a>(path: &'a str, bytes: &[u8]) -> CommitAction<'a> {
    CommitAction {
        action: "create",
        path,
        kind: "normal",
        size: bytes.len() as u64,
        sha256: String::new(),
        content: BASE64.encode(bytes),
        encoding: "base64",
    }
}

fn is_lfs(path: &str, size: u64) -> bool {
    size >= LFS_THRESHOLD || path.contains("/blobs/")
}

async fn upload_batch(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    files: &[PublicationFile],
    actions: &[CommitAction<'_>],
    progress: &UploadProgress,
) -> Result<()> {
    let mut seen = HashSet::new();
    let pending: Vec<_> = files
        .iter()
        .zip(actions)
        .filter(|(_, a)| a.kind == "lfs" && seen.insert(&a.sha256))
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    let objects = pending
        .iter()
        .map(|(_, action)| LfsObject {
            oid: &action.sha256,
            size: action.size,
        })
        .collect();
    let url = format!("{endpoint}/api/v1/repos/models/{repository_id}/info/lfs/objects/batch");
    let response = client
        .post(url)
        .json(&LfsBatchRequest {
            operation: "upload",
            objects,
        })
        .send()
        .await
        .context(HttpSnafu {
            operation: "validating ModelScope LFS blob",
        })?;
    let value = response_json(response, "validating ModelScope LFS blob").await?;
    let objects = unwrap_data(&value)
        .get("objects")
        .and_then(Value::as_array)
        .context(InvalidResponseSnafu {
            operation: "validating ModelScope LFS blob",
        })?;
    // ModelScope omits objects already present in LFS. Verify every
    // resolved path against its snapshot reference before committing HEAD.
    stream::iter(pending.into_iter().map(Ok))
        .try_for_each_concurrent(4, |(file, action)| async move {
            let oid = action.sha256.as_str();
            let size = action.size;
            let Some(object) = objects
                .iter()
                .find(|obj| obj.get("oid").and_then(Value::as_str) == Some(oid))
            else {
                return Ok(());
            };
            if let Some(error) = object.get("error").filter(|error| !error.is_null()) {
                return RejectedLfsObjectSnafu {
                    oid,
                    reason: error.to_string(),
                }
                .fail();
            }
            let upload_url = object
                .pointer("/actions/upload/href")
                .and_then(Value::as_str);
            if let Some(upload_url) = upload_url {
                let input = tokio::fs::File::open(&file.local_path)
                    .await
                    .context(IoSnafu {
                        operation: "opening ModelScope LFS upload source",
                        path: &file.local_path,
                    })?;
                let path = file.remote_path.clone();
                let progress = progress.clone();
                let mut completed = 0;
                progress.emit(UploadEvent::Bytes {
                    path: Some(&path),
                    completed,
                    total: size,
                });
                let stream = ReaderStream::with_capacity(input, 256 * 1024).map_ok(move |chunk| {
                    completed += chunk.len() as u64;
                    progress.emit(UploadEvent::Bytes {
                        path: Some(&path),
                        completed,
                        total: size,
                    });
                    chunk
                });
                let response = client
                    .put(upload_url)
                    .header(reqwest::header::CONTENT_LENGTH, size)
                    .body(reqwest::Body::wrap_stream(stream))
                    .send()
                    .await
                    .context(HttpSnafu {
                        operation: "uploading ModelScope LFS blob",
                    })?;
                ensure_success(response, "uploading ModelScope LFS blob").await?;
            }
            Ok(())
        })
        .await
}

async fn create_commit(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    branch: &str,
    operations: Vec<CommitAction<'_>>,
    message: &str,
) -> Result<String> {
    let url = format!("{endpoint}/api/v1/repos/models/{repository_id}/commit/{branch}");
    let response = client
        .post(url)
        .json(&CommitRequest {
            commit_message: message,
            actions: operations,
        })
        .send()
        .await
        .context(HttpSnafu {
            operation: "creating ModelScope commit",
        })?;
    let value = response_json(response, "creating ModelScope commit").await?;
    let data = unwrap_data(&value);
    data.get("commit_id")
        .or_else(|| data.get("commitId"))
        .or_else(|| data.get("CommitId"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .context(MissingCommitIdSnafu)
}

async fn response_json(response: reqwest::Response, operation: &'static str) -> Result<Value> {
    let status = response.status();
    let bytes = response.bytes().await.context(HttpSnafu { operation })?;
    ensure!(
        status.is_success(),
        ApiSnafu {
            operation,
            status,
            body: String::from_utf8_lossy(&bytes),
        }
    );
    let value: Value =
        serde_json::from_slice(&bytes).map_err(|_| Error::InvalidResponse { operation })?;
    ensure!(
        value
            .get("Success")
            .or_else(|| value.get("success"))
            .and_then(Value::as_bool)
            != Some(false),
        ApiSnafu {
            operation,
            status,
            body: String::from_utf8_lossy(&bytes),
        }
    );
    Ok(value)
}

async fn ensure_success(response: reqwest::Response, operation: &'static str) -> Result<()> {
    let status = response.status();
    if status.is_success() {
        return Ok(());
    }
    let body = response.text().await.context(HttpSnafu { operation })?;
    ApiSnafu {
        operation,
        status,
        body,
    }
    .fail()
}

fn unwrap_data(value: &Value) -> &Value {
    value
        .get("Data")
        .or_else(|| value.get("data"))
        .unwrap_or(value)
}

async fn download(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    path: &str,
    revision: &str,
) -> Result<Vec<u8>> {
    let response = download_response(client, endpoint, repository_id, path, revision).await?;
    Ok(response
        .bytes()
        .await
        .context(HttpSnafu {
            operation: "reading ModelScope file body",
        })?
        .to_vec())
}

async fn download_response(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    path: &str,
    revision: &str,
) -> Result<reqwest::Response> {
    let url = format!("{endpoint}/api/v1/models/{repository_id}/repo");
    let request = client
        .get(url)
        .query(&[("Revision", revision), ("FilePath", path)]);
    let response = request.send().await.context(HttpSnafu {
        operation: "downloading ModelScope file",
    })?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.context(HttpSnafu {
            operation: "reading ModelScope download error",
        })?;
        return ApiSnafu {
            operation: "downloading ModelScope file",
            status,
            body,
        }
        .fail();
    }
    Ok(response)
}

async fn resolve_revision(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    revision: &str,
) -> Result<String> {
    if is_commit_id(revision) {
        return Ok(revision.to_owned());
    }
    ensure!(
        !revision.trim().is_empty(),
        MissingRevisionSnafu { revision }
    );

    const OPERATION: &str = "resolving repository revision";
    let url = format!("{endpoint}/api/v1/models/{repository_id}/commits");
    // This API uses Ref. Revision is the key for file requests and is ignored here.
    let response = client
        .get(url)
        .query(&[("Ref", revision), ("PageNumber", "1"), ("PageSize", "1")])
        .send()
        .await
        .context(HttpSnafu {
            operation: OPERATION,
        })?;
    let value = response_json(response, OPERATION).await?;
    let data = unwrap_data(&value);
    let commits = data.get("Commit").context(InvalidResponseSnafu {
        operation: OPERATION,
    })?;
    ensure!(!commits.is_null(), MissingRevisionSnafu { revision });
    let first = commits
        .as_array()
        .context(InvalidResponseSnafu {
            operation: OPERATION,
        })?
        .first()
        .context(MissingRevisionSnafu { revision })?;
    first
        .get("Id")
        .and_then(Value::as_str)
        .filter(|id| is_commit_id(id))
        .map(str::to_owned)
        .context(InvalidResponseSnafu {
            operation: OPERATION,
        })
}

fn is_commit_id(revision: &str) -> bool {
    revision.len() == 40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[derive(Clone, Debug)]
struct PublicationFile {
    expected: FileRef,
    local_path: PathBuf,
    remote_path: String,
}

fn publication_file(
    source_root: &Path,
    prefix: &str,
    key: &str,
    expected: &FileRef,
) -> Result<PublicationFile> {
    let local_path = source_root.join(key);
    ensure!(local_path.is_file(), MissingHeadSnafu { path: local_path });
    Ok(PublicationFile {
        expected: expected.clone(),
        local_path,
        remote_path: format!("{prefix}/{}", slash_path(Path::new(key))?),
    })
}

fn validate_repo_id(repo_id: &str) -> Result<()> {
    let (owner, name) = repo_id
        .split_once('/')
        .context(InvalidRepoIdSnafu { repo_id })?;
    ensure!(
        !owner.is_empty() && !name.is_empty() && !name.contains('/'),
        InvalidRepoIdSnafu { repo_id }
    );
    Ok(())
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

fn slash_path(path: &Path) -> Result<String> {
    let mut parts = Vec::new();
    for component in path.components() {
        let Component::Normal(part) = component else {
            return NonUtf8PathSnafu { path }.fail();
        };
        parts.push(part.to_str().context(NonUtf8PathSnafu { path })?);
    }
    Ok(parts.join("/"))
}

async fn hash_file(path: &Path, algorithm: Algorithm) -> Result<FileRef> {
    let mut file = tokio::fs::File::open(path).await.context(IoSnafu {
        operation: "opening local file for hashing",
        path,
    })?;
    hash_reader(&mut file, algorithm).await.context(IoSnafu {
        operation: "hashing local file",
        path,
    })
}

async fn verify_files(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    commit: &str,
    files: &[PublicationFile],
) -> Result<()> {
    stream::iter(files.iter().map(Ok))
        .try_for_each_concurrent(4, |file| {
            verify_file(
                client,
                endpoint,
                repository_id,
                commit,
                &file.remote_path,
                &file.expected,
            )
        })
        .await
}

async fn verify_file(
    client: &Client,
    endpoint: &str,
    repository_id: &str,
    commit: &str,
    path: &str,
    expected: &FileRef,
) -> Result<()> {
    let stream = download_response(client, endpoint, repository_id, path, commit)
        .await?
        .bytes_stream()
        .map_err(io::Error::other);
    let actual = hash_reader(
        &mut StreamReader::new(Box::pin(stream)).take(expected.size.saturating_add(1)),
        expected.digest.algorithm(),
    )
    .await
    .context(IoSnafu {
        operation: "hashing published ModelScope file",
        path: Path::new(path),
    })?;
    ensure!(&actual == expected, VerificationSnafu { path, commit });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn publication_requests_match_the_modelscope_wire_format() {
        let commit = CommitRequest {
            commit_message: "publish",
            actions: vec![inline_operation("HEAD", b"{}")],
        };
        assert_eq!(
            serde_json::to_value(commit).unwrap(),
            json!({
                "commit_message": "publish",
                "actions": [{"action": "create", "path": "HEAD", "type": "normal", "size": 2,
                    "sha256": "", "content": "e30=", "encoding": "base64"}]
            })
        );

        let batch = LfsBatchRequest {
            operation: "upload",
            objects: vec![LfsObject {
                oid: "digest",
                size: 42,
            }],
        };
        assert_eq!(
            serde_json::to_value(batch).unwrap(),
            json!({"operation": "upload", "objects": [{"oid": "digest", "size": 42}]})
        );
    }

    #[tokio::test]
    async fn commits_api_resolves_named_refs_and_rejects_missing_refs() {
        use std::{
            io::{BufRead, BufReader, Write},
            net::TcpListener,
        };

        const SHA: &str = "1234567890abcdef1234567890abcdef12345678";
        const OPERATION: &str = "resolving repository revision";
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            for (name, commits) in [
                ("refs%2Fheads%2Fdev", json!([{"Id": SHA}])),
                ("v1.0.0", json!([{"Id": SHA}])),
                ("missing", Value::Null),
                ("malformed", json!([{"Id": "master"}])),
            ] {
                let (mut connection, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(&mut connection);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(
                    line.trim_end(),
                    format!(
                        "GET /api/v1/models/owner/model/commits?Ref={name}&PageNumber=1&PageSize=1 HTTP/1.1"
                    )
                );
                loop {
                    line.clear();
                    if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                        break;
                    }
                }
                let body = json!({"Success": true, "Data": {"Commit": commits}}).to_string();
                write!(
                    connection,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });

        let client = Client::builder().no_proxy().build().unwrap();
        for revision in ["refs/heads/dev", "v1.0.0"] {
            assert_eq!(
                resolve_revision(&client, &endpoint, "owner/model", revision)
                    .await
                    .unwrap(),
                SHA
            );
        }
        assert!(matches!(
            resolve_revision(&client, &endpoint, "owner/model", "missing").await,
            Err(Error::MissingRevision { revision }) if revision == "missing"
        ));
        assert!(matches!(
            resolve_revision(&client, &endpoint, "owner/model", "malformed").await,
            Err(Error::InvalidResponse {
                operation: OPERATION
            })
        ));
        server.join().unwrap();
        assert_eq!(
            resolve_revision(&client, &endpoint, "owner/model", SHA)
                .await
                .unwrap(),
            SHA
        );
    }

    #[test]
    fn validates_repository_ids_and_prefixes() {
        assert!(validate_repo_id("owner/model").is_ok());
        for invalid in ["model", "/model", "owner/", "owner/model/extra"] {
            assert!(validate_repo_id(invalid).is_err(), "accepted {invalid:?}");
        }
        assert!(validate_prefix("artim/snapshots").is_ok());
        for invalid in ["", "/artim", "../artim", "artim/../other"] {
            assert!(validate_prefix(invalid).is_err(), "accepted {invalid:?}");
        }
    }

    #[test]
    fn lfs_threshold_is_deterministic() {
        assert!(!is_lfs("small.jsonl", LFS_THRESHOLD - 1));
        assert!(is_lfs("large.jsonl", LFS_THRESHOLD));
        assert!(is_lfs("large.jsonl", LFS_THRESHOLD + 1));
    }
}
