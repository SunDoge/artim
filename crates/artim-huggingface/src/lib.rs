use artim_core::Algorithm;
use artim_sync::{
    FileDelta, UploadEvent, UploadProgress,
    protocol::{FileRef, Head, snapshot_key},
    store::{ByteReader, Error as StoreError, LocalStore, ObjectStore, ReadStore, hash_reader},
};
use async_trait::async_trait;
use futures_util::{TryStreamExt, stream};
use hf_hub::{
    HFClient,
    repository::{AddSource, CommitOperation},
};
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};

use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::HashSet,
    io,
    path::{Component, Path, PathBuf},
};
use tokio::io::AsyncReadExt;
use tokio_util::io::StreamReader;

const DEFAULT_BRANCH: &str = "main";
const DEFAULT_PREFIX: &str = "artim-files";
#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Hugging Face operation {operation} failed: {source}"))]
    Hub {
        source: hf_hub::HFError,
        operation: &'static str,
    },
    #[snafu(display("failed to build Hugging Face HTTP client"))]
    Http { source: reqwest::Error },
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
    #[snafu(display("invalid remote snapshot or HEAD: {source}"))]
    Protocol { source: artim_sync::protocol::Error },
    #[snafu(display("preparing file publication failed: {source}"))]
    Transfer { source: artim_sync::Error },
    #[snafu(display("Hugging Face branch changed: expected {expected}, found {actual}"))]
    PublishConflict { expected: String, actual: String },
    #[snafu(display("published file {path:?} differs from the source bytes at commit {commit}"))]
    Verification { path: String, commit: String },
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
        snapshot: &FileDelta,
        expected_parent: Option<&str>,
    ) -> Result<HuggingFacePublication> {
        self.publish_with_progress(snapshot, expected_parent, &UploadProgress::default())
            .await
    }

    pub async fn publish_with_progress(
        &self,
        snapshot: &FileDelta,
        expected_parent: Option<&str>,
        progress: &UploadProgress,
    ) -> Result<HuggingFacePublication> {
        let snapshot_id = snapshot.head().snapshot_id.as_str();
        let sequence = snapshot.head().sequence;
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
            let remote = Head::decode(&bytes).context(ProtocolSnafu)?;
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
                return Err(artim_sync::protocol::Error::DigestMismatch { key })
                    .context(ProtocolSnafu);
            }
            Some(remote)
        } else {
            None
        };
        let (head_bytes, keys) = snapshot
            .files_since(&self.source_root, previous.as_ref())
            .await
            .context(TransferSnafu)?;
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
}
