use crate::Snapshot;
use crate::publication::{
    BackendCapabilities, HeadUpdateCapability, PublicationReceipt, SnapshotPublisher,
};
use async_trait::async_trait;
use git2::{
    Cred, CredentialType, FetchOptions, IndexAddOption, ObjectType, Oid, PushOptions,
    RemoteCallbacks, Repository, ResetType, Signature,
};
use sha2::{Digest as _, Sha256};
use snafu::{OptionExt, ResultExt, Snafu};
use std::{
    fs,
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
};

const DEFAULT_BRANCH: &str = "main";
const DEFAULT_PREFIX: &str = "refnix";
const REMOTE_NAME: &str = "origin";

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Git operation {operation} failed"))]
    Git {
        source: git2::Error,
        operation: &'static str,
    },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
    #[snafu(display("Git/LFS publisher task failed"))]
    Task { source: tokio::task::JoinError },
    #[snafu(display("invalid repository path prefix {prefix:?}"))]
    InvalidPrefix { prefix: String },
    #[snafu(display("could not verify the registry publication: {source}"))]
    Registry { source: crate::registry::Error },
    #[snafu(display("git-lfs is not installed or could not be executed"))]
    LfsUnavailable { source: std::io::Error },
    #[snafu(display("git-lfs input pipe is unavailable"))]
    MissingLfsInput,
    #[snafu(display("git-lfs {operation} failed with status {status}: {message}"))]
    LfsTransfer {
        operation: &'static str,
        status: String,
        message: String,
    },
    #[snafu(display("git-lfs repository setup failed with status {status}: {message}"))]
    LfsSetup { status: String, message: String },
    #[snafu(display("remote branch changed: expected {expected}, found {actual}"))]
    PublishConflict { expected: String, actual: String },
    #[snafu(display("remote rejected {reference}: {message}"))]
    PushRejected { reference: String, message: String },
    #[snafu(display("LFS object {oid} has different content in the local cache"))]
    LfsObjectConflict { oid: String },
    #[snafu(display("invalid LFS object cache path {}", path.display()))]
    InvalidLfsObjectPath { path: PathBuf },
    #[snafu(display("remote branch {branch:?} does not exist"))]
    MissingRemoteBranch { branch: String },
    #[snafu(display("push result state is unavailable"))]
    PushState,
    #[snafu(display("path is not valid UTF-8: {}", path.display()))]
    NonUtf8Path { path: PathBuf },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GitLfsPublication {
    pub commit_oid: String,
    pub branch: String,
    pub snapshot_id: String,
    pub sequence: u64,
}

#[derive(Clone, Debug)]
pub struct GitLfsPublisher {
    source_root: PathBuf,
    checkout: PathBuf,
    remote_url: String,
    branch: String,
    prefix: String,
}

#[derive(Clone, Debug)]
pub struct GitLfsCheckout {
    checkout: PathBuf,
    remote_url: String,
    branch: String,
    prefix: String,
}

impl GitLfsCheckout {
    pub fn new(checkout: impl Into<PathBuf>, remote_url: impl Into<String>) -> Self {
        Self {
            checkout: checkout.into(),
            remote_url: remote_url.into(),
            branch: DEFAULT_BRANCH.into(),
            prefix: DEFAULT_PREFIX.into(),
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

    pub async fn sync(&self) -> Result<PathBuf> {
        let checkout = self.clone();
        tokio::task::spawn_blocking(move || checkout.sync_blocking())
            .await
            .context(TaskSnafu)?
    }

    fn sync_blocking(&self) -> Result<PathBuf> {
        validate_prefix(&self.prefix)?;
        fs::create_dir_all(&self.checkout).context(IoSnafu {
            operation: "creating Git reader checkout",
            path: &self.checkout,
        })?;
        let repository = open_or_init_repository(&self.checkout, &self.remote_url)?;
        configure_lfs(&self.checkout, false)?;
        let remote_parent =
            fetch_remote_parent(&repository, &self.branch)?.context(MissingRemoteBranchSnafu {
                branch: &self.branch,
            })?;
        checkout_remote_parent(&repository, &self.branch, Some(remote_parent))?;
        pull_lfs_objects(&self.checkout, &self.branch)?;
        Ok(self.checkout.join(&self.prefix))
    }
}

impl GitLfsPublisher {
    pub fn new(
        source_root: impl Into<PathBuf>,
        checkout: impl Into<PathBuf>,
        remote_url: impl Into<String>,
    ) -> Self {
        Self {
            source_root: source_root.into(),
            checkout: checkout.into(),
            remote_url: remote_url.into(),
            branch: DEFAULT_BRANCH.into(),
            prefix: DEFAULT_PREFIX.into(),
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

    pub async fn publish(
        &self,
        snapshot: &Snapshot,
        expected_parent: Option<&str>,
    ) -> Result<GitLfsPublication> {
        let (head, keys) = crate::RegistryWriter::open_local(&self.source_root)
            .publication_files(snapshot)
            .await
            .context(RegistrySnafu)?;
        let publisher = self.clone();
        let snapshot = snapshot.clone();
        let expected_parent = expected_parent.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            publisher.publish_blocking(&snapshot, expected_parent.as_deref(), &head, &keys)
        })
        .await
        .context(TaskSnafu)?
    }

    fn publish_blocking(
        &self,
        snapshot: &Snapshot,
        expected_parent: Option<&str>,
        head: &[u8],
        keys: &[String],
    ) -> Result<GitLfsPublication> {
        validate_prefix(&self.prefix)?;
        fs::create_dir_all(&self.checkout).context(IoSnafu {
            operation: "creating Git checkout",
            path: &self.checkout,
        })?;
        let repository = open_or_init_repository(&self.checkout, &self.remote_url)?;
        configure_lfs(&self.checkout, true)?;
        let remote_parent = fetch_remote_parent(&repository, &self.branch)?;
        if let Some(expected) = expected_parent {
            let actual = remote_parent.map_or_else(String::new, |oid| oid.to_string());
            if expected != actual {
                return PublishConflictSnafu { expected, actual }.fail();
            }
        }
        checkout_remote_parent(&repository, &self.branch, remote_parent)?;
        let lfs_oids = project_registry(
            &repository,
            &self.source_root,
            &self.checkout,
            &self.prefix,
            head,
            keys,
        )?;
        let commit_oid = commit_projection(
            &repository,
            &self.branch,
            remote_parent,
            snapshot,
            &self.prefix,
        )?;

        upload_lfs_objects(&self.checkout, &lfs_oids)?;
        push_branch(&repository, &self.branch)?;
        verify_remote_commit(&repository, &self.branch, commit_oid)?;

        Ok(GitLfsPublication {
            commit_oid: commit_oid.to_string(),
            branch: self.branch.clone(),
            snapshot_id: snapshot.snapshot_id.clone(),
            sequence: snapshot.sequence,
        })
    }
}

#[async_trait]
impl SnapshotPublisher for GitLfsPublisher {
    type Error = Error;

    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            head_update: HeadUpdateCapability::ConditionalUpdate,
            atomic_multi_file_commit: true,
            range_read: false,
            immutable_revision: true,
            external_blob_upload: true,
        }
    }

    async fn publish_snapshot(&self, snapshot: &Snapshot) -> Result<PublicationReceipt> {
        let publication = self.publish(snapshot, None).await?;
        Ok(PublicationReceipt {
            backend: "git-lfs",
            repository: self.remote_url.clone(),
            revision: publication.commit_oid,
            snapshot_id: publication.snapshot_id,
            sequence: publication.sequence,
        })
    }
}

fn configure_lfs(checkout: &Path, skip_smudge: bool) -> Result<()> {
    let mut command = Command::new("git-lfs");
    command.args(["install", "--local"]);
    if skip_smudge {
        command.arg("--skip-smudge");
    }
    let output = command
        .current_dir(checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .context(LfsUnavailableSnafu)?;
    if !output.status.success() {
        return LfsSetupSnafu {
            status: output.status.to_string(),
            message: String::from_utf8_lossy(&output.stderr).trim(),
        }
        .fail();
    }
    Ok(())
}

fn validate_prefix(prefix: &str) -> Result<()> {
    let path = Path::new(prefix);
    if prefix.is_empty()
        || path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return InvalidPrefixSnafu { prefix }.fail();
    }
    Ok(())
}

fn open_or_init_repository(checkout: &Path, remote_url: &str) -> Result<Repository> {
    let repository = match Repository::open(checkout) {
        Ok(repository) => repository,
        Err(_) => Repository::init(checkout).context(GitSnafu {
            operation: "initializing local publication repository",
        })?,
    };
    match repository.find_remote(REMOTE_NAME) {
        Ok(remote) => {
            if remote.url().ok() != Some(remote_url) {
                repository
                    .remote_set_url(REMOTE_NAME, remote_url)
                    .context(GitSnafu {
                        operation: "updating publication remote URL",
                    })?;
            }
        }
        Err(_) => {
            repository
                .remote(REMOTE_NAME, remote_url)
                .context(GitSnafu {
                    operation: "creating publication remote",
                })?;
        }
    }
    Ok(repository)
}

fn callbacks<'a>() -> RemoteCallbacks<'a> {
    let mut callbacks = RemoteCallbacks::new();
    callbacks.credentials(|url, username, allowed| {
        let config = git2::Config::open_default()?;
        if allowed.contains(CredentialType::USER_PASS_PLAINTEXT)
            && let Ok(credential) = Cred::credential_helper(&config, url, username)
        {
            return Ok(credential);
        }
        if allowed.contains(CredentialType::SSH_KEY)
            && let Some(username) = username
        {
            return Cred::ssh_key_from_agent(username);
        }
        if allowed.contains(CredentialType::USERNAME) {
            return Cred::username(username.unwrap_or("git"));
        }
        Cred::default()
    });
    callbacks
}

fn fetch_remote_parent(repository: &Repository, branch: &str) -> Result<Option<Oid>> {
    let mut remote = repository.find_remote(REMOTE_NAME).context(GitSnafu {
        operation: "opening publication remote",
    })?;
    let mut options = FetchOptions::new();
    options.remote_callbacks(callbacks());
    let refspec = format!("+refs/heads/{branch}:refs/remotes/{REMOTE_NAME}/{branch}");
    remote
        .fetch(&[&refspec], Some(&mut options), None)
        .context(GitSnafu {
            operation: "fetching publication branch",
        })?;
    let remote_ref = format!("refs/remotes/{REMOTE_NAME}/{branch}");
    Ok(repository
        .find_reference(&remote_ref)
        .ok()
        .and_then(|reference| reference.target()))
}

fn checkout_remote_parent(
    repository: &Repository,
    branch: &str,
    remote_parent: Option<Oid>,
) -> Result<()> {
    let local_ref = format!("refs/heads/{branch}");
    if let Some(parent) = remote_parent {
        repository
            .reference(&local_ref, parent, true, "artim: synchronize remote parent")
            .context(GitSnafu {
                operation: "synchronizing local publication branch",
            })?;
        repository.set_head(&local_ref).context(GitSnafu {
            operation: "selecting local publication branch",
        })?;
        let object = repository
            .find_object(parent, Some(ObjectType::Commit))
            .context(GitSnafu {
                operation: "finding remote parent commit",
            })?;
        repository
            .reset(&object, ResetType::Hard, None)
            .context(GitSnafu {
                operation: "resetting publication checkout",
            })?;
    } else {
        repository.set_head(&local_ref).context(GitSnafu {
            operation: "creating unborn publication branch",
        })?;
    }
    Ok(())
}

fn project_registry(
    repository: &Repository,
    source_root: &Path,
    checkout: &Path,
    prefix: &str,
    head: &[u8],
    keys: &[String],
) -> Result<Vec<String>> {
    let target_root = checkout.join(prefix);
    if target_root.exists() {
        fs::remove_dir_all(&target_root).context(IoSnafu {
            operation: "clearing previous registry projection",
            path: &target_root,
        })?;
    }
    fs::create_dir_all(&target_root).context(IoSnafu {
        operation: "creating registry projection",
        path: &target_root,
    })?;
    fs::write(
        target_root.join(".gitattributes"),
        b"blobs/** filter=lfs diff=lfs merge=lfs -text\ncatalogs/** -filter diff -text\n",
    )
    .context(IoSnafu {
        operation: "writing LFS attributes",
        path: target_root.join(".gitattributes"),
    })?;

    let head_path = target_root.join("HEAD");
    fs::write(&head_path, head).context(IoSnafu {
        operation: "writing projected HEAD",
        path: &head_path,
    })?;
    let mut lfs_oids = Vec::new();
    for key in keys {
        let source = source_root.join(key);
        let target = target_root.join(key);
        if key.starts_with("blobs/") {
            lfs_oids.extend(copy_lfs(repository, &source, &target)?);
        } else {
            copy_inline(source, target)?;
        }
    }
    lfs_oids.sort();
    lfs_oids.dedup();
    Ok(lfs_oids)
}

fn copy_inline(source: impl AsRef<Path>, target: impl AsRef<Path>) -> Result<()> {
    let source = source.as_ref();
    let target = target.as_ref();
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).context(IoSnafu {
            operation: "creating projected file parent",
            path: parent,
        })?;
    }
    fs::copy(source, target).context(IoSnafu {
        operation: "copying registry file",
        path: source,
    })?;
    Ok(())
}

fn copy_lfs(repository: &Repository, source: &Path, target: &Path) -> Result<Option<String>> {
    let (oid, size) = file_sha256(source)?;
    if size == 0 {
        copy_inline(source, target)?;
        return Ok(None);
    }
    let object = repository
        .path()
        .join("lfs/objects")
        .join(&oid[0..2])
        .join(&oid[2..4])
        .join(&oid);
    if object.exists() {
        let (existing_oid, existing_size) = file_sha256(&object)?;
        if existing_oid != oid || existing_size != size {
            return LfsObjectConflictSnafu { oid }.fail();
        }
    } else {
        let parent = object
            .parent()
            .context(InvalidLfsObjectPathSnafu { path: &object })?;
        fs::create_dir_all(parent).context(IoSnafu {
            operation: "creating LFS object directory",
            path: parent,
        })?;
        let temporary = object.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        fs::copy(source, &temporary).context(IoSnafu {
            operation: "copying LFS object",
            path: source,
        })?;
        fs::rename(&temporary, &object).context(IoSnafu {
            operation: "installing LFS object",
            path: &object,
        })?;
    }
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).context(IoSnafu {
            operation: "creating LFS pointer parent",
            path: parent,
        })?;
    }
    fs::write(
        target,
        format!("version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {size}\n"),
    )
    .context(IoSnafu {
        operation: "writing LFS pointer",
        path: target,
    })?;
    Ok(Some(oid))
}

fn file_sha256(path: &Path) -> Result<(String, u64)> {
    let mut file = fs::File::open(path).context(IoSnafu {
        operation: "opening file for digest",
        path,
    })?;
    let mut digest = Sha256::new();
    let mut size = 0_u64;
    let mut buffer = [0_u8; 128 * 1024];
    loop {
        let read = file.read(&mut buffer).context(IoSnafu {
            operation: "reading file for digest",
            path,
        })?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        size += read as u64;
    }
    Ok((hex::encode(digest.finalize()), size))
}

fn commit_projection(
    repository: &Repository,
    branch: &str,
    parent: Option<Oid>,
    snapshot: &Snapshot,
    prefix: &str,
) -> Result<Oid> {
    let mut index = repository.index().context(GitSnafu {
        operation: "opening publication index",
    })?;
    let pathspec = format!("{prefix}/**");
    index
        .remove_all([pathspec.as_str()].iter(), None)
        .context(GitSnafu {
            operation: "removing previous registry projection from index",
        })?;
    index
        .add_all([pathspec.as_str()].iter(), IndexAddOption::DEFAULT, None)
        .context(GitSnafu {
            operation: "adding registry projection to index",
        })?;
    index.write().context(GitSnafu {
        operation: "writing publication index",
    })?;
    let tree_oid = index.write_tree().context(GitSnafu {
        operation: "writing publication tree",
    })?;
    if let Some(parent_oid) = parent {
        let parent_commit = repository.find_commit(parent_oid).context(GitSnafu {
            operation: "opening parent publication commit",
        })?;
        if parent_commit.tree_id() == tree_oid {
            return Ok(parent_oid);
        }
    }
    let tree = repository.find_tree(tree_oid).context(GitSnafu {
        operation: "opening publication tree",
    })?;
    let signature = repository
        .signature()
        .or_else(|_| Signature::now("artim", "artim@localhost"))
        .context(GitSnafu {
            operation: "creating publication signature",
        })?;
    let message = format!(
        "Publish Artim snapshot {} (sequence {})",
        snapshot.snapshot_id, snapshot.sequence
    );
    let local_ref = format!("refs/heads/{branch}");
    let commit_oid = match parent {
        Some(parent_oid) => {
            let parent_commit = repository.find_commit(parent_oid).context(GitSnafu {
                operation: "opening parent publication commit",
            })?;
            repository
                .commit(
                    Some(&local_ref),
                    &signature,
                    &signature,
                    &message,
                    &tree,
                    &[&parent_commit],
                )
                .context(GitSnafu {
                    operation: "creating publication commit",
                })?
        }
        None => repository
            .commit(
                Some(&local_ref),
                &signature,
                &signature,
                &message,
                &tree,
                &[],
            )
            .context(GitSnafu {
                operation: "creating initial publication commit",
            })?,
    };
    repository.set_head(&local_ref).context(GitSnafu {
        operation: "selecting publication commit",
    })?;
    Ok(commit_oid)
}

fn upload_lfs_objects(checkout: &Path, oids: &[String]) -> Result<()> {
    if oids.is_empty() {
        return Ok(());
    }
    let mut child = Command::new("git-lfs")
        .args(["push", "--object-id", REMOTE_NAME, "--stdin"])
        .current_dir(checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context(LfsUnavailableSnafu)?;
    let mut stdin = child.stdin.take().context(MissingLfsInputSnafu)?;
    for oid in oids {
        writeln!(stdin, "{oid}").context(IoSnafu {
            operation: "sending object ID to git-lfs",
            path: checkout,
        })?;
    }
    drop(stdin);
    let output = child.wait_with_output().context(IoSnafu {
        operation: "waiting for git-lfs upload",
        path: checkout,
    })?;
    if !output.status.success() {
        return LfsTransferSnafu {
            operation: "upload",
            status: output.status.to_string(),
            message: String::from_utf8_lossy(&output.stderr).trim(),
        }
        .fail();
    }
    Ok(())
}

fn pull_lfs_objects(checkout: &Path, branch: &str) -> Result<()> {
    let output = Command::new("git-lfs")
        .args(["pull", REMOTE_NAME, branch])
        .current_dir(checkout)
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .context(LfsUnavailableSnafu)?;
    if !output.status.success() {
        return LfsTransferSnafu {
            operation: "download",
            status: output.status.to_string(),
            message: String::from_utf8_lossy(&output.stderr).trim(),
        }
        .fail();
    }
    Ok(())
}

fn push_branch(repository: &Repository, branch: &str) -> Result<()> {
    let rejections = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let captured = Arc::clone(&rejections);
    let mut callbacks = callbacks();
    callbacks.push_update_reference(move |reference, status| {
        if let Some(message) = status {
            let mut captured = captured
                .lock()
                .map_err(|_| git2::Error::from_str("push result lock is poisoned"))?;
            captured.push((reference.to_owned(), message.to_owned()));
        }
        Ok(())
    });
    let mut options = PushOptions::new();
    options.remote_callbacks(callbacks);
    let mut remote = repository.find_remote(REMOTE_NAME).context(GitSnafu {
        operation: "opening publication remote for push",
    })?;
    let refspec = format!("refs/heads/{branch}:refs/heads/{branch}");
    remote
        .push(&[&refspec], Some(&mut options))
        .context(GitSnafu {
            operation: "pushing publication branch",
        })?;
    let rejection = rejections.lock().map_err(|_| Error::PushState)?.pop();
    if let Some((reference, message)) = rejection {
        return PushRejectedSnafu { reference, message }.fail();
    }
    Ok(())
}

fn verify_remote_commit(repository: &Repository, branch: &str, expected: Oid) -> Result<()> {
    let actual =
        fetch_remote_parent(repository, branch)?.map_or_else(String::new, |oid| oid.to_string());
    if actual != expected.to_string() {
        return PublishConflictSnafu {
            expected: expected.to_string(),
            actual,
        }
        .fail();
    }
    Ok(())
}
