//! Local SQLite file management and incremental sync over file, HF, MS and S3 URLs.
pub use artim_core::{
    Artifact, DatabaseSchema, Error as RepositoryError, FileRecord, GcReport, Inventory, Member,
    Metadata, QueryResult, Repository, blake3, params, sha256,
};
use artim_huggingface::{HuggingFaceCheckout, HuggingFacePublisher};
use artim_modelscope::{ModelScopeCheckout, ModelScopePublisher};
pub use artim_sync::{Download, Report, UploadEvent, UploadProgress};
use artim_sync::{LocalStore, ReadStore, Sync};
use snafu::{ResultExt, Snafu};
use std::path::{Path, PathBuf};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Transfer { source: artim_sync::Error },
    #[snafu(transparent)]
    Local { source: artim_core::Error },
    #[snafu(display(
        "expected hf://owner/repo, ms://owner/repo, s3://bucket/prefix or file:///absolute/path"
    ))]
    Target,
    #[snafu(display("export task failed for {}: {source}", path.display()))]
    ExportTask {
        path: PathBuf,
        source: tokio::task::JoinError,
    },
    #[snafu(display("create temporary metadata cache: {source}"))]
    Temp { source: std::io::Error },
    #[cfg(feature = "s3")]
    #[snafu(display("S3 configuration failed: {source}"))]
    S3 { source: artim_s3::Error },
    #[snafu(display("Hugging Face operation failed: {source}"))]
    HuggingFace { source: artim_huggingface::Error },
    #[snafu(display("ModelScope operation failed: {source}"))]
    ModelScope { source: artim_modelscope::Error },

    #[snafu(display("set {key} for uploads"))]
    Token {
        key: &'static str,
        source: std::env::VarError,
    },
    #[snafu(display("branch, prefix and proxy require HF or MS"))]
    Options,
    #[snafu(display("HF cache requires an hf:// remote"))]
    Cache,
}

/// Remote file log. Credentials and custom endpoints come from the environment.
/// Creating a remote does not issue any requests.
#[derive(Clone)]
pub struct Remote {
    remote: String,
    branch: Option<String>,
    prefix: Option<String>,
    proxy: Option<String>,
    hf_cache: Option<PathBuf>,
}

impl Remote {
    /// Accepts hf://owner/repo, ms://owner/repo, s3://bucket/prefix or file:///absolute/path.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            remote: url.into(),
            branch: None,
            prefix: None,
            proxy: None,
            hf_cache: None,
        }
    }

    pub fn with_branch(mut self, branch: impl Into<String>) -> Self {
        self.branch = Some(branch.into());
        self
    }
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }
    pub fn with_proxy(mut self, proxy: impl Into<String>) -> Self {
        self.proxy = Some(proxy.into());
        self
    }
    pub fn with_hf_cache(mut self, path: impl Into<PathBuf>) -> Self {
        self.hf_cache = Some(path.into());
        self
    }
}

enum Backend<'a> {
    Hf(&'a str),
    Ms(&'a str),
    File(&'a Path),
    #[cfg(feature = "s3")]
    S3(artim_s3::S3Store),
}

impl Remote {
    fn backend(&self) -> Result<Backend<'_>> {
        let url = &self.remote;
        if let Some(repo) = url.strip_prefix("hf://") {
            return Ok(Backend::Hf(repo));
        }
        if self.hf_cache.is_some() {
            return CacheSnafu.fail();
        }
        if let Some(repo) = url.strip_prefix("ms://") {
            return Ok(Backend::Ms(repo));
        }
        if self.branch.is_some() || self.prefix.is_some() || self.proxy.is_some() {
            return OptionsSnafu.fail();
        }
        #[cfg(feature = "s3")]
        if url.starts_with("s3://") {
            return Ok(Backend::S3(
                artim_s3::S3Store::from_env(url).context(S3Snafu)?,
            ));
        }
        if let Some(dir) = url.strip_prefix("file://")
            && Path::new(dir).is_absolute()
        {
            return Ok(Backend::File(Path::new(dir)));
        }
        TargetSnafu.fail()
    }

    fn branch(&self) -> &str {
        self.branch
            .as_deref()
            .unwrap_or(if self.remote.starts_with("ms://") {
                "master"
            } else {
                "main"
            })
    }
    fn prefix(&self) -> &str {
        self.prefix.as_deref().unwrap_or("artim-files")
    }
    async fn session(&self, root: &Path, init: bool) -> Result<Sync> {
        let endpoint = if self.remote.starts_with("s3://") {
            std::env::var("AWS_ENDPOINT_URL_S3")
                .or_else(|_| std::env::var("AWS_ENDPOINT_URL"))
                .unwrap_or_default()
        } else if self.remote.starts_with("hf://") {
            std::env::var("HF_ENDPOINT").unwrap_or_default()
        } else if self.remote.starts_with("ms://") {
            std::env::var("ARTIM_MS_ENDPOINT").unwrap_or_default()
        } else {
            String::new()
        };
        let identity = format!(
            "{}\0{}\0{}\0{}",
            self.remote,
            self.branch(),
            self.prefix(),
            endpoint
        );
        let repo = if init {
            Repository::open_or_init(root)?
        } else {
            Repository::open(root)?
        };
        Ok(Sync::from_repository(repo, &identity).await?)
    }
    fn hf_reader(&self, dir: &Path, repo: &str) -> HuggingFaceCheckout {
        let mut reader = HuggingFaceCheckout::new(dir, repo, std::env::var("HF_TOKEN").ok())
            .prefix(self.prefix())
            .revision(self.branch());
        if let Some(proxy) = self.proxy.as_ref() {
            reader = reader.proxy(proxy);
        }
        if let Some(path) = &self.hf_cache {
            reader = reader.cache_dir(path);
        }
        reader
    }
    fn ms_reader(&self, dir: &Path, repo: &str) -> ModelScopeCheckout {
        let mut reader =
            ModelScopeCheckout::new(dir, repo, std::env::var("MODELSCOPE_API_TOKEN").ok())
                .prefix(self.prefix())
                .revision(format!("refs/heads/{}", self.branch()));
        if let Ok(endpoint) = std::env::var("ARTIM_MS_ENDPOINT") {
            reader = reader.endpoint(endpoint);
        }
        if let Some(proxy) = &self.proxy {
            reader = reader.proxy(proxy);
        }
        reader
    }
}

fn token(key: &'static str) -> Result<String> {
    std::env::var(key).context(TokenSnafu { key })
}

impl Remote {
    /// Publish pending changes and confirm the remote snapshot locally.
    pub async fn push(&self, root: impl AsRef<Path>) -> Result<Report> {
        self.push_with_progress(root, &UploadProgress::default())
            .await
    }
    pub async fn push_with_progress(
        &self,
        root: impl AsRef<Path>,
        progress: &UploadProgress,
    ) -> Result<Report> {
        let root = root.as_ref();
        let backend = self.backend()?;
        let plan = self.session(root, false).await?.prepare().await?;
        let report = match backend {
            Backend::Hf(repo) => {
                let mut publisher =
                    HuggingFacePublisher::new(plan.root(), repo, token("HF_TOKEN")?)
                        .prefix(self.prefix())
                        .branch(self.branch());
                if let Some(proxy) = self.proxy.as_ref() {
                    publisher = publisher.proxy(proxy);
                }
                if let Some(path) = &self.hf_cache {
                    publisher = publisher.cache_dir(path);
                }
                if let Some(saved) = plan.confirmed_revision().await?
                    && self
                        .hf_reader(plan.root(), repo)
                        .open_store()
                        .await
                        .context(HuggingFaceSnafu)?
                        .commit_oid()
                        == saved
                {
                    return Ok(plan.confirm().await?);
                }
                let publication = publisher
                    .publish_with_progress(plan.delta(), None, progress)
                    .await
                    .context(HuggingFaceSnafu)?;
                plan.confirm_at(&publication.commit_oid).await
            }
            Backend::Ms(repo) => {
                let mut publisher =
                    ModelScopePublisher::new(plan.root(), repo, token("MODELSCOPE_API_TOKEN")?)
                        .prefix(self.prefix())
                        .branch(self.branch());
                if let Ok(endpoint) = std::env::var("ARTIM_MS_ENDPOINT") {
                    publisher = publisher.endpoint(endpoint);
                }
                if let Some(proxy) = &self.proxy {
                    publisher = publisher.proxy(proxy);
                }
                if let Some(saved) = plan.confirmed_revision().await?
                    && self
                        .ms_reader(plan.root(), repo)
                        .open_store()
                        .await
                        .context(ModelScopeSnafu)?
                        .commit_id()
                        == saved
                {
                    return Ok(plan.confirm().await?);
                }
                let publication = publisher
                    .publish_with_progress(plan.delta(), progress)
                    .await
                    .context(ModelScopeSnafu)?;
                plan.confirm_at(&publication.commit_id).await
            }
            Backend::File(dir) => plan.upload(&LocalStore::new(dir), progress).await,
            #[cfg(feature = "s3")]
            Backend::S3(store) => {
                let store = store.with_upload_state(plan.state_dir().join("s3"));
                plan.upload(&store, progress).await
            }
        }?;
        Ok(report)
    }

    /// Refresh the entire index and download all missing blobs.
    pub async fn pull(&self, root: impl AsRef<Path>) -> Result<Report> {
        self.pull_selected(root, Download::All).await
    }
    /// Refresh the index without downloading blobs.
    pub async fn pull_metadata(&self, root: impl AsRef<Path>) -> Result<Report> {
        self.pull_selected(root, Download::Metadata).await
    }
    /// Refresh the index and fetch the selected file into the local blob store.
    pub async fn pull_file(&self, root: impl AsRef<Path>, id: &str) -> Result<Report> {
        self.pull_selected(root, Download::File(id)).await
    }
    /// Cache all members of one artifact using one remote snapshot.
    pub async fn pull_artifact(&self, root: impl AsRef<Path>, id: &str) -> Result<Report> {
        self.pull_selected(root, Download::Artifact(id)).await
    }

    /// Fetch one file into a local repository and export verified bytes to a new path.
    /// The synchronized index and cached blob remain available if export fails.
    pub async fn download(
        &self,
        root: impl AsRef<Path>,
        id: &str,
        output: impl AsRef<Path>,
    ) -> Result<FileRecord> {
        let root = root.as_ref();
        self.pull_file(root, id).await?;
        let root = root.to_owned();
        let id = id.to_owned();
        let path = output.as_ref();
        let dest = path.to_owned();
        let record = tokio::task::spawn_blocking(move || Repository::open(root)?.export(&id, dest))
            .await
            .context(ExportTaskSnafu { path })??;
        Ok(record)
    }

    pub async fn pull_selected(
        &self,
        root: impl AsRef<Path>,
        mode: Download<'_>,
    ) -> Result<Report> {
        let root = root.as_ref();
        let backend = self.backend()?;
        let staging = tempfile::tempdir().context(TempSnafu)?;
        let store: Box<dyn ReadStore> = match backend {
            Backend::Hf(repo) => Box::new(
                self.hf_reader(staging.path(), repo)
                    .open_store()
                    .await
                    .context(HuggingFaceSnafu)?,
            ),
            Backend::Ms(repo) => Box::new(
                self.ms_reader(staging.path(), repo)
                    .open_store()
                    .await
                    .context(ModelScopeSnafu)?,
            ),
            Backend::File(dir) => Box::new(LocalStore::new(dir)),
            #[cfg(feature = "s3")]
            Backend::S3(store) => Box::new(store),
        };
        self.session(root, true)
            .await?
            .pull(store.as_ref(), mode)
            .await
            .map_err(Error::from)
    }
}
