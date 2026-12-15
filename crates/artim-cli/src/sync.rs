//! Remote selection for the local file repository.
use super::{Settings, terminal_upload_progress};
use artim_core::{LocalStore, ReadStore};
use artim_huggingface::{HuggingFaceCheckout, HuggingFacePublisher};
use artim_modelscope::{ModelScopeCheckout, ModelScopePublisher};
use artim_sync::{Download, Report, Sync};
use snafu::{ResultExt, Snafu};
use std::path::Path;
use usage_rs::Args;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Transfer { source: artim_sync::Error },
    #[snafu(transparent)]
    Local { source: artim_repository::Error },
    #[snafu(display(
        "expected hf://owner/repo, ms://owner/repo, s3://bucket/prefix or file:///absolute/path"
    ))]
    Target,
    #[snafu(display("create temporary metadata cache: {source}"))]
    Temp { source: std::io::Error },
    #[snafu(display("choose --metadata-only or --id"))]
    Selection,
    #[snafu(display("set {key} for uploads"))]
    Token {
        key: &'static str,
        source: std::env::VarError,
    },
    #[snafu(display("use --branch, --prefix and --proxy only with HF or MS"))]
    Options,
}

#[derive(Debug, Args)]
struct Remote {
    /// hf://owner/repo, ms://owner/repo, s3://bucket/prefix or file:///absolute/path
    remote: String,
    /// Hub branch (HF main, MS master)
    #[usage(long)]
    branch: Option<String>,
    /// Directory within the Hub repository (default artim-files)
    #[usage(long)]
    prefix: Option<String>,
    /// HTTP(S) proxy for Hub requests
    #[usage(long)]
    proxy: Option<String>,
    #[usage(long)]
    json: bool,
}

/// Push new metadata and missing content from the local repository
#[derive(Debug, Args)]
pub struct Push {
    #[usage(flatten)]
    options: Remote,
}

/// Pull a verified snapshot into a clean local repository
#[derive(Debug, Args)]
pub struct Pull {
    #[usage(flatten)]
    options: Remote,
    /// Synchronize metadata without downloading file bodies
    #[usage(long)]
    metadata_only: bool,
    /// Synchronize metadata and download just this file
    #[usage(long)]
    id: Option<String>,
}

enum Backend<'a> {
    Hf(&'a str),
    Ms(&'a str),
    File(&'a Path),
    #[cfg(feature = "s3")]
    S3(artim_core::s3::S3Store),
}

impl Remote {
    fn backend(&self) -> Result<Backend<'_>, super::Error> {
        let url = &self.remote;
        if let Some(repo) = url.strip_prefix("hf://") {
            return Ok(Backend::Hf(repo));
        }
        if let Some(repo) = url.strip_prefix("ms://") {
            return Ok(Backend::Ms(repo));
        }
        if self.branch.is_some() || self.prefix.is_some() || self.proxy.is_some() {
            return Err(OptionsSnafu.build().into());
        }
        #[cfg(feature = "s3")]
        if url.starts_with("s3://") {
            return Ok(Backend::S3(
                artim_core::s3::S3Store::from_env(url).context(super::S3Snafu)?,
            ));
        }
        if let Some(dir) = url.strip_prefix("file://")
            && Path::new(dir).is_absolute()
        {
            return Ok(Backend::File(Path::new(dir)));
        }
        Err(TargetSnafu.build().into())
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
    async fn session(&self, root: &Path) -> Result<Sync, Error> {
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
        Ok(Sync::open(root, &identity).await?)
    }
    fn hf_reader(&self, dir: &Path, repo: &str, settings: &Settings) -> HuggingFaceCheckout {
        let mut reader = HuggingFaceCheckout::new(dir, repo, std::env::var("HF_TOKEN").ok())
            .prefix(self.prefix())
            .revision(self.branch());
        if let Some(proxy) = self.proxy.as_ref().or(settings.hf_proxy.as_ref()) {
            reader = reader.proxy(proxy);
        }
        if let Some(path) = &settings.hf_cache {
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

    fn report(&self, r: Report) -> Result<(), super::Error> {
        if self.json {
            return Ok(super::local::json_line(&mut std::io::stdout().lock(), &r)?);
        }
        println!(
            "{} sequence={} files={} changed_blobs={}",
            r.snapshot_id, r.sequence, r.files, r.changed_blobs
        );
        Ok(())
    }
}

fn token(key: &'static str) -> Result<String, Error> {
    std::env::var(key).context(TokenSnafu { key })
}

pub async fn push(root: &Path, args: Push, settings: &Settings) -> Result<(), super::Error> {
    let opt = args.options;
    let backend = opt.backend()?;
    let plan = opt
        .session(root)
        .await?
        .prepare()
        .await
        .map_err(Error::from)?;
    let report = match backend {
        Backend::Hf(repo) => {
            let mut publisher = HuggingFacePublisher::new(plan.root(), repo, token("HF_TOKEN")?)
                .prefix(opt.prefix())
                .branch(opt.branch());
            if let Some(proxy) = opt.proxy.as_ref().or(settings.hf_proxy.as_ref()) {
                publisher = publisher.proxy(proxy);
            }
            if let Some(path) = &settings.hf_cache {
                publisher = publisher.cache_dir(path);
            }
            if let Some(saved) = plan.confirmed_revision().await.map_err(Error::from)?
                && opt
                    .hf_reader(plan.root(), repo, settings)
                    .open_store()
                    .await
                    .context(super::HuggingFaceSnafu)?
                    .commit_oid()
                    == saved
            {
                return opt.report(plan.confirm().await.map_err(Error::from)?);
            }
            let publication = publisher
                .publish_with_progress(plan.delta(), None, &terminal_upload_progress("HF"))
                .await
                .context(super::HuggingFaceSnafu)?;
            plan.confirm_at(&publication.commit_oid).await
        }
        Backend::Ms(repo) => {
            let mut publisher =
                ModelScopePublisher::new(plan.root(), repo, token("MODELSCOPE_API_TOKEN")?)
                    .prefix(opt.prefix())
                    .branch(opt.branch());
            if let Ok(endpoint) = std::env::var("ARTIM_MS_ENDPOINT") {
                publisher = publisher.endpoint(endpoint);
            }
            if let Some(proxy) = &opt.proxy {
                publisher = publisher.proxy(proxy);
            }
            if let Some(saved) = plan.confirmed_revision().await.map_err(Error::from)?
                && opt
                    .ms_reader(plan.root(), repo)
                    .open_store()
                    .await
                    .context(super::ModelScopeSnafu)?
                    .commit_id()
                    == saved
            {
                return opt.report(plan.confirm().await.map_err(Error::from)?);
            }
            let publication = publisher
                .publish_with_progress(plan.delta(), &terminal_upload_progress("MS"))
                .await
                .context(super::ModelScopeSnafu)?;
            plan.confirm_at(&publication.commit_id).await
        }
        Backend::File(dir) => {
            plan.upload(&LocalStore::new(dir), &terminal_upload_progress("local"))
                .await
        }
        #[cfg(feature = "s3")]
        Backend::S3(store) => {
            let store = store.with_upload_state(plan.state_dir().join("s3"));
            plan.upload(&store, &terminal_upload_progress("S3")).await
        }
    }
    .map_err(Error::from)?;
    opt.report(report)
}

pub async fn pull(root: &Path, args: Pull, settings: &Settings) -> Result<(), super::Error> {
    let opt = args.options;
    let mode = match (args.metadata_only, args.id.as_deref()) {
        (true, Some(_)) => return Err(SelectionSnafu.build().into()),
        (true, None) => Download::Metadata,
        (false, Some(id)) => Download::File(id),
        _ => Download::All,
    };
    let backend = opt.backend()?;
    let staging = tempfile::tempdir().context(TempSnafu)?;
    let store: Box<dyn ReadStore> = match backend {
        Backend::Hf(repo) => Box::new(
            opt.hf_reader(staging.path(), repo, settings)
                .open_store()
                .await
                .context(super::HuggingFaceSnafu)?,
        ),
        Backend::Ms(repo) => Box::new(
            opt.ms_reader(staging.path(), repo)
                .open_store()
                .await
                .context(super::ModelScopeSnafu)?,
        ),
        Backend::File(dir) => Box::new(LocalStore::new(dir)),
        #[cfg(feature = "s3")]
        Backend::S3(store) => Box::new(store),
    };
    if !root.join("index.sqlite").exists() {
        artim_repository::Repository::init(root).map_err(Error::from)?;
    }
    let result = opt
        .session(root)
        .await?
        .pull(store.as_ref(), mode)
        .await
        .map_err(Error::from)?;
    opt.report(result)
}
