//! CLI options for the shared Rust sync API.
use super::{Settings, terminal_upload_progress};
use artim::{Download, Report};
use snafu::Snafu;
use std::path::Path;
use usage_rs::Args;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Remote { source: artim::Error },
    #[snafu(display("choose --metadata-only or --id"))]
    Selection,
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
    /// Synchronize metadata and download one file or all members of an artifact
    #[usage(long)]
    id: Option<String>,
}

impl Remote {
    fn client(&self, settings: &Settings) -> artim::Remote {
        let mut client = artim::Remote::new(&self.remote);
        if let Some(branch) = &self.branch {
            client = client.with_branch(branch);
        }
        if let Some(prefix) = &self.prefix {
            client = client.with_prefix(prefix);
        }
        let hf = self.remote.starts_with("hf://");
        if let Some(proxy) = self
            .proxy
            .as_ref()
            .or(settings.hf_proxy.as_ref().filter(|_| hf))
        {
            client = client.with_proxy(proxy);
        }
        if hf && let Some(path) = &settings.hf_cache {
            client = client.with_hf_cache(path);
        }
        client
    }
    fn report(&self, r: Report) -> Result<(), super::Error> {
        if self.json {
            return Ok(super::local::json_line(&mut std::io::stdout().lock(), &r)?);
        }
        println!(
            "{} sequence={} files={} artifacts={} changed_blobs={}",
            r.snapshot_id, r.sequence, r.files, r.artifacts, r.changed_blobs
        );
        Ok(())
    }
}

pub async fn push(root: &Path, args: Push, settings: &Settings) -> Result<(), super::Error> {
    let opt = args.options;
    let backend = match opt.remote.split_once("://").map(|(scheme, _)| scheme) {
        Some("hf") => "HF",
        Some("ms") => "MS",
        Some("s3") => "S3",
        _ => "local",
    };
    let report = opt
        .client(settings)
        .push_with_progress(root, &terminal_upload_progress(backend))
        .await
        .map_err(Error::from)?;
    opt.report(report)
}
pub async fn pull(root: &Path, args: Pull, settings: &Settings) -> Result<(), super::Error> {
    let opt = args.options;
    let mode = match (args.metadata_only, args.id.as_deref()) {
        (true, Some(_)) => return Err(SelectionSnafu.build().into()),
        (true, None) => Download::Metadata,
        (false, Some(id)) if id.starts_with("art_") => Download::Artifact(id),
        (false, Some(id)) => Download::File(id),
        _ => Download::All,
    };
    let report = opt
        .client(settings)
        .pull_selected(root, mode)
        .await
        .map_err(Error::from)?;
    opt.report(report)
}
