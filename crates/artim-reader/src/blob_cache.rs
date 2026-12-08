use crate::{
    Algorithm, Digest, FileDownloadContext, Sha256, installation::missing_as_none,
    reject_symlink_if_present, set_executable, verify_download_digests,
};
use sha2::Digest as _;
use snafu::{ResultExt, Snafu};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, Snafu)]
pub(crate) enum Error {
    #[snafu(display("could not use cached blob: {source}"))]
    CacheAccess { source: crate::Error },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
}

type Result<T> = std::result::Result<T, Error>;

pub(crate) fn digest_id(digest: &Digest) -> String {
    let algorithm = match digest.algorithm() {
        Algorithm::Sha256 => "sha256",
        Algorithm::Blake3 => "blake3",
    };
    format!("{algorithm}:{digest}")
}

pub(crate) struct BlobCache {
    root: PathBuf,
}

impl BlobCache {
    pub(crate) fn new(cache_dir: &Path) -> Self {
        Self {
            root: cache_dir.join("download-blobs"),
        }
    }

    fn path(&self, digest: &Digest) -> PathBuf {
        let algorithm = match digest.algorithm() {
            Algorithm::Sha256 => "sha256",
            Algorithm::Blake3 => "blake3",
        };
        self.root.join(algorithm).join(digest.to_string())
    }

    /// Cheap planning hint. Restore still verifies the bytes before using them.
    pub(crate) async fn contains_size(&self, digest: &Digest, size: u64) -> bool {
        tokio::fs::symlink_metadata(self.path(digest))
            .await
            .is_ok_and(|metadata| metadata.is_file() && metadata.len() == size)
    }

    pub(crate) async fn restore(
        &self,
        context: &FileDownloadContext<'_>,
    ) -> Result<Option<String>> {
        for digest in context.digests {
            let path = self.path(digest);
            if self.restore_from(&path, context).await? {
                return Ok(Some(format!("cache:{}", digest_id(digest))));
            }
        }
        Ok(None)
    }

    async fn restore_from(&self, path: &Path, context: &FileDownloadContext<'_>) -> Result<bool> {
        let Some(meta) =
            missing_as_none(tokio::fs::symlink_metadata(path).await).context(IoSnafu {
                operation: "checking cached blob",
                path,
            })?
        else {
            return Ok(false);
        };
        if !meta.is_file() || meta.len() != context.expected_size {
            return Ok(false);
        }
        let input = tokio::fs::File::open(path).await.context(IoSnafu {
            operation: "opening cached blob",
            path,
        })?;
        let target = context.target;
        let (mut output, temporary) = temporary_file(target)?;
        let cloned = reflink(&input, &output).await;
        let mut input = if cloned {
            output.try_clone().await.context(IoSnafu {
                operation: "opening cloned cache file for verification",
                path: &temporary,
            })?
        } else {
            input
        };
        let mut sha256 = Sha256::new();
        let mut blake3 = blake3::Hasher::new();
        let mut size = 0_u64;
        let mut buffer = vec![0_u8; 1024 * 1024];
        loop {
            let read = input.read(&mut buffer).await.context(IoSnafu {
                operation: "reading cached blob",
                path,
            })?;
            if read == 0 {
                break;
            }
            size += read as u64;
            if size > context.expected_size {
                return Ok(false);
            }
            let bytes = &buffer[..read];
            sha256.update(bytes);
            blake3.update(bytes);
            if !cloned {
                output.write_all(bytes).await.context(IoSnafu {
                    operation: "copying cached blob",
                    path: target,
                })?;
            }
        }
        if size != context.expected_size
            || verify_download_digests(context.digests, &sha256, &blake3).is_err()
        {
            return Ok(false);
        }
        set_executable(&output, &temporary, context.executable)
            .await
            .context(CacheAccessSnafu)?;
        commit(output, temporary, target).await?;
        Ok(true)
    }

    /// Populate the cache from the file that just passed download verification.
    pub(crate) async fn remember(&self, context: &FileDownloadContext<'_>) -> Result<()> {
        let Some(digest) = context
            .digests
            .iter()
            .min_by_key(|digest| digest.algorithm())
        else {
            return Ok(());
        };
        let path = self.path(digest);
        let parent = path.parent().unwrap_or(&self.root);
        reject_symlink_if_present(&self.root)
            .await
            .context(CacheAccessSnafu)?;
        reject_symlink_if_present(parent)
            .await
            .context(CacheAccessSnafu)?;
        tokio::fs::create_dir_all(parent).await.context(IoSnafu {
            operation: "creating blob cache directory",
            path: parent,
        })?;
        let (mut output, temporary) = temporary_file(&path)?;
        let mut source = tokio::fs::File::open(context.target)
            .await
            .context(IoSnafu {
                operation: "opening verified blob for caching",
                path: context.target,
            })?;
        let size = if reflink(&source, &output).await {
            output
                .metadata()
                .await
                .context(IoSnafu {
                    operation: "checking cloned cache file",
                    path: &temporary,
                })?
                .len()
        } else {
            tokio::io::copy(&mut source, &mut output)
                .await
                .context(IoSnafu {
                    operation: "populating blob cache",
                    path: &path,
                })?
        };
        if size == context.expected_size {
            commit(output, temporary, &path).await?;
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
async fn reflink(source: &tokio::fs::File, target: &tokio::fs::File) -> bool {
    let (Ok(source), Ok(target)) = (source.try_clone().await, target.try_clone().await) else {
        return false;
    };
    let (source, target) = (source.into_std().await, target.into_std().await);
    tokio::task::spawn_blocking(move || rustix::fs::ioctl_ficlone(target, source).is_ok())
        .await
        .unwrap_or(false)
}

#[cfg(not(target_os = "linux"))]
async fn reflink(_: &tokio::fs::File, _: &tokio::fs::File) -> bool {
    false
}

fn temporary_file(target: &Path) -> Result<(tokio::fs::File, tempfile::TempPath)> {
    let parent = target.parent().unwrap_or_else(|| Path::new("."));
    let (file, temporary) = tempfile::NamedTempFile::new_in(parent)
        .context(IoSnafu {
            operation: "creating temporary blob copy",
            path: parent,
        })?
        .into_parts();
    Ok((tokio::fs::File::from_std(file), temporary))
}

async fn commit(
    output: tokio::fs::File,
    temporary: tempfile::TempPath,
    target: &Path,
) -> Result<()> {
    output.sync_all().await.context(IoSnafu {
        operation: "syncing blob copy",
        path: target,
    })?;
    drop(output);
    temporary
        .persist(target)
        .map_err(|error| error.error)
        .context(IoSnafu {
            operation: "installing blob copy",
            path: target,
        })
}
