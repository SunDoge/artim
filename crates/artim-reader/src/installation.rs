use crate::{ensure_safe_download_path, reject_symlink_if_present, validate_artifact_path};
use artim_core::{LocalStore, ObjectStore, store::Error as StoreError};
use serde::{Deserialize, Serialize};
use snafu::{IntoError, ResultExt, Snafu};
use std::path::{Path, PathBuf};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("unsafe installation path: {source}"))]
    UnsafePath {
        #[snafu(source(from(crate::Error, Box::new)))]
        source: Box<crate::Error>,
    },
    #[snafu(display("invalid model installation receipt {}: {source}", path.display()))]
    InstallationFormat {
        source: serde_json::Error,
        path: PathBuf,
    },
    #[snafu(display("could not publish model installation receipt {}: {source}", path.display()))]
    StoreInstallation { source: StoreError, path: PathBuf },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
}

type Result<T> = std::result::Result<T, Error>;

pub(crate) const STATE_DIR: &str = ".refnix";
pub const INSTALLATION_RECEIPT: &str = ".refnix/install.json";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelInstallation {
    pub object_id: String,
    pub snapshot_id: String,
    pub files: Vec<InstalledFile>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InstalledFile {
    pub path: String,
    pub size: u64,
    pub digest: String,
}

/// Read the completion receipt and check that all declared paths still have the expected size.
/// Downloads verify file digests before writing the receipt.
pub async fn model_installation(
    destination: impl AsRef<Path>,
) -> Result<Option<ModelInstallation>> {
    let destination = destination.as_ref();
    let state = destination.join(STATE_DIR);
    let path = destination.join(INSTALLATION_RECEIPT);
    reject_symlink_if_present(destination)
        .await
        .context(UnsafePathSnafu)?;
    reject_symlink_if_present(&state)
        .await
        .context(UnsafePathSnafu)?;
    reject_symlink_if_present(&path)
        .await
        .context(UnsafePathSnafu)?;
    let lock = state.join("install.lock");
    reject_symlink_if_present(&lock)
        .await
        .context(UnsafePathSnafu)?;
    let lock_file = missing_as_none(tokio::fs::File::open(&lock).await).context(IoSnafu {
        operation: "opening model installation status lock",
        path: &lock,
    })?;
    let _status_lock = if let Some(file) = lock_file {
        let file = file.into_std().await;
        match file.try_lock_shared() {
            Ok(()) => Some(file),
            Err(std::fs::TryLockError::WouldBlock) => return Ok(None),
            Err(source) => {
                return Err(IoSnafu {
                    operation: "locking model installation status",
                    path: lock,
                }
                .into_error(source.into()));
            }
        }
    } else {
        None
    };
    let Some(bytes) = missing_as_none(tokio::fs::read(&path).await).context(IoSnafu {
        operation: "reading model installation receipt",
        path: &path,
    })?
    else {
        return Ok(None);
    };
    let receipt: ModelInstallation =
        serde_json::from_slice(&bytes).context(InstallationFormatSnafu { path: &path })?;
    for file in &receipt.files {
        validate_artifact_path(&file.path).context(UnsafePathSnafu)?;
        let target = destination.join(&file.path);
        ensure_safe_download_path(destination, &file.path, &target)
            .await
            .context(UnsafePathSnafu)?;
        let meta =
            missing_as_none(tokio::fs::symlink_metadata(&target).await).context(IoSnafu {
                operation: "checking installed model file",
                path: &target,
            })?;
        if !meta.is_some_and(|meta| meta.is_file() && meta.len() == file.size) {
            return Ok(None);
        }
    }
    Ok((!receipt.files.is_empty()).then_some(receipt))
}

/// Hold this file open until publication of the completion receipt.
pub(crate) async fn begin(destination: &Path) -> Result<std::fs::File> {
    reject_symlink_if_present(destination)
        .await
        .context(UnsafePathSnafu)?;
    let state = destination.join(STATE_DIR);
    reject_symlink_if_present(&state)
        .await
        .context(UnsafePathSnafu)?;
    tokio::fs::create_dir_all(&state).await.context(IoSnafu {
        operation: "creating model installation state directory",
        path: &state,
    })?;
    let lock = state.join("install.lock");
    reject_symlink_if_present(&lock)
        .await
        .context(UnsafePathSnafu)?;
    let lock_file = tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock)
        .await
        .context(IoSnafu {
            operation: "opening model installation lock",
            path: &lock,
        })?
        .into_std()
        .await;
    lock_file
        .try_lock()
        .map_err(std::io::Error::from)
        .context(IoSnafu {
            operation: "locking model installation",
            path: &lock,
        })?;
    let receipt = destination.join(INSTALLATION_RECEIPT);
    missing_as_none(tokio::fs::remove_file(&receipt).await).context(IoSnafu {
        operation: "clearing previous model installation receipt",
        path: receipt,
    })?;
    Ok(lock_file)
}

pub(crate) async fn complete(destination: &Path, receipt: &ModelInstallation) -> Result<()> {
    let bytes = serde_json::to_vec(receipt).context(InstallationFormatSnafu {
        path: destination.join(INSTALLATION_RECEIPT),
    })?;
    LocalStore::new(destination)
        .put_mutable(INSTALLATION_RECEIPT, &bytes)
        .await
        .context(StoreInstallationSnafu {
            path: destination.join(INSTALLATION_RECEIPT),
        })
}

pub(crate) fn missing_as_none<T>(result: std::io::Result<T>) -> std::io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
