use crate::{
    ArtimResult, Error, Result, SnapshotSnafu, WriteSnafu, api, close, handle, init_handle, input,
    runtime, success, text,
};
use artim_core::{LocalStore, ModelRecord, Snapshot, model_group::ModelGroup, registry::read_head};
use artim_writer::{GitLfsPublisher, RegistryWriter};
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use std::{
    ffi::c_char,
    path::{Path, PathBuf},
};
use tokio::runtime::Runtime;

pub struct Writer {
    runtime: Runtime,
    root: PathBuf,
    writer: RegistryWriter,
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_open(
    root: *const c_char,
    out_handle: *mut *mut Writer,
) -> ArtimResult {
    api(|| {
        unsafe { init_handle(out_handle) }?;
        let root = PathBuf::from(unsafe { text(root, "root") }?);
        let runtime = runtime()?;
        let writer = runtime
            .block_on(RegistryWriter::init(&root))
            .context(WriteSnafu)?;
        let result = success(&())?;
        // SAFETY: init_handle validated the output pointer under the caller's pointer contract.
        unsafe {
            out_handle.write(Box::into_raw(Box::new(Writer {
                runtime,
                root,
                writer,
            })))
        };
        Ok(result)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_close(writer: *mut Writer) -> ArtimResult {
    api(|| unsafe { close(writer) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_store_blob(
    writer: *const Writer,
    path: *const c_char,
) -> ArtimResult {
    api(|| {
        let writer = unsafe { handle(writer) }?;
        let path = Path::new(unsafe { text(path, "path") }?);
        let blob = writer
            .runtime
            .block_on(writer.writer.store_blob_file(path))
            .context(WriteSnafu)?;
        success(&blob)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_stage_model(
    writer: *const Writer,
    record_json: *const c_char,
) -> ArtimResult {
    api(|| {
        let writer = unsafe { handle(writer) }?;
        let record: ModelRecord = input(
            unsafe { text(record_json, "model record") }?,
            "model record",
        )?;
        let id = writer
            .runtime
            .block_on(writer.writer.stage_model(record))
            .context(WriteSnafu)?;
        success(&id)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_stage_group(
    writer: *const Writer,
    group_id: *const c_char,
    manifest_json: *const c_char,
) -> ArtimResult {
    api(|| {
        let writer = unsafe { handle(writer) }?;
        let id = unsafe { text(group_id, "group_id") }?;
        let manifest: ModelGroup = input(
            unsafe { text(manifest_json, "group manifest") }?,
            "group manifest",
        )?;
        let id = writer
            .runtime
            .block_on(writer.writer.stage_group(id.into(), manifest))
            .context(WriteSnafu)?;
        success(&id)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_publish(writer: *const Writer) -> ArtimResult {
    api(|| {
        let writer = unsafe { handle(writer) }?;
        let snapshot = writer
            .runtime
            .block_on(writer.writer.publish())
            .context(WriteSnafu)?;
        success(&snapshot)
    })
}

#[derive(Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
enum Target {
    GitLfs {
        remote: String,
        checkout: String,
        branch: Option<String>,
        prefix: Option<String>,
        expected_parent: Option<String>,
    },
    #[cfg(feature = "huggingface")]
    Huggingface {
        repository: String,
        branch: Option<String>,
        prefix: Option<String>,
        proxy: Option<String>,
        cache_dir: Option<String>,
        expected_parent: Option<String>,
    },
    #[cfg(feature = "modelscope")]
    Modelscope {
        repository: String,
        branch: Option<String>,
        prefix: Option<String>,
        proxy: Option<String>,
    },
    #[cfg(feature = "s3")]
    S3 { url: String },
}

#[derive(Serialize)]
struct Receipt {
    backend: &'static str,
    snapshot_id: String,
    sequence: u64,
    revision: Option<String>,
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_publish_to(
    writer: *const Writer,
    snapshot_id: *const c_char,
    target_json: *const c_char,
) -> ArtimResult {
    api(|| {
        let writer = unsafe { handle(writer) }?;
        let expected = unsafe { text(snapshot_id, "snapshot_id") }?;
        let config = unsafe { text(target_json, "target") }?;
        let raw: serde_json::Value = input(config, "target")?;
        match raw.get("backend").and_then(serde_json::Value::as_str) {
            Some("huggingface") if !cfg!(feature = "huggingface") => {
                return Err(Error::Unsupported {
                    feature: "huggingface",
                });
            }
            Some("modelscope") if !cfg!(feature = "modelscope") => {
                return Err(Error::Unsupported {
                    feature: "modelscope",
                });
            }
            Some("s3") if !cfg!(feature = "s3") => {
                return Err(Error::Unsupported { feature: "s3" });
            }
            _ => {}
        }
        let target: Target = input(config, "target")?;
        let receipt = writer.runtime.block_on(async {
            let (_, snapshot, _) = read_head(&LocalStore::new(&writer.root))
                .await
                .context(SnapshotSnafu)?;
            if snapshot.snapshot_id != expected {
                return Err(Error::Stale {
                    expected: expected.into(),
                    current: snapshot.snapshot_id,
                });
            }
            let (backend, revision) = writer.publish_to(target, &snapshot).await?;
            Ok(Receipt {
                backend,
                snapshot_id: snapshot.snapshot_id,
                sequence: snapshot.sequence,
                revision,
            })
        })?;
        success(&receipt)
    })
}

impl Writer {
    async fn publish_to(
        &self,
        target: Target,
        snapshot: &Snapshot,
    ) -> Result<(&'static str, Option<String>)> {
        match target {
            Target::GitLfs {
                remote,
                checkout,
                branch,
                prefix,
                expected_parent,
            } => {
                let mut publisher = GitLfsPublisher::new(
                    &self.root,
                    crate::nonempty(&checkout, "checkout")?,
                    crate::nonempty(&remote, "remote")?,
                );
                if let Some(value) = branch {
                    publisher = publisher.branch(value);
                }
                if let Some(value) = prefix {
                    publisher = publisher.prefix(value);
                }
                let publication = publisher
                    .publish(snapshot, expected_parent.as_deref())
                    .await
                    .map_err(|source| backend_error("Git/LFS publication failed", source))?;
                Ok(("git_lfs", Some(publication.commit_oid)))
            }
            #[cfg(feature = "huggingface")]
            Target::Huggingface {
                repository,
                branch,
                prefix,
                proxy,
                cache_dir,
                expected_parent,
            } => {
                let mut publisher = artim_huggingface::HuggingFacePublisher::new(
                    &self.root,
                    repository,
                    credential("HF_TOKEN")?,
                );
                if let Some(value) = branch {
                    publisher = publisher.branch(value);
                }
                if let Some(value) = prefix {
                    publisher = publisher.prefix(value);
                }
                if let Some(value) = proxy {
                    publisher = publisher.proxy(value);
                }
                if let Some(value) = cache_dir {
                    publisher = publisher.cache_dir(crate::nonempty(&value, "cache_dir")?);
                }
                let publication = publisher
                    .publish(snapshot, expected_parent.as_deref())
                    .await
                    .map_err(|source| backend_error("Hugging Face publication failed", source))?;
                Ok(("huggingface", Some(publication.commit_oid)))
            }
            #[cfg(feature = "modelscope")]
            Target::Modelscope {
                repository,
                branch,
                prefix,
                proxy,
            } => {
                let mut publisher = artim_modelscope::ModelScopePublisher::new(
                    &self.root,
                    repository,
                    credential("MODELSCOPE_API_TOKEN")?,
                );
                if let Some(value) = branch {
                    publisher = publisher.branch(value);
                }
                if let Some(value) = prefix {
                    publisher = publisher.prefix(value);
                }
                if let Some(value) = proxy {
                    publisher = publisher.proxy(value);
                }
                let publication = publisher
                    .publish(snapshot)
                    .await
                    .map_err(|source| backend_error("ModelScope publication failed", source))?;
                Ok(("modelscope", Some(publication.commit_id)))
            }
            #[cfg(feature = "s3")]
            Target::S3 { url } => {
                let target = artim_core::s3::S3Store::from_env(&url)
                    .map_err(|source| backend_error("invalid S3 publication target", source))?;
                self.writer
                    .export_to(snapshot, &target)
                    .await
                    .context(WriteSnafu)?;
                Ok(("s3", None))
            }
        }
    }
}

fn backend_error(
    operation: &'static str,
    source: impl std::error::Error + Send + Sync + 'static,
) -> Error {
    Error::Publish {
        operation,
        source: Box::new(source),
    }
}

#[cfg(any(feature = "huggingface", feature = "modelscope"))]
fn credential(variable: &'static str) -> Result<String> {
    std::env::var(variable)
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or(Error::Credential { variable })
}
