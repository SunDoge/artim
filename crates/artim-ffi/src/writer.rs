#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
use crate::Result;
use crate::{ArtimResult, api, close, handle, init_handle, input, runtime, success, text};
use artim_core::{ArtifactRecord, model_group::ModelGroup};
#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
use artim_core::{LocalStore, Snapshot, registry::read_head};
use artim_writer::RegistryWriter;
#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "huggingface", feature = "modelscope"))]
use snafu::OptionExt;
use snafu::{ResultExt, Snafu, ensure};
use std::{
    ffi::c_char,
    path::{Path, PathBuf},
};
use tokio::runtime::Runtime;

#[derive(Debug, Snafu)]
pub(super) enum Error {
    #[snafu(display("Artim writer: {source}"))]
    Write { source: artim_writer::Error },
    #[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
    #[snafu(display("could not read current snapshot: {source}"))]
    Snapshot { source: artim_core::registry::Error },
    #[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
    #[snafu(display("snapshot {expected:?} is no longer current (current: {current:?})"))]
    Stale { expected: String, current: String },
    #[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
    #[snafu(display("{operation}: {source}"))]
    Publish {
        source: Box<dyn std::error::Error + Send + Sync>,
        operation: &'static str,
    },
    #[cfg(any(feature = "huggingface", feature = "modelscope"))]
    #[snafu(display("set {variable} to publish to this backend"))]
    Credential { variable: &'static str },
    #[snafu(display(
        "expected publication backend huggingface, modelscope, or s3, got {backend:?}"
    ))]
    TargetBackend { backend: String },
    #[snafu(display("enable feature {feature:?} to publish to this backend"))]
    Unsupported { feature: &'static str },
}

impl Error {
    pub(super) fn status(&self) -> i32 {
        match self {
            Self::TargetBackend { .. } => 1,
            Self::Unsupported { .. } => 3,
            _ => 2,
        }
    }
}

pub struct Writer {
    runtime: Runtime,
    #[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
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
                #[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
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
    unsafe { artim_writer_stage_artifact(writer, record_json) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_writer_stage_artifact(
    writer: *const Writer,
    record_json: *const c_char,
) -> ArtimResult {
    api(|| {
        let writer = unsafe { handle(writer) }?;
        let record: ArtifactRecord = input(
            unsafe { text(record_json, "artifact record") }?,
            "artifact record",
        )?;
        let id = writer
            .runtime
            .block_on(writer.writer.stage_artifact(record))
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

#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
#[derive(Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case", deny_unknown_fields)]
enum Target {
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

#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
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
        let (feature, enabled) = match raw.get("backend").and_then(serde_json::Value::as_str) {
            Some("huggingface") => ("huggingface", cfg!(feature = "huggingface")),
            Some("modelscope") => ("modelscope", cfg!(feature = "modelscope")),
            Some("s3") => ("s3", cfg!(feature = "s3")),
            value => {
                return TargetBackendSnafu {
                    backend: value.unwrap_or(""),
                }
                .fail()
                .map_err(Into::into);
            }
        };
        ensure!(enabled, UnsupportedSnafu { feature });
        #[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
        {
            let target: Target = input(config, "target")?;
            let receipt = writer.runtime.block_on(async {
                let (_, snapshot, _) = read_head(&LocalStore::new(&writer.root))
                    .await
                    .context(SnapshotSnafu)?;
                ensure!(
                    snapshot.snapshot_id == expected,
                    StaleSnafu {
                        expected,
                        current: snapshot.snapshot_id
                    }
                );
                let (backend, revision) = writer.publish_to(target, &snapshot).await?;
                Ok::<_, crate::Error>(Receipt {
                    backend,
                    snapshot_id: snapshot.snapshot_id,
                    sequence: snapshot.sequence,
                    revision,
                })
            })?;
            success(&receipt)
        }
        #[cfg(not(any(feature = "huggingface", feature = "modelscope", feature = "s3")))]
        {
            let _ = (writer, expected);
            UnsupportedSnafu { feature }.fail().map_err(Into::into)
        }
    })
}

#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
impl Writer {
    async fn publish_to(
        &self,
        target: Target,
        snapshot: &Snapshot,
    ) -> Result<(&'static str, Option<String>)> {
        match target {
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

#[cfg(any(feature = "huggingface", feature = "modelscope", feature = "s3"))]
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
        .context(CredentialSnafu { variable })
        .map_err(Into::into)
}
