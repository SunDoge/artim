use crate::{
    ArtimResult, api, close, handle, init_handle, input, nonempty, optional_text, runtime, success,
    text,
};
use artim_reader::{ArtimReader, DownloadEvent, ModelVersionFilter};
use serde::Deserialize;
use snafu::{ResultExt, Snafu, ensure};
use std::ffi::{CString, c_char, c_void};
use tokio::runtime::Runtime;

#[derive(Debug, Snafu)]
pub(super) enum Error {
    #[snafu(display("choose either version or min_version"))]
    VersionFilter,
    #[snafu(display("Artim reader: {source}"))]
    Read { source: artim_reader::Error },
}

impl Error {
    pub(super) fn status(&self) -> i32 {
        match self {
            Self::VersionFilter
            | Self::Read {
                source: artim_reader::Error::InvalidMinimumVersion { .. },
            } => 1,
            _ => 2,
        }
    }
}

pub struct Reader {
    runtime: Runtime,
    reader: ArtimReader,
}

type Progress = unsafe extern "C" fn(*const c_char, *mut c_void);

struct Callback {
    function: Progress,
    // Keep the address with exposed provenance without transferring ownership.
    context: usize,
}

impl Callback {
    fn emit(&self, event: &DownloadEvent) {
        if let Ok(bytes) = serde_json::to_vec(event) {
            let json = CString::new(bytes).expect("JSON escapes NUL bytes");
            // SAFETY: The caller keeps the callback and context valid until closing the handle.
            unsafe { (self.function)(json.as_ptr(), self.context as *mut c_void) };
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    snapshot_id: Option<String>,
    cache_dir: Option<String>,
    proxy: Option<String>,
    bearer_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    name: Option<String>,
    version: Option<String>,
    min_version: Option<String>,
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_open(
    base_url: *const c_char,
    options_json: *const c_char,
    progress: Option<Progress>,
    context: *mut c_void,
    out_handle: *mut *mut Reader,
) -> ArtimResult {
    api(|| {
        unsafe { init_handle(out_handle) }?;
        let base_url = unsafe { text(base_url, "base_url") }?;
        let options: Options = input(
            unsafe { optional_text(options_json, "reader options") }?.unwrap_or("{}"),
            "reader options",
        )?;
        let mut builder = ArtimReader::builder(base_url);
        if let Some(snapshot) = options.snapshot_id {
            builder = builder.snapshot(nonempty(&snapshot, "snapshot_id")?);
        }
        if let Some(path) = options.cache_dir {
            builder = builder.cache_dir(nonempty(&path, "cache_dir")?);
        }
        if let Some(proxy) = options.proxy {
            builder = builder.proxy(nonempty(&proxy, "proxy")?);
        }
        if let Some(token) = options.bearer_token {
            builder = builder.bearer_token(nonempty(&token, "bearer_token")?);
        }
        if let Some(function) = progress {
            let callback = Callback {
                function,
                context: context as usize,
            };
            builder = builder.on_download_event(move |event| callback.emit(event));
        }
        let runtime = runtime()?;
        let reader = runtime.block_on(builder.open()).context(ReadSnafu)?;
        let result = success(reader.snapshot())?;
        // SAFETY: init_handle validated the output pointer under the caller's pointer contract.
        unsafe { out_handle.write(Box::into_raw(Box::new(Reader { runtime, reader }))) };
        Ok(result)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_close(reader: *mut Reader) -> ArtimResult {
    api(|| unsafe { close(reader) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_models(
    reader: *const Reader,
    filter_json: *const c_char,
) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let filter: Filter = input(
            unsafe { optional_text(filter_json, "model filter") }?.unwrap_or("{}"),
            "model filter",
        )?;
        ensure!(
            filter.version.is_none() || filter.min_version.is_none(),
            VersionFilterSnafu
        );
        let version = match (filter.version, filter.min_version) {
            (Some(version), _) => Some(ModelVersionFilter::Exact(
                nonempty(&version, "version")?.into(),
            )),
            (None, Some(min)) => Some(ModelVersionFilter::at_least(&min).context(ReadSnafu)?),
            (None, None) => None,
        };
        let records = reader
            .runtime
            .block_on(
                reader
                    .reader
                    .find_models(filter.name.as_deref(), version.as_ref()),
            )
            .context(ReadSnafu)?;
        success(&records)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_artifacts(reader: *const Reader) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let records = reader
            .runtime
            .block_on(reader.reader.artifacts())
            .context(ReadSnafu)?;
        success(&records)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_groups(reader: *const Reader) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let groups = reader
            .runtime
            .block_on(reader.reader.model_groups())
            .context(ReadSnafu)?;
        success(&groups)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_plan(
    reader: *const Reader,
    group_id: *const c_char,
) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let id = unsafe { text(group_id, "group_id") }?;
        let plan = reader
            .runtime
            .block_on(reader.reader.group_plan(id))
            .context(ReadSnafu)?;
        success(&plan)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_pull_model(
    reader: *const Reader,
    model_id: *const c_char,
    directory: *const c_char,
) -> ArtimResult {
    unsafe { artim_reader_pull_artifact(reader, model_id, directory) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_pull_artifact(
    reader: *const Reader,
    artifact_id: *const c_char,
    directory: *const c_char,
) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let id = unsafe { text(artifact_id, "artifact_id") }?;
        let directory = unsafe { text(directory, "directory") }?;
        let blobs = reader
            .runtime
            .block_on(reader.reader.download_artifact(id, directory))
            .context(ReadSnafu)?;
        success(&blobs)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_pull_group(
    reader: *const Reader,
    group_id: *const c_char,
    directory: *const c_char,
) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let id = unsafe { text(group_id, "group_id") }?;
        let directory = unsafe { text(directory, "directory") }?;
        let models = reader
            .runtime
            .block_on(reader.reader.download_model_group(id, directory))
            .context(ReadSnafu)?;
        success(&models)
    })
}

#[cfg(feature = "sql")]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_reader_sql(
    reader: *const Reader,
    query: *const c_char,
) -> ArtimResult {
    api(|| {
        let reader = unsafe { handle(reader) }?;
        let query = unsafe { text(query, "query") }?;
        let rows = reader
            .runtime
            .block_on(reader.reader.sql(query))
            .context(ReadSnafu)?;
        success(&rows)
    })
}
