//! Native Artim API. The public contract is in include/artim.h.
#![allow(
    clippy::missing_safety_doc,
    reason = "pointer contracts are defined in the public C header"
)]

mod reader;
#[cfg(feature = "writer")]
mod writer;

use serde::{Serialize, de::DeserializeOwned};
use snafu::{OptionExt, ResultExt, Snafu};
use std::{
    cell::Cell,
    ffi::{CStr, CString, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr,
};
use tokio::runtime::{Builder, Runtime};

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(display("{argument} is required"))]
    Missing { argument: &'static str },
    #[snafu(display("{argument} must be nonempty UTF-8 without NUL bytes"))]
    Invalid { argument: &'static str },
    #[snafu(display("choose either version or min_version"))]
    VersionFilter,
    #[snafu(display("{argument} is not valid UTF-8: {source}"))]
    Encoding {
        source: std::str::Utf8Error,
        argument: &'static str,
    },
    #[snafu(display("invalid {argument} JSON at line {}, column {}", source.line(), source.column()))]
    Input {
        source: serde_json::Error,
        argument: &'static str,
    },
    #[snafu(display("could not encode the API result: {source}"))]
    Output { source: serde_json::Error },
    #[snafu(display("could not initialize Artim runtime: {source}"))]
    Runtime { source: std::io::Error },
    #[snafu(display("Artim reader: {source}"))]
    Read { source: artim_reader::Error },
    #[cfg(feature = "writer")]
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
    #[cfg(feature = "writer")]
    #[snafu(display(
        "expected publication backend huggingface, modelscope, or s3, got {backend:?}"
    ))]
    TargetBackend { backend: String },
    #[cfg(feature = "writer")]
    #[snafu(display("enable feature {feature:?} to publish to this backend"))]
    Unsupported { feature: &'static str },
    #[snafu(display(
        "Artim API calls cannot be made from an Artim callback or an active Tokio runtime"
    ))]
    Reentrant,
}

#[repr(C)]
pub struct ArtimResult {
    code: i32,
    json: *mut c_char,
}

impl Error {
    fn status(&self) -> i32 {
        match self {
            Self::VersionFilter
            | Self::Missing { .. }
            | Self::Invalid { .. }
            | Self::Encoding { .. }
            | Self::Input { .. } => 1,
            Self::Read {
                source: artim_reader::Error::InvalidMinimumVersion { .. },
            } => 1,
            #[cfg(feature = "writer")]
            Self::TargetBackend { .. } => 1,
            #[cfg(feature = "writer")]
            Self::Unsupported { .. } => 3,
            _ => 2,
        }
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn artim_abi_version() -> u32 {
    1
}

#[unsafe(no_mangle)]
pub extern "C" fn artim_abi_features() -> u32 {
    u32::from(cfg!(feature = "writer"))
        | (u32::from(cfg!(feature = "sql")) << 1)
        | (u32::from(cfg!(feature = "huggingface")) << 2)
        | (u32::from(cfg!(feature = "modelscope")) << 3)
        | (u32::from(cfg!(feature = "s3")) << 4)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn artim_string_free(value: *mut c_char) {
    if !value.is_null() {
        // SAFETY: The caller transfers ownership of a string allocated by this library.
        drop(unsafe { CString::from_raw(value) });
    }
}

thread_local! {
    static ACTIVE: Cell<bool> = const { Cell::new(false) };
}

fn api(operation: impl FnOnce() -> Result<ArtimResult>) -> ArtimResult {
    struct Reset<'a>(&'a Cell<bool>);
    impl Drop for Reset<'_> {
        fn drop(&mut self) {
            self.0.set(false);
        }
    }

    let outcome = catch_unwind(AssertUnwindSafe(|| {
        ACTIVE.with(|active| {
            if active.get() || tokio::runtime::Handle::try_current().is_ok() {
                return Err(Error::Reentrant);
            }
            active.set(true);
            let _reset = Reset(active);
            operation()
        })
    }));
    match outcome {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => response(
            error.status(),
            &serde_json::json!({ "message": error.to_string() }),
        )
        .unwrap_or_else(|_| failed()),
        Err(_) => failed(),
    }
}

fn failed() -> ArtimResult {
    ArtimResult {
        code: 4,
        json: c"{\"message\":\"internal Artim error\"}"
            .to_owned()
            .into_raw(),
    }
}

fn response(code: i32, value: &impl Serialize) -> Result<ArtimResult> {
    let encoded = serde_json::to_vec(value).context(OutputSnafu)?;
    // JSON escapes embedded NUL bytes.
    let string = CString::new(encoded).expect("JSON escapes NUL bytes");
    Ok(ArtimResult {
        code,
        json: string.into_raw(),
    })
}

fn success(value: &impl Serialize) -> Result<ArtimResult> {
    response(0, value)
}

fn runtime() -> Result<Runtime> {
    Builder::new_current_thread()
        .enable_all()
        .build()
        .context(RuntimeSnafu)
}

unsafe fn optional_text<'a>(
    value: *const c_char,
    argument: &'static str,
) -> Result<Option<&'a str>> {
    if value.is_null() {
        return Ok(None);
    }
    // SAFETY: The C caller keeps the NUL-terminated input valid for the duration of the call.
    unsafe { CStr::from_ptr(value) }
        .to_str()
        .map(Some)
        .context(EncodingSnafu { argument })
}

unsafe fn text<'a>(value: *const c_char, argument: &'static str) -> Result<&'a str> {
    let value = unsafe { optional_text(value, argument) }?.context(MissingSnafu { argument })?;
    nonempty(value, argument)
}

fn nonempty<'a>(value: &'a str, argument: &'static str) -> Result<&'a str> {
    if value.is_empty() || value.contains('\0') {
        InvalidSnafu { argument }.fail()
    } else {
        Ok(value)
    }
}

fn input<T: DeserializeOwned>(value: &str, argument: &'static str) -> Result<T> {
    serde_json::from_str(value).context(InputSnafu { argument })
}

unsafe fn handle<'a, T>(ptr: *const T) -> Result<&'a T> {
    // SAFETY: The C caller supplies a live handle of the correct type.
    unsafe { ptr.as_ref() }.context(MissingSnafu { argument: "handle" })
}

unsafe fn init_handle<T>(out: *mut *mut T) -> Result<()> {
    if out.is_null() {
        return MissingSnafu {
            argument: "out_handle",
        }
        .fail();
    }
    // SAFETY: The caller supplies writable storage for one handle pointer.
    unsafe { out.write(ptr::null_mut()) };
    Ok(())
}

unsafe fn close<T>(value: *mut T) -> Result<ArtimResult> {
    let result = success(&())?;
    if !value.is_null() {
        // SAFETY: The caller transfers ownership of a live handle from this library.
        drop(unsafe { Box::from_raw(value) });
    }
    Ok(result)
}
