use artim_sync::{UploadEvent, UploadProgress};
use schemars::JsonSchema;
use serde::Deserialize;
use snafu::{ResultExt, Snafu, ensure};
use std::{
    io::{IsTerminal, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};
use usage_rs::{Args, Cli, Config, Subcommands, ValueEnum, completion::Completion};

mod local;
mod sync;
#[cfg(feature = "tui")]
mod tui;

#[derive(Debug, Cli)]
#[usage(bin = "artim", version = env!("CARGO_PKG_VERSION"), about = "Manage files with SQLite and sync content-addressed blobs", completion)]
struct App {
    /// Local repository directory
    #[usage(long, global)]
    registry: Option<PathBuf>,
    #[usage(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommands)]
enum Command {
    Push(sync::Push),
    Pull(sync::Pull),
    Init(local::Init),
    Add(local::Add),
    List(local::List),
    /// Show a file record and its digests
    Inspect(local::Id),
    Get(local::Get),
    Update(local::Update),
    /// Delete a file record and leave its bytes for GC
    Remove(local::Id),
    /// Check stored bytes against both digests and size
    Verify(local::Id),
    Sql(local::Query),
    Gc(local::Gc),
    #[cfg(feature = "tui")]
    Tui(tui::Options),
    Schema(SchemaCommand),
    Skills(Skills),
    /// Generate or install shell completions
    Completion(Completion),
}

/// Operational settings loaded from environment variables and `.artim/config.toml`.
#[derive(Debug, Config, Deserialize, JsonSchema)]
#[serde(default)]
#[schemars(deny_unknown_fields)]
struct Settings {
    /// Local registry directory
    #[usage(env = "ARTIM_REGISTRY", default = ".")]
    registry: PathBuf,
    /// HTTP(S) proxy for Hugging Face metadata requests
    #[usage(env = "ARTIM_HF_PROXY")]
    hf_proxy: Option<String>,
    /// Hugging Face metadata cache directory
    #[usage(env = "ARTIM_HF_CACHE")]
    hf_cache: Option<PathBuf>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            registry: ".".into(),
            hf_proxy: None,
            hf_cache: None,
        }
    }
}

/// Print the Artim agent skill as a SKILL.md document
#[derive(Debug, Args)]
struct Skills;

/// Generate a machine-readable schema for Artim files
#[derive(Debug, Args)]
struct SchemaCommand {
    #[usage(value_enum)]
    kind: SchemaKind,
    /// Write to this path instead of standard output
    #[usage(long)]
    output: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum SchemaKind {
    /// JSON Schema for .artim/config.toml
    Config,
    /// Tables, views and columns in the local SQLite repository
    Db,
}

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(transparent)]
    Sync { source: sync::Error },
    #[snafu(transparent)]
    Local { source: local::Error },
    #[snafu(transparent)]
    Repository { source: artim_core::Error },
    #[snafu(display("failed to resolve Artim configuration"))]
    ConfigLayer {
        source: usage_rs::config::LayerError,
    },
    #[snafu(display("invalid Artim configuration"))]
    ConfigRead {
        source: usage_rs::config::ReadErrors,
    },
    #[snafu(display("could not write {output} to standard output: {source}"))]
    Stdout {
        source: std::io::Error,
        output: &'static str,
    },
    #[snafu(display("could not generate or install shell completions: {source}"))]
    Completion { source: usage_rs::completion::Error },
    #[snafu(display("could not determine the current directory"))]
    CurrentDirectory { source: std::io::Error },
    #[cfg(feature = "s3")]
    #[snafu(display("S3 configuration failed: {source}"))]
    S3 { source: artim_s3::Error },
    #[snafu(display("Hugging Face operation failed: {source}"))]
    HuggingFace { source: artim_huggingface::Error },
    #[snafu(display("ModelScope operation failed: {source}"))]
    ModelScope { source: artim_modelscope::Error },
    #[snafu(display("failed to encode or decode JSON document: {source}"))]
    Document { source: serde_json::Error },
    #[snafu(display("command requires a local registry directory, got {url:?}"))]
    RemoteWriteRegistry { url: String },
    #[cfg(feature = "tui")]
    #[snafu(transparent)]
    Tui { source: tui::Error },
    #[snafu(display("failed to write generated schema to {target}"))]
    SchemaWrite {
        source: std::io::Error,
        target: String,
    },
}

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();
    if let Err(error) = entrypoint().await {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

async fn entrypoint() -> Result<(), Error> {
    let app = App::parse();
    if let Command::Completion(command) = &app.command {
        return command
            .run("artim", &mut std::io::stdout().lock())
            .context(CompletionSnafu);
    }
    if matches!(app.command, Command::Skills(_)) {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(include_bytes!("../skills/artim/SKILL.md"))
            .context(StdoutSnafu {
                output: "the Artim skill",
            })?;
        return stdout.flush().context(StdoutSnafu {
            output: "the Artim skill",
        });
    }
    let settings = load_settings()?;
    let root = app.registry.as_deref().unwrap_or(&settings.registry);
    if let Some(url) = root.to_str() {
        ensure!(!url.contains("://"), RemoteWriteRegistrySnafu { url });
    }
    match app.command {
        Command::Push(args) => sync::push(root, args, &settings).await,
        Command::Pull(args) => sync::pull(root, args, &settings).await,
        #[cfg(feature = "tui")]
        Command::Tui(_) => {
            tui::ensure_terminal()?;
            let files = artim_core::Repository::open(root)?.list()?;
            Ok(tui::run(root.display().to_string(), files)?)
        }
        Command::Schema(args) => {
            let mut bytes = match args.kind {
                SchemaKind::Config => serde_json::to_vec_pretty(&schemars::schema_for!(Settings)),
                SchemaKind::Db => {
                    serde_json::to_vec_pretty(&artim_core::Repository::open(root)?.schema()?)
                }
            }
            .context(DocumentSnafu)?;
            bytes.push(b'\n');
            write_schema(&bytes, args.output.as_deref()).await
        }
        Command::Skills(_) | Command::Completion(_) => unreachable!(),
        command => Ok(local::run(command, root)?),
    }
}

fn load_settings() -> Result<Settings, Error> {
    use usage_rs::config::{EnvLayer, FileLayer, FileScope, Format, Layers, resolve};

    let cwd = std::env::current_dir().context(CurrentDirectorySnafu)?;
    let environment = EnvLayer::from_process();
    let project = FileLayer::find_up(".artim/config.toml", cwd, None, FileScope::Project)
        .as_format(Format::Toml);
    let resolved = resolve(
        Settings::SETTINGS_REGISTRY,
        Layers::new().then(&environment).then(&project),
    )
    .context(ConfigLayerSnafu)?;
    for warning in usage_rs::config::explain::warnings(&resolved) {
        eprintln!("warning: {warning}");
    }
    Settings::read(&resolved).context(ConfigReadSnafu)
}

async fn write_schema(bytes: &[u8], output: Option<&Path>) -> Result<(), Error> {
    if let Some(path) = output {
        tokio::fs::write(path, bytes)
            .await
            .context(SchemaWriteSnafu {
                target: path.display().to_string(),
            })?;
    } else {
        let mut stdout = std::io::stdout().lock();
        stdout.write_all(bytes).context(SchemaWriteSnafu {
            target: "standard output",
        })?;
        stdout.flush().context(SchemaWriteSnafu {
            target: "standard output",
        })?;
    }
    Ok(())
}

fn terminal_upload_progress(backend: &'static str) -> UploadProgress {
    if !std::io::stderr().is_terminal()
        || std::env::var_os("TERM").is_some_and(|term| term == "dumb")
    {
        return UploadProgress::default();
    }
    let line = Mutex::new(UploadLine::default());
    UploadProgress::new(move |event| {
        let Ok(mut line) = line.lock() else {
            return;
        };
        let status = match event {
            UploadEvent::Preparing => "preparing upload".into(),
            UploadEvent::Bytes {
                path,
                completed,
                total,
            } if total > 0 => {
                let percent = completed.min(total).saturating_mul(100) / total;
                if line.last_percent == Some(percent) && line.last_path.as_deref() == path {
                    return;
                }
                if completed < total
                    && line
                        .last_draw
                        .is_some_and(|t| t.elapsed().as_millis() < 100)
                {
                    return;
                }
                line.last_draw = Some(std::time::Instant::now());
                line.last_percent = Some(percent);
                if line.last_path.as_deref() != path {
                    line.last_path = path.map(str::to_owned);
                }
                let filled = (percent / 5) as usize;
                let file = path.map_or_else(String::new, |path| {
                    let name: String = path
                        .rsplit('/')
                        .next()
                        .unwrap_or_default()
                        .chars()
                        .filter(|ch| !ch.is_control())
                        .take(12)
                        .collect();
                    format!(" {name}")
                });
                format!(
                    "[{}{}] {percent:>3}%{file}",
                    "#".repeat(filled),
                    "-".repeat(20 - filled)
                )
            }
            UploadEvent::Bytes { .. } => return,
            UploadEvent::CommittingFiles => "committing uploaded files".into(),
            UploadEvent::Verifying => "verifying files".into(),
            UploadEvent::PublishingHead => "publishing HEAD".into(),
            UploadEvent::Complete => {
                line.clear();
                return;
            }
        };
        if line.status != status {
            let _ = write!(std::io::stderr(), "\r\x1b[2K{backend}: {status}");
            line.status = status;
        }
    })
}

#[derive(Default)]
struct UploadLine {
    last_draw: Option<std::time::Instant>,
    status: String,
    last_percent: Option<u64>,
    last_path: Option<String>,
}

impl UploadLine {
    fn clear(&mut self) {
        if !self.status.is_empty() {
            let _ = write!(std::io::stderr(), "\r\x1b[2K");
            self.status.clear();
        }
        self.last_draw = None;
        self.last_percent = None;
        self.last_path = None;
    }
}

impl Drop for UploadLine {
    fn drop(&mut self) {
        self.clear();
    }
}
