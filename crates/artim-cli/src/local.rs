//! Manage local files. Only explicit push and pull commands contact a remote.
use artim_repository::{Metadata, Repository};
use snafu::{ResultExt, Snafu};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use usage_rs::{Args, Subcommands};

/// Manage local files, query metadata and sync with remote storage
#[derive(Debug, Args)]
pub struct Options {
    #[usage(subcommand)]
    command: Action,
}

#[derive(Debug, Subcommands)]
enum Action {
    Push(super::sync::Push),
    Pull(super::sync::Pull),
    Init(Init),
    Add(Add),
    List(List),
    /// Show a file record and its digests
    Inspect(Id),
    Get(Get),
    Update(Update),
    /// Delete a file record and leave its bytes for GC
    Remove(Id),
    /// Check stored bytes against both digests and size
    Verify(Id),
    Sql(Query),
    Gc(Gc),
}

/// Create an offline repository at PATH or --registry
#[derive(Debug, Args)]
struct Init {
    path: Option<PathBuf>,
}

/// Import a file or read standard input with -
#[derive(Debug, Args)]
struct Add {
    file: PathBuf,
    /// Optional display name
    #[usage(long)]
    name: Option<String>,
    /// JSON object of searchable properties
    #[usage(long)]
    metadata: Option<String>,
    #[usage(long)]
    json: bool,
}

/// List IDs, byte sizes and metadata
#[derive(Debug, Args)]
struct List {
    #[usage(long)]
    json: bool,
}

#[derive(Debug, Args)]
struct Id {
    id: String,
    #[usage(long)]
    json: bool,
}

/// Verify both hashes and copy to a new file
#[derive(Debug, Args)]
struct Get {
    id: String,
    output: PathBuf,
    #[usage(long)]
    json: bool,
}

/// Replace bytes or edit metadata, preserving the ID
#[derive(Debug, Args)]
struct Update {
    id: String,
    /// Replacement file or - for stdin
    #[usage(long)]
    file: Option<PathBuf>,
    /// New display name (empty to clear)
    #[usage(long)]
    name: Option<String>,
    /// JSON Merge Patch object (null removes a key)
    #[usage(long)]
    metadata: Option<String>,
    #[usage(long)]
    json: bool,
}

/// Query the local file_index view with a read-only SELECT
#[derive(Debug, Args)]
struct Query {
    query: String,
    #[usage(long)]
    json: bool,
}

/// Reclaim unreferenced local blobs
#[derive(Debug, Args)]
struct Gc {
    #[usage(long)]
    dry_run: bool,
    #[usage(long)]
    json: bool,
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Repository { source: artim_repository::Error },
    #[snafu(display("open input {}: {source}",path.display()))]
    Input { path: PathBuf, source: io::Error },
    #[snafu(display("--metadata expects a JSON object: {source}"))]
    Metadata { source: serde_json::Error },
    #[snafu(display("encode local command result: {source}"))]
    Encode { source: serde_json::Error },
    #[snafu(display("write local command result: {source}"))]
    Output { source: io::Error },
}

fn input(path: &Path) -> Result<Box<dyn Read>, Error> {
    if path == Path::new("-") {
        return Ok(Box::new(io::stdin().lock()));
    }
    Ok(Box::new(File::open(path).context(InputSnafu { path })?))
}
fn metadata(value: Option<String>) -> Result<Metadata, Error> {
    serde_json::from_str(value.as_deref().unwrap_or("{}")).context(MetadataSnafu)
}

pub async fn run(
    options: Options,
    root: &Path,
    settings: &super::Settings,
) -> Result<(), super::Error> {
    match options.command {
        Action::Push(args) => super::sync::push(root, args, settings).await,
        Action::Pull(args) => super::sync::pull(root, args, settings).await,
        _ => Ok(offline(options, root)?),
    }
}
fn offline(options: Options, root: &Path) -> Result<(), Error> {
    let mut out = io::stdout().lock();
    if let Action::Init(args) = options.command {
        let path = args.path.as_deref().unwrap_or(root);
        Repository::init(path)?;
        return writeln!(out, "initialized {}", path.display()).context(OutputSnafu);
    }
    let mut repo = Repository::open(root)?;
    let (record, json) = match options.command {
        Action::Init(_) | Action::Push(_) | Action::Pull(_) => unreachable!(),
        Action::Add(args) => (
            repo.add(
                input(&args.file)?,
                args.name.as_deref(),
                metadata(args.metadata)?,
            )?,
            args.json,
        ),
        Action::Update(args) => {
            let mut file = args.file.as_deref().map(input).transpose()?;
            (
                repo.update(
                    &args.id,
                    file.as_deref_mut().map(|r| r as &mut dyn Read),
                    args.name.as_deref(),
                    metadata(args.metadata)?,
                )?,
                args.json,
            )
        }
        Action::Inspect(args) => {
            let record = repo.get(&args.id)?;
            if !args.json {
                return writeln!(
                    out,
                    "{}",
                    serde_json::to_string_pretty(&record).context(EncodeSnafu)?
                )
                .context(OutputSnafu);
            }
            (record, true)
        }
        Action::Get(args) => (repo.export(&args.id, args.output)?, args.json),
        Action::Verify(args) => (repo.verify(&args.id)?, args.json),
        Action::Remove(args) => (repo.remove(&args.id)?, args.json),
        Action::List(args) => {
            let records = repo.list()?;
            if args.json {
                return json_line(&mut out, &records);
            }
            writeln!(
                out,
                "ID                                    BYTES  NAME  METADATA"
            )
            .context(OutputSnafu)?;
            for r in records {
                writeln!(
                    out,
                    "{}  {}  {:?}  {}",
                    r.id,
                    r.size,
                    r.name.as_deref().unwrap_or(""),
                    r.metadata
                )
                .context(OutputSnafu)?;
            }
            return Ok(());
        }
        Action::Sql(args) => {
            let result = repo.query(&args.query)?;
            if args.json {
                return json_line(&mut out, &result);
            }
            writeln!(out, "{}", result.columns.join("\t")).context(OutputSnafu)?;
            for row in result.rows {
                writeln!(
                    out,
                    "{}",
                    row.iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join("\t")
                )
                .context(OutputSnafu)?;
            }
            return Ok(());
        }
        Action::Gc(args) => {
            let report = repo.gc(args.dry_run)?;
            if args.json {
                return json_line(&mut out, &report);
            }
            return writeln!(
                out,
                "{} {} blobs ({} bytes)",
                if args.dry_run {
                    "would remove"
                } else {
                    "removed"
                },
                report.blobs,
                report.bytes
            )
            .context(OutputSnafu);
        }
    };
    if json {
        json_line(&mut out, &record)
    } else {
        writeln!(out, "{}", record.id).context(OutputSnafu)
    }
}

pub(super) fn json_line(out: &mut impl Write, value: &impl serde::Serialize) -> Result<(), Error> {
    serde_json::to_writer(&mut *out, value).context(EncodeSnafu)?;
    writeln!(out).context(OutputSnafu)
}
