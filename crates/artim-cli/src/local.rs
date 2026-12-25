//! Manage local files. Only explicit push and pull commands contact a remote.
use super::Command;
use artim::{Member, Metadata, Repository};
use snafu::{ResultExt, Snafu};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use usage_rs::Args;

/// Create an offline repository at PATH or --registry
#[derive(Debug, Args)]
pub(super) struct Init {
    path: Option<PathBuf>,
}

/// Import a file or read standard input with -
#[derive(Debug, Args)]
pub(super) struct Add {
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

/// Create an artifact from ROLE=FILE_ID members, or replace membership with --id
#[derive(Debug, Args)]
pub(super) struct Bundle {
    members: Vec<String>,
    /// Existing artifact ID to edit
    #[usage(long)]
    id: Option<String>,
    /// Searchable JSON object (merge patch when editing)
    #[usage(long)]
    metadata: Option<String>,
    #[usage(long)]
    json: bool,
}

/// List IDs, byte sizes and metadata
#[derive(Debug, Args)]
pub(super) struct List {
    #[usage(long)]
    json: bool,
}

#[derive(Debug, Args)]
pub(super) struct Id {
    id: String,
    #[usage(long)]
    json: bool,
}

/// Verify both hashes and copy to a new file
#[derive(Debug, Args)]
pub(super) struct Get {
    id: String,
    output: PathBuf,
    #[usage(long)]
    json: bool,
}

/// Replace bytes or edit metadata, preserving the ID
#[derive(Debug, Args)]
pub(super) struct Update {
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
pub(super) struct Query {
    query: String,
    #[usage(long)]
    json: bool,
}

/// Reclaim unreferenced local blobs
#[derive(Debug, Args)]
pub(super) struct Gc {
    #[usage(long)]
    dry_run: bool,
    #[usage(long)]
    json: bool,
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("expected ROLE=FILE_ID, got {member:?}"))]
    MemberSyntax { member: String },
    #[snafu(transparent)]
    Repository { source: artim::RepositoryError },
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

pub(super) fn run(command: Command, root: &Path) -> Result<(), Error> {
    let mut out = io::stdout().lock();
    if let Command::Init(args) = command {
        let path = args.path.as_deref().unwrap_or(root);
        Repository::init(path)?;
        return writeln!(out, "initialized {}", path.display()).context(OutputSnafu);
    }
    let mut repo = Repository::open(root)?;
    let (record, json) = match command {
        Command::Bundle(args) => {
            let files = args
                .members
                .iter()
                .map(|member| {
                    let Some((role, id)) = member.split_once('=') else {
                        return MemberSyntaxSnafu { member }.fail();
                    };
                    Ok(Member::new(role, id))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            let meta = metadata(args.metadata)?;
            let item = match args.id {
                Some(id) => {
                    repo.update_artifact(&id, meta, (!files.is_empty()).then_some(files))?
                }
                None => repo.create_artifact(meta, files)?,
            };
            return artifact_output(&mut out, &item, args.json);
        }
        Command::Artifacts(args) => {
            let artifacts = repo.artifacts()?;
            if args.json {
                return json_line(&mut out, &artifacts);
            }
            writeln!(out, "ID  FILES  METADATA").context(OutputSnafu)?;
            for a in artifacts {
                writeln!(out, "{}  {}  {}", a.id, a.files.len(), a.metadata)
                    .context(OutputSnafu)?;
            }
            return Ok(());
        }
        Command::Inspect(args) if args.id.starts_with("art_") => {
            let item = repo.artifact(&args.id)?;
            if args.json {
                return json_line(&mut out, &item);
            }
            return writeln!(
                out,
                "{}",
                serde_json::to_string_pretty(&item).context(EncodeSnafu)?
            )
            .context(OutputSnafu);
        }
        Command::Remove(args) if args.id.starts_with("art_") => {
            return artifact_output(&mut out, &repo.remove_artifact(&args.id)?, args.json);
        }
        Command::Add(args) => (
            repo.add(
                input(&args.file)?,
                args.name.as_deref(),
                metadata(args.metadata)?,
            )?,
            args.json,
        ),
        Command::Update(args) => {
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
        Command::Inspect(args) => {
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
        Command::Get(args) => (repo.export(&args.id, args.output)?, args.json),
        Command::Verify(args) => (repo.verify(&args.id)?, args.json),
        Command::Remove(args) => (repo.remove(&args.id)?, args.json),
        Command::List(args) => {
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
        Command::Sql(args) => {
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
        Command::Gc(args) => {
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
        Command::Init(_)
        | Command::Push(_)
        | Command::Pull(_)
        | Command::Skills(_)
        | Command::Schema(_)
        | Command::Completion(_) => unreachable!(),
        #[cfg(feature = "tui")]
        Command::Tui(_) => unreachable!(),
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

fn artifact_output(out: &mut impl Write, item: &artim::Artifact, json: bool) -> Result<(), Error> {
    if json {
        json_line(out, item)
    } else {
        writeln!(out, "{}", item.id).context(OutputSnafu)
    }
}
