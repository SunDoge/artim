//! Offline file repository. SQLite owns logical records and references.
//! Content is immutable and is installed before committing a reference.
mod artifact;
pub mod blob;
mod convenience;
pub use artifact::{Artifact, Inventory, Member};
pub use rusqlite::params;
pub mod digest;
pub use digest::{Algorithm, Digest, blake3, sha256};
mod query;
pub use query::{Column, DatabaseSchema, QueryResult, TableSchema};

use blob::{Content, Staged};
use rusqlite::{Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

pub type Metadata = Map<String, Value>;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Blob { source: blob::Error },
    #[snafu(display("{operation} {}: {source}",path.display()))]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    #[snafu(display("open SQLite index {}: {source}",path.display()))]
    Open {
        path: PathBuf,
        source: rusqlite::Error,
    },
    #[snafu(context(false), display("local file index operation failed: {source}"))]
    Sql { source: rusqlite::Error },
    #[snafu(display("expected an Artim local index (versions 1 through 3) at {}",path.display()))]
    Format { path: PathBuf },
    #[snafu(display("refusing to initialize over existing repository data at {}",path.display()))]
    Occupied { path: PathBuf },
    #[snafu(display("unknown local file ID {id:?}"))]
    Missing { id: String },
    #[snafu(display("inconsistent stored digest or size for {hash}"))]
    Conflict { hash: String },
    #[snafu(display("provide new content, a name or metadata for the update"))]
    EmptyUpdate,
    #[snafu(display("unknown artifact ID {id:?}"))]
    MissingArtifact { id: String },
    #[snafu(display("invalid artifact {id}: {reason}"))]
    InvalidArtifact { id: String, reason: &'static str },
    #[snafu(display("file {id} belongs to artifact {owner}, remove it from the artifact first"))]
    InUse { id: String, owner: String },
    #[snafu(display("local records changed during sync, retry against the current state"))]
    ConcurrentEdit,
    #[snafu(display("invalid remote file record {id:?}"))]
    InvalidRecord { id: String },
    #[snafu(display("decode metadata for file {id}: {source}"))]
    DecodeMetadata {
        id: String,
        source: serde_json::Error,
    },
    #[snafu(display("metadata must serialize to a JSON object: {source}"))]
    Metadata { source: serde_json::Error },
    #[snafu(display("expected one read-only SQL query"))]
    ReadOnly,
    #[snafu(display("use hex() for binary SQL columns"))]
    Binary,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FileRecord {
    pub id: String,
    pub name: Option<String>,
    pub metadata: Value,
    pub blake3: String,
    pub sha256: String,
    pub size: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl FileRecord {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            uuid::Uuid::parse_str(&self.id).is_ok()
                && self.metadata.is_object()
                && blob::valid_hash(&self.blake3)
                && blob::valid_hash(&self.sha256)
                && self.size >= 0
                && self.created_at.parse::<jiff::Timestamp>().is_ok()
                && self.updated_at.parse::<jiff::Timestamp>().is_ok(),
            InvalidRecordSnafu { id: &self.id }
        );
        Ok(())
    }
    fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get("id")?,
            name: row.get("name")?,
            metadata: row.get("metadata")?,
            blake3: row.get("blake3")?,
            sha256: row.get("sha256")?,
            size: row.get("size")?,
            created_at: row.get("created_at")?,
            updated_at: row.get("updated_at")?,
        })
    }
    fn content(&self) -> Content {
        Content {
            blake3: self.blake3.clone(),
            sha256: self.sha256.clone(),
            size: self.size,
        }
    }
}

#[derive(Default, Debug, Serialize, PartialEq)]
pub struct GcReport {
    pub blobs: u64,
    pub bytes: u64,
    pub dry_run: bool,
}

pub struct Repository {
    root: PathBuf,
    db: Connection,
}

fn lookup(db: &Connection, id: &str) -> Result<FileRecord> {
    db.query_row(
        "SELECT * FROM file_index WHERE id=?",
        [id],
        FileRecord::decode,
    )
    .optional()?
    .context(MissingSnafu { id })
}

fn register(root: &Path, db: &Connection, staged: Staged) -> Result<String> {
    register_content(db, &staged.content)?;
    let hash = staged.content.blake3.clone();
    staged.install(root)?;
    Ok(hash)
}

fn register_content(db: &Connection, c: &Content) -> Result<()> {
    let hash = c.blake3.clone();
    db.execute(
        "INSERT INTO blobs(blake3,sha256,size) VALUES(?,?,?) ON CONFLICT(blake3) DO NOTHING",
        params![hash, c.sha256, c.size],
    )?;
    ensure!(
        db.query_row(
            "SELECT sha256=? AND size=? FROM blobs WHERE blake3=?",
            params![c.sha256, c.size, hash],
            |r| r.get::<_, bool>(0)
        )?,
        ConflictSnafu { hash }
    );
    Ok(())
}

impl Repository {
    /// Create a fresh local repository, without touching a published registry.
    pub fn init(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        fs::create_dir_all(root).context(IoSnafu {
            operation: "create repository",
            path: root,
        })?;
        let index = root.join("index.sqlite");
        for path in [
            &index,
            &root.join("HEAD"),
            &root.join("staging"),
            &root.join("blobs"),
        ] {
            ensure!(
                !path.try_exists().context(IoSnafu {
                    operation: "check",
                    path
                })?,
                OccupiedSnafu { path }
            );
        }
        let file = NamedTempFile::new_in(root).context(IoSnafu {
            operation: "initialize index in",
            path: root,
        })?;
        let db = Connection::open(file.path()).context(OpenSnafu { path: &index })?;
        db.execute_batch(include_str!("../migrations/001.sql"))?;
        drop(db);
        let dir = root.join("blobs");
        fs::create_dir(&dir).context(IoSnafu {
            operation: "create blob directory",
            path: &dir,
        })?;
        file.persist_noclobber(&index)
            .map_err(|e| e.error)
            .context(IoSnafu {
                operation: "install index",
                path: &index,
            })?;
        Self::open(root)
    }

    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().canonicalize().context(IoSnafu {
            operation: "resolve repository",
            path: root.as_ref(),
        })?;
        let path = root.join("index.sqlite");
        ensure!(
            fs::symlink_metadata(&path)
                .context(IoSnafu {
                    operation: "inspect local index",
                    path: &path
                })?
                .is_file(),
            FormatSnafu { path: &path }
        );
        let mut db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .context(OpenSnafu { path: &path })?;
        db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA foreign_keys=ON;")?;
        let pragma = |key| db.pragma_query_value(None, key, |row| row.get::<_, i64>(0));
        let version = pragma("user_version")?;
        ensure!(
            pragma("application_id")? == 0x4152544d && matches!(version, 1..=3),
            FormatSnafu { path }
        );
        blob::directory(&root.join("blobs"))?;
        if version < 3 {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let current =
                tx.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))?;
            ensure!(matches!(current, 1..=3), FormatSnafu { path: &path });
            if current < 3 {
                tx.execute_batch(include_str!("../migrations/003.sql"))?;
                if current == 2 {
                    tx.execute_batch(include_str!("../migrations/from_dependencies.sql"))?;
                }
            }
            tx.commit()?;
        }
        Ok(Self { root, db })
    }

    /// No original path is persisted. Repeated content shares one physical blob.
    pub fn add(
        &mut self,
        input: impl Read,
        name: Option<&str>,
        metadata: Metadata,
    ) -> Result<FileRecord> {
        let staged = Staged::new(&self.root, input)?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let hash = register(&self.root, &tx, staged)?;
        let id = uuid::Uuid::new_v4().to_string();
        let now = jiff::Timestamp::now().to_string();
        tx.execute(
            "INSERT INTO files(id,name,metadata,blake3,created_at,updated_at)
             VALUES(?1,?2,?3,?4,?5,?5)",
            params![
                id,
                name.filter(|s| !s.is_empty()),
                Value::Object(metadata),
                hash,
                now
            ],
        )?;
        let record = lookup(&tx, &id)?;
        tx.commit()?;
        Ok(record)
    }

    /// Apply a JSON Merge Patch and optionally replace the bytes in one transaction.
    /// An empty name clears the display name.
    pub fn update(
        &mut self,
        id: &str,
        input: Option<&mut dyn Read>,
        name: Option<&str>,
        patch: Metadata,
    ) -> Result<FileRecord> {
        ensure!(
            input.is_some() || name.is_some() || !patch.is_empty(),
            EmptyUpdateSnafu
        );
        if input.is_some() {
            self.get(id)?;
        }
        let staged = input.map(|r| Staged::new(&self.root, r)).transpose()?;
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = lookup(&tx, id)?;
        let hash = match staged {
            Some(s) => register(&self.root, &tx, s)?,
            None => old.blake3,
        };
        tx.execute(
            "UPDATE files SET name=NULLIF(coalesce(?1,name),''),metadata=json_patch(metadata,?2),
                        blake3=?3,updated_at=?4 WHERE id=?5",
            params![
                name,
                Value::Object(patch),
                hash,
                jiff::Timestamp::now().to_string(),
                id
            ],
        )?;
        let record = lookup(&tx, id)?;
        tx.commit()?;
        Ok(record)
    }

    pub fn get(&self, id: &str) -> Result<FileRecord> {
        lookup(&self.db, id)
    }

    pub fn list(&self) -> Result<Vec<FileRecord>> {
        records(&self.db)
    }

    pub fn verify(&self, id: &str) -> Result<FileRecord> {
        let record = self.get(id)?;
        record.content().copy_verified(&self.root, io::sink())?;
        Ok(record)
    }

    /// Write only verified content to a fresh destination, never overwrite.
    pub fn export(&self, id: &str, dest: impl AsRef<Path>) -> Result<FileRecord> {
        let record = self.get(id)?;
        let dest = dest.as_ref();
        let dir = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = dir.canonicalize().context(IoSnafu {
            operation: "resolve output directory",
            path: dir,
        })?;
        ensure!(
            !parent.starts_with(self.root.join("blobs")),
            OccupiedSnafu { path: dest }
        );
        let mut out = NamedTempFile::new_in(&parent).context(IoSnafu {
            operation: "stage export",
            path: dest,
        })?;
        record.content().copy_verified(&self.root, &mut out)?;
        out.persist_noclobber(dest)
            .map_err(|e| e.error)
            .context(IoSnafu {
                operation: "export file",
                path: dest,
            })?;
        Ok(record)
    }

    pub fn remove(&mut self, id: &str) -> Result<FileRecord> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let record = lookup(&tx, id)?;
        if let Some(owner) = tx
            .query_row(
                "SELECT artifact_id FROM artifact_files WHERE file_id=? LIMIT 1",
                [id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        {
            return InUseSnafu { id, owner }.fail();
        }
        tx.execute("DELETE FROM files WHERE id=?", [id])?;
        tx.commit()?;
        Ok(record)
    }
}

impl Repository {
    /// Reclaim only unreferenced content in canonical digest paths. Holding the
    /// write lock from scan through unlink prevents concurrent installs.
    pub fn gc(&mut self, dry_run: bool) -> Result<GcReport> {
        let mut report = GcReport {
            dry_run,
            ..Default::default()
        };
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let dir = self.root.join("blobs");
        blob::directory(&dir)?;
        let mut referenced = tx.prepare("SELECT EXISTS(SELECT 1 FROM files WHERE blake3=?)")?;
        for shard in entries(&dir)? {
            let shard = shard.context(IoSnafu {
                operation: "scan",
                path: &dir,
            })?;
            let prefix = shard.file_name();
            let Some(prefix) = prefix.to_str() else {
                continue;
            };
            if prefix.len() != 2
                || !shard
                    .file_type()
                    .context(IoSnafu {
                        operation: "inspect shard",
                        path: shard.path(),
                    })?
                    .is_dir()
            {
                continue;
            }
            for entry in entries(&shard.path())? {
                let entry = entry.context(IoSnafu {
                    operation: "scan",
                    path: shard.path(),
                })?;
                let name = entry.file_name();
                let Some(hash) = name.to_str() else {
                    continue;
                };
                if !blob::valid_hash(hash)
                    || !hash.starts_with(prefix)
                    || referenced.query_row([hash], |row| row.get::<_, bool>(0))?
                {
                    continue;
                }
                let path = entry.path();
                let info = fs::symlink_metadata(&path).context(IoSnafu {
                    operation: "inspect orphan",
                    path: &path,
                })?;
                if !info.is_file() {
                    continue;
                }
                if !dry_run {
                    fs::remove_file(&path).context(IoSnafu {
                        operation: "remove orphan",
                        path: &path,
                    })?;
                }
                report.blobs += 1;
                report.bytes += info.len();
            }
        }
        drop(referenced);
        if !dry_run {
            tx.execute("DELETE FROM blobs WHERE NOT EXISTS(SELECT 1 FROM files WHERE files.blake3=blobs.blake3)",[])?;
        }
        tx.commit()?;
        Ok(report)
    }
}

fn entries(path: &Path) -> Result<fs::ReadDir> {
    fs::read_dir(path).context(IoSnafu {
        operation: "list",
        path,
    })
}

fn records(db: &Connection) -> Result<Vec<FileRecord>> {
    let mut stmt = db.prepare("SELECT * FROM file_index ORDER BY created_at,id")?;
    Ok(stmt
        .query_map([], FileRecord::decode)?
        .collect::<rusqlite::Result<_>>()?)
}

impl Repository {
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Resolve a storage key without treating user metadata as a path.
    pub fn blob_path(&self, hash: &str) -> Result<PathBuf> {
        Ok(blob::path(&self.root, hash)?)
    }

    /// Apply a verified catalog in a single transaction. Downloaded temporary
    /// files must be on the repository filesystem. Missing content is permitted
    /// for a metadata-only checkout and can be supplied by a later sync.
    pub fn restore_records(
        &mut self,
        expected: &Inventory,
        next: &Inventory,
        mut downloads: std::collections::HashMap<String, tempfile::TempPath>,
        required: impl Fn(&FileRecord) -> bool,
    ) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(artifact::inventory(&tx)? == *expected, ConcurrentEditSnafu);
        next.validate()?;
        let mut old: std::collections::HashMap<_, _> =
            expected.files.iter().map(|row| (&row.id, row)).collect();
        let required_hashes: std::collections::HashSet<_> = next
            .files
            .iter()
            .filter(|row| required(row))
            .map(|row| &row.blake3)
            .collect();
        let mut seen = std::collections::HashMap::new();
        for row in &next.files {
            row.validate()?;
            if let Some(previous) = seen.insert(&row.blake3, (&row.sha256, row.size)) {
                ensure!(
                    previous == (&row.sha256, row.size),
                    ConflictSnafu { hash: &row.blake3 }
                );
            } else {
                let content = row.content();
                register_content(&tx, &content)?;
                if let Some(file) = downloads.remove(&row.blake3) {
                    Staged::verified(file, content)?.install(&self.root)?;
                } else if required_hashes.contains(&row.blake3) {
                    content.copy_verified(&self.root, io::sink())?;
                }
            }
            if old.remove(&row.id) != Some(row) {
                tx.execute("INSERT INTO files(id,name,metadata,blake3,created_at,updated_at) VALUES(?,?,?,?,?,?)
                    ON CONFLICT(id) DO UPDATE SET name=excluded.name,metadata=excluded.metadata,
                    blake3=excluded.blake3,created_at=excluded.created_at,updated_at=excluded.updated_at",
                    params![row.id,row.name,row.metadata,row.blake3,row.created_at,row.updated_at])?;
            }
        }
        artifact::restore(&tx, &expected.artifacts, &next.artifacts)?;
        for id in old.keys() {
            tx.execute("DELETE FROM files WHERE id=?", [id])?;
        }
        tx.commit()?;
        Ok(())
    }
}
