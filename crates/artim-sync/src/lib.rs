//! Offline SQLite file records and an immutable JSONL change log.
mod log;
pub mod protocol;
pub mod store;
mod transfer;
use artim_core::{Algorithm, Artifact, Digest, FileRecord, Inventory, Repository, blake3};
use futures_util::{StreamExt, TryStreamExt, stream};
use protocol::{HEAD, Head, blob_key};
use serde::Serialize;
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::{HashMap, HashSet},
    io,
    path::{Path, PathBuf},
};
use store::lock_exclusive;
pub use store::{LocalStore, ObjectStore, ReadStore};
use tempfile::{NamedTempFile, TempDir};
use tokio::{fs, io::AsyncReadExt};
pub use transfer::{FileDelta, UploadEvent, UploadProgress};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Local { source: artim_core::Error },
    #[snafu(transparent)]
    Protocol { source: protocol::Error },
    #[snafu(transparent)]
    Store { source: store::Error },
    #[snafu(display("{operation} {}: {source}",path.display()))]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    #[snafu(display("invalid JSON in {key}: {source}"))]
    Json {
        key: String,
        source: serde_json::Error,
    },
    #[snafu(display("file change exceeds the 32 MiB segment limit"))]
    TooLarge,
    #[snafu(display("invalid file or inconsistent blob reference {id:?}"))]
    Invalid { id: String },
    #[snafu(display(
        "pull would discard local changes. Sync to a fresh directory or save changes first"
    ))]
    Dirty,
    #[snafu(display("remote history diverged from the last synchronized snapshot"))]
    Diverged,
    #[snafu(display("downloaded blob size mismatch for {id}"))]
    Size { id: String },
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Serialize)]
pub struct Report {
    pub snapshot_id: String,
    pub sequence: u64,
    pub files: usize,
    pub artifacts: usize,
    pub changed_blobs: usize,
}

fn digest(algorithm: Algorithm, text: &str) -> Result<Digest> {
    Digest::parse_hex(algorithm, text).map_err(|_| InvalidSnafu { id: text }.build())
}

/// A synchronization session serializes local transfers for one remote identity.
pub struct Sync {
    cache: LocalStore,
    repo: Repository,
    _lock: std::fs::File,
}

#[derive(Clone, Copy, Debug)]
pub enum Download<'a> {
    All,
    Metadata,
    File(&'a str),
    Artifact(&'a str),
}

impl Sync {
    pub async fn open(root: &Path, identity: &str) -> Result<Self> {
        Self::from_repository(Repository::open(root)?, identity).await
    }

    pub async fn from_repository(repo: Repository, identity: &str) -> Result<Self> {
        let path = repo
            .root()
            .join(".artim-sync")
            .join(format!("v4-{}", blake3(identity.as_bytes())));
        let lock = lock_exclusive(path.join("sync.lock")).await?;
        // A killed publisher may leave hard links to old weights. With
        // sync.lock held, no live export can still own this scratch space.
        let scratch = path.join("exports");
        if let Err(source) = fs::remove_dir_all(&scratch).await
            && source.kind() != io::ErrorKind::NotFound
        {
            return Err(Error::Io {
                operation: "clean abandoned export",
                path: scratch,
                source,
            });
        }
        Ok(Self {
            cache: LocalStore::new(path),
            repo,
            _lock: lock,
        })
    }

    /// Generate a disposable upload tree. Only newly referenced blobs need
    /// links. Content-derived IDs make retries deterministic.
    pub async fn prepare(self) -> Result<Push> {
        let inventory = self.repo.inventory()?;
        inventory.validate()?;
        let rows = &inventory.files;
        let scratch = self.cache.root().join("exports");
        fs::create_dir_all(&scratch).await.context(IoSnafu {
            operation: "create export directory",
            path: &scratch,
        })?;
        let work = tempfile::tempdir_in(&scratch).context(IoSnafu {
            operation: "create export under",
            path: self.cache.root(),
        })?;
        let out = LocalStore::new(work.path());
        let view = log::View::local(&self.cache).await?;
        let mut previous: HashSet<_> = view.rows.values().map(|r| r.blake3.clone()).collect();
        let mut delta = view.append(&self.cache, &out, &inventory).await?;
        let mut added = 0;
        for row in rows {
            if !previous.insert(row.blake3.clone()) {
                continue;
            }
            let hash = digest(Algorithm::Blake3, &row.blake3)?;
            let dest = work.path().join(blob_key(&hash));
            let src = self.repo.blob_path(&row.blake3)?;
            let parent = dest.parent().expect("blob key contains a directory");
            fs::create_dir_all(parent).await.context(IoSnafu {
                operation: "create upload directory",
                path: parent,
            })?;
            ensure!(
                fs::symlink_metadata(&src)
                    .await
                    .context(IoSnafu {
                        operation: "locate local blob",
                        path: &src
                    })?
                    .is_file(),
                InvalidSnafu { id: &row.id }
            );
            if fs::hard_link(&src, &dest).await.is_err() {
                fs::copy(&src, &dest).await.context(IoSnafu {
                    operation: "copy upload source",
                    path: src,
                })?;
            }
            delta.files.insert(
                blob_key(&hash),
                protocol::FileRef {
                    digest: hash,
                    size: row.size as u64,
                },
            );
            added += 1;
        }
        Ok(Push {
            sync: self,
            work,
            delta,
            added,
            count: rows.len(),
            artifacts: inventory.artifacts.len(),
        })
    }

    /// Pull a consistent view. The SQLite transaction checks again for edits
    /// made while the network requests were running.
    pub async fn pull(mut self, source: &dyn ReadStore, mode: Download<'_>) -> Result<Report> {
        let raw = source.get(HEAD).await?;
        let snapshot = Head::decode(&raw)?;
        let mut view = log::View::local(&self.cache).await?;
        let current = self.repo.inventory()?;
        let clean = view.matches(&current);
        view.advance(source, &self.cache, snapshot.clone()).await?;
        ensure!(clean || view.matches(&current), DirtySnafu);
        let next = Inventory {
            files: view.rows.into_values().collect(),
            artifacts: view.artifacts.into_values().collect(),
        };
        next.validate()?;
        let selected: HashSet<&str> = match mode {
            Download::Artifact(id) => {
                let artifact = next
                    .artifacts
                    .iter()
                    .find(|a| a.id == id)
                    .context(InvalidSnafu { id })?;
                artifact.files.iter().map(|f| f.file_id.as_str()).collect()
            }
            Download::File(id) => {
                ensure!(next.files.iter().any(|r| r.id == id), InvalidSnafu { id });
                HashSet::from([id])
            }
            _ => HashSet::new(),
        };
        let required =
            |row: &FileRecord| matches!(mode, Download::All) || selected.contains(row.id.as_str());
        let mut pending = HashMap::new();
        for row in next.files.iter().filter(|r| required(r)) {
            pending.entry(row.blake3.clone()).or_insert(row);
        }
        let repo = &self.repo;
        let downloads: HashMap<_, _> = stream::iter(pending.into_values())
            .map(|row| async move {
                let local = repo.blob_path(&row.blake3)?;
                if fs::try_exists(&local).await.context(IoSnafu {
                    operation: "inspect local blob",
                    path: &local,
                })? {
                    return Ok::<_, Error>(None);
                }
                let key = blob_key(&digest(Algorithm::Blake3, &row.blake3)?);
                let file = NamedTempFile::new_in(repo.root()).context(IoSnafu {
                    operation: "stage download",
                    path: &local,
                })?;
                let mut output = fs::File::from_std(file.reopen().context(IoSnafu {
                    operation: "open temporary file",
                    path: &local,
                })?);
                let n = tokio::io::copy(
                    &mut source.open(&key).await?.take(row.size as u64 + 1),
                    &mut output,
                )
                .await
                .context(IoSnafu {
                    operation: "download blob",
                    path: &local,
                })?;
                ensure!(n == row.size as u64, SizeSnafu { id: &row.id });
                output.sync_all().await.context(IoSnafu {
                    operation: "sync download",
                    path: &local,
                })?;
                drop(output);
                Ok(Some((row.blake3.clone(), file.into_temp_path())))
            })
            .buffer_unordered(4)
            .try_filter_map(|item| async move { Ok(item) })
            .try_collect()
            .await?;
        let changed_blobs = downloads.len();
        self.repo
            .restore_records(&current, &next, downloads, required)?;
        self.cache.put_mutable(HEAD, &raw).await?;
        Ok(Report {
            snapshot_id: snapshot.snapshot_id,
            sequence: snapshot.sequence,
            files: next.files.len(),
            artifacts: next.artifacts.len(),
            changed_blobs,
        })
    }
}

pub struct Push {
    // Drop the disposable tree before releasing the session lock.
    work: TempDir,
    sync: Sync,
    delta: FileDelta,
    added: usize,
    count: usize,
    artifacts: usize,
}

impl Push {
    pub fn root(&self) -> &Path {
        self.work.path()
    }
    /// Persistent state for the current destination, independent of the export tree.
    pub fn state_dir(&self) -> &Path {
        self.sync.cache.root()
    }

    pub fn delta(&self) -> &FileDelta {
        &self.delta
    }
    pub async fn upload(
        self,
        target: &dyn ObjectStore,
        progress: &UploadProgress,
    ) -> Result<Report> {
        // A confirmed no-op requires only a HEAD read. Do not bypass
        // recovery of a lock left behind by an interrupted publisher.
        let recovering = match target.mutation_journal() {
            Some(state) => state.exists("owner").await?,
            None => false,
        };
        if !recovering
            && self.added == 0
            && self
                .sync
                .cache
                .get_versioned(HEAD)
                .await?
                .is_some_and(|(b, _)| b == self.delta.raw)
            && target.get(HEAD).await? == self.delta.raw
        {
            return self.confirm().await;
        }
        self.delta.upload(self.root(), target, progress).await?;
        self.confirm().await
    }
    fn revision_key(&self) -> String {
        format!("revisions/{}", blake3(&self.delta.raw))
    }

    /// A previously verified Hub commit for these exact HEAD bytes.
    /// The caller must resolve the live branch before reusing it.
    pub async fn confirmed_revision(&self) -> Result<Option<String>> {
        Ok(self
            .sync
            .cache
            .get_versioned(&self.revision_key())
            .await?
            .and_then(|(bytes, _)| String::from_utf8(bytes).ok()))
    }

    /// Save the immutable Hub commit returned by a successful publication.
    pub async fn confirm_at(self, revision: &str) -> Result<Report> {
        self.sync
            .cache
            .put_mutable(&self.revision_key(), revision.as_bytes())
            .await?;
        self.confirm().await
    }

    /// Call after the remote publisher has successfully committed HEAD.
    pub async fn confirm(self) -> Result<Report> {
        self.sync.cache.put_mutable(HEAD, &self.delta.raw).await?;
        Ok(Report {
            snapshot_id: self.delta.head.snapshot_id,
            sequence: self.delta.head.sequence,
            files: self.count,
            artifacts: self.artifacts,
            changed_blobs: self.added,
        })
    }
}
