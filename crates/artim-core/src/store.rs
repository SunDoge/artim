use crate::{
    Algorithm, blake3,
    digest::Hasher,
    registry::{FileRef, blob_key},
};
use async_trait::async_trait;
use snafu::{ResultExt, Snafu, ensure};
use std::{
    io,
    path::{Path, PathBuf},
};
use tempfile::TempPath;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub type ByteReader<'a> = dyn AsyncRead + Unpin + Send + 'a;

/// A lock shared by publication, compaction, and garbage collection.
pub enum MutationLock {
    Local(std::fs::File),
    Conditional(ObjectVersion),
    Journaled(ObjectVersion, std::fs::File),
}

const MUTATION_LOCK: &str = "locks/mutation";
const UNLOCKED: &[u8] = b"unlocked";

pub async fn hash_reader(reader: &mut ByteReader<'_>, algorithm: Algorithm) -> io::Result<FileRef> {
    copy_hashed(reader, &mut tokio::io::sink(), algorithm).await
}

async fn copy_hashed(
    reader: &mut ByteReader<'_>,
    writer: &mut (impl AsyncWrite + Unpin),
    algorithm: Algorithm,
) -> io::Result<FileRef> {
    let mut hasher = Hasher::new(algorithm);
    let mut size = 0;
    let mut buffer = vec![0; 1024 * 1024];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            break;
        }
        let bytes = &buffer[..count];
        writer.write_all(bytes).await?;
        hasher.update(bytes);
        size += count as u64;
    }
    Ok(FileRef {
        digest: hasher.finish(),
        size,
    })
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("found local index at {}. Use artim local or choose a separate registry directory",path.display()))]
    LocalIndex { path: PathBuf },
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
    #[snafu(display("immutable object already exists with different bytes: {}", path.display()))]
    ImmutableConflict { path: PathBuf },
    #[snafu(display("concurrent modification detected for {key}"))]
    CasConflict { key: String },
    #[snafu(display("registry mutation lock {key} is held; retry after the operation finishes"))]
    MutationBusy { key: &'static str },
    #[snafu(display("bytes do not match expected digest and size for {key}"))]
    Integrity { key: String },
    #[snafu(display("remote storage operation {operation} failed for {key}"))]
    Remote {
        source: Box<dyn std::error::Error + Send + Sync>,
        operation: &'static str,
        key: String,
    },
}

/// Opaque version token returned by [`ReadStore::get_versioned`] for CAS updates.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObjectVersion {
    pub e_tag: Option<String>,
    pub version: Option<String>,
}

impl ObjectVersion {
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self {
            e_tag: Some(blake3(bytes).to_string()),
            version: None,
        }
    }
}

/// Precondition for [`ObjectStore::put_mutable_cas`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CasCondition {
    /// Succeed only if the key does not exist yet.
    CreateOnly,
    /// Succeed only if the key currently matches this version token.
    Matches(ObjectVersion),
}

/// Acquire a cross-process exclusive advisory file lock on `path`.
pub async fn lock_exclusive(path: PathBuf) -> Result<std::fs::File, Error> {
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await.context(IoSnafu {
            operation: "creating lock directory",
            path: parent,
        })?;
    }
    let lock_path = path.clone();
    tokio::task::spawn_blocking(move || -> io::Result<std::fs::File> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        file.lock()?;
        Ok(file)
    })
    .await
    .map_err(|source| Error::Io {
        source: io::Error::other(source),
        operation: "joining lock task for",
        path: path.clone(),
    })?
    .context(IoSnafu {
        operation: "locking",
        path,
    })
}

#[async_trait]
pub trait ReadStore: Send + Sync + 'static {
    async fn get(&self, key: &str) -> Result<Vec<u8>, Error>;
    async fn exists(&self, key: &str) -> Result<bool, Error>;

    /// Read an object along with its version token, returning `Ok(None)` if absent.
    async fn get_versioned(&self, key: &str) -> Result<Option<(Vec<u8>, ObjectVersion)>, Error> {
        if !self.exists(key).await? {
            return Ok(None);
        }
        let bytes = self.get(key).await?;
        let version = ObjectVersion::from_bytes(&bytes);
        Ok(Some((bytes, version)))
    }

    /// Open an object body for incremental reads. The default adapts buffered stores.
    async fn open(&self, key: &str) -> Result<Box<ByteReader<'static>>, Error> {
        Ok(Box::new(io::Cursor::new(self.get(key).await?)))
    }
}

/// Metadata for a stored object returned by [`GcStore::list_prefix`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredObject {
    pub key: String,
    pub size: u64,
    pub modified_at: Option<jiff::Timestamp>,
}

/// Optional garbage-collection operations supported by enumerable object stores.
#[async_trait]
pub trait GcStore: ObjectStore {
    /// The local root, if the backend also holds staged writer records.
    fn local_root(&self) -> Option<&Path> {
        None
    }
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<StoredObject>, Error>;
    async fn delete(&self, key: &str) -> Result<(), Error>;
}

#[async_trait]
pub trait ObjectStore: ReadStore {
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error>;
    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error>;

    /// Atomically update a mutable key only if `expected` holds, returning
    /// [`Error::CasConflict`] when a concurrent writer changed the key.
    async fn put_mutable_cas(
        &self,
        key: &str,
        bytes: &[u8],
        expected: &CasCondition,
    ) -> Result<(), Error>;

    /// Local per-destination journal for a restartable single writer.
    fn mutation_journal(&self) -> Option<&LocalStore> {
        None
    }

    /// The conditional lock has no expiry. Expiry would permit an expired
    /// owner to resume deleting while a new owner publishes.
    async fn lock_mutations(&self) -> Result<MutationLock, Error> {
        // Only a process holding the same local advisory lock may resume.
        // Never steal a lock based on elapsed time.
        let journal = self.mutation_journal();
        let guard = match journal {
            Some(state) => Some(lock_exclusive(state.root().join("owner.lock")).await?),
            None => None,
        };
        let condition = match self.get_versioned(MUTATION_LOCK).await? {
            None => CasCondition::CreateOnly,
            Some((bytes, version)) if bytes == UNLOCKED => CasCondition::Matches(version),
            Some((bytes, version)) => {
                if let (Some(state), Some(guard)) = (journal, guard)
                    && let Some((owner, _)) = state.get_versioned("owner").await?
                    && uuid::Uuid::try_parse_ascii(&owner).is_ok()
                    && owner == bytes
                {
                    return Ok(MutationLock::Journaled(version, guard));
                }
                return MutationBusySnafu { key: MUTATION_LOCK }.fail();
            }
        };
        let owner = uuid::Uuid::new_v4().to_string();
        if let Some(state) = journal {
            state.put_mutable("owner", owner.as_bytes()).await?;
        }
        match self
            .put_mutable_cas(MUTATION_LOCK, owner.as_bytes(), &condition)
            .await
        {
            Err(Error::CasConflict { .. }) => {
                return MutationBusySnafu { key: MUTATION_LOCK }.fail();
            }
            result => result?,
        }
        match self.get_versioned(MUTATION_LOCK).await? {
            Some((bytes, version)) if bytes == owner.as_bytes() => Ok(match guard {
                Some(guard) => MutationLock::Journaled(version, guard),
                None => MutationLock::Conditional(version),
            }),
            _ => MutationBusySnafu { key: MUTATION_LOCK }.fail(),
        }
    }

    async fn unlock_mutations(&self, lock: MutationLock) -> Result<(), Error> {
        if let MutationLock::Conditional(version) | MutationLock::Journaled(version, _) = &lock {
            self.put_mutable_cas(
                MUTATION_LOCK,
                UNLOCKED,
                &CasCondition::Matches(version.clone()),
            )
            .await?;
            if let Some(state) = self.mutation_journal() {
                state.delete("owner").await?;
            }
        }
        Ok(())
    }

    /// Store a stream only if it matches its expected digest and size.
    /// Buffered stores may use this default implementation.
    async fn put_immutable_stream(
        &self,
        key: &str,
        reader: &mut ByteReader<'_>,
        expected: &FileRef,
    ) -> Result<(), Error> {
        let mut bytes = Vec::new();
        reader
            .take(expected.size.saturating_add(1))
            .read_to_end(&mut bytes)
            .await
            .context(IoSnafu {
                operation: "reading source stream",
                path: key,
            })?;
        ensure!(
            bytes.len() as u64 == expected.size && expected.digest.matches(&bytes),
            IntegritySnafu { key }
        );
        self.put_immutable(key, &bytes).await
    }
}

#[derive(Clone, Debug)]
pub struct LocalStore {
    root: PathBuf,
}

impl LocalStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    fn path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    /// A snapshot sweep would treat offline files as unreferenced blobs.
    pub async fn check_registry_root(&self) -> Result<(), Error> {
        let path = self.path("index.sqlite");
        ensure!(
            !tokio::fs::try_exists(&path).await.context(IoSnafu {
                operation: "checking for a local file index",
                path: &path
            })?,
            LocalIndexSnafu { path }
        );
        Ok(())
    }

    pub async fn import_blob(
        &self,
        reader: &mut ByteReader<'_>,
        expected: Option<&FileRef>,
    ) -> Result<FileRef, Error> {
        let limit = expected.map_or(u64::MAX, |reference| reference.size.saturating_add(1));
        let mut bounded = reader.take(limit);
        let (temp, reference) = self
            .spool("blobs/.import", &mut bounded, Algorithm::Blake3)
            .await?;
        if let Some(expected) = expected {
            let actual = if expected.digest.algorithm() == Algorithm::Blake3 {
                reference.clone()
            } else {
                let mut file = open_file(temp.as_ref()).await?;
                hash_reader(&mut file, expected.digest.algorithm())
                    .await
                    .context(IoSnafu {
                        operation: "verifying imported blob",
                        path: &*temp,
                    })?
            };
            ensure!(
                &actual == expected,
                IntegritySnafu {
                    key: format!("import of {}", expected.digest.tagged()),
                }
            );
        }
        self.install_spooled(&blob_key(&reference.digest), temp, &reference)
            .await?;
        Ok(reference)
    }

    async fn spool(
        &self,
        key: &str,
        reader: &mut ByteReader<'_>,
        algorithm: Algorithm,
    ) -> Result<(TempPath, FileRef), Error> {
        let path = self.path(key);
        let parent = path.parent().unwrap_or(&self.root);
        tokio::fs::create_dir_all(parent).await.context(IoSnafu {
            operation: "creating directory",
            path: parent,
        })?;
        let (file, temporary) = tempfile::Builder::new()
            .prefix(".artim-stream-")
            .tempfile_in(parent)
            .context(IoSnafu {
                operation: "creating temporary object",
                path: parent,
            })?
            .into_parts();
        let mut file = tokio::fs::File::from_std(file);
        let reference = copy_hashed(reader, &mut file, algorithm)
            .await
            .context(IoSnafu {
                operation: "streaming temporary object for",
                path: &path,
            })?;
        file.sync_all().await.context(IoSnafu {
            operation: "syncing temporary object for",
            path: &path,
        })?;
        drop(file);
        Ok((temporary, reference))
    }

    async fn install_spooled(
        &self,
        key: &str,
        temporary: TempPath,
        expected: &FileRef,
    ) -> Result<(), Error> {
        let path = self.path(key);
        let parent = path.parent().unwrap_or(&self.root);
        tokio::fs::create_dir_all(parent).await.context(IoSnafu {
            operation: "creating object directory",
            path: parent,
        })?;
        let link = tokio::fs::hard_link(&temporary, &path).await;
        match link {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let mut existing = open_file(&path).await?;
                let actual = hash_reader(&mut existing, expected.digest.algorithm())
                    .await
                    .context(IoSnafu {
                        operation: "verifying existing immutable object",
                        path: &path,
                    })?;
                ensure!(&actual == expected, ImmutableConflictSnafu { path });
                Ok(())
            }
            Err(source) => Err(Error::Io {
                operation: "installing immutable object",
                path,
                source,
            }),
        }
    }

    async fn atomic_write(&self, path: &Path, bytes: &[u8]) -> Result<(), Error> {
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await.context(IoSnafu {
                operation: "creating directory",
                path: parent,
            })?;
        }
        let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        let mut file = tokio::fs::File::create(&tmp).await.context(IoSnafu {
            operation: "creating temporary file",
            path: &tmp,
        })?;
        file.write_all(bytes).await.context(IoSnafu {
            operation: "writing temporary file",
            path: &tmp,
        })?;
        file.sync_all().await.context(IoSnafu {
            operation: "syncing temporary file",
            path: &tmp,
        })?;
        drop(file);
        tokio::fs::rename(&tmp, path).await.context(IoSnafu {
            operation: "replacing file",
            path,
        })?;
        Ok(())
    }
}

#[async_trait]
impl ReadStore for LocalStore {
    async fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        let path = self.path(key);
        tokio::fs::read(&path).await.context(IoSnafu {
            operation: "reading",
            path,
        })
    }

    async fn open(&self, key: &str) -> Result<Box<ByteReader<'static>>, Error> {
        Ok(Box::new(open_file(&self.path(key)).await?))
    }

    async fn exists(&self, key: &str) -> Result<bool, Error> {
        let path = self.path(key);
        tokio::fs::try_exists(&path).await.context(IoSnafu {
            operation: "checking existence",
            path,
        })
    }

    async fn get_versioned(&self, key: &str) -> Result<Option<(Vec<u8>, ObjectVersion)>, Error> {
        let path = self.path(key);
        match tokio::fs::read(&path).await {
            Ok(bytes) => {
                let version = ObjectVersion::from_bytes(&bytes);
                Ok(Some((bytes, version)))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(source) => Err(Error::Io {
                operation: "reading",
                path,
                source,
            }),
        }
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn lock_mutations(&self) -> Result<MutationLock, Error> {
        self.check_registry_root().await?;
        lock_exclusive(self.root.join("staging").join(".publish.lock"))
            .await
            .map(MutationLock::Local)
    }
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        let path = self.path(key);
        if tokio::fs::try_exists(&path).await.context(IoSnafu {
            operation: "checking existence",
            path: &path,
        })? {
            let current = tokio::fs::read(&path).await.context(IoSnafu {
                operation: "reading existing immutable object",
                path: &path,
            })?;
            return if current == bytes {
                Ok(())
            } else {
                ImmutableConflictSnafu { path }.fail()
            };
        }
        self.atomic_write(&path, bytes).await
    }

    async fn put_immutable_stream(
        &self,
        key: &str,
        reader: &mut ByteReader<'_>,
        expected: &FileRef,
    ) -> Result<(), Error> {
        let mut bounded = reader.take(expected.size.saturating_add(1));
        let (temporary, actual) = self
            .spool(key, &mut bounded, expected.digest.algorithm())
            .await?;
        ensure!(&actual == expected, IntegritySnafu { key });
        self.install_spooled(key, temporary, expected).await
    }

    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.atomic_write(&self.path(key), bytes).await
    }

    async fn put_mutable_cas(
        &self,
        key: &str,
        bytes: &[u8],
        expected: &CasCondition,
    ) -> Result<(), Error> {
        let path = self.path(key);
        let lock_path = cas_lock_path(&path, &self.root);
        let _guard = lock_exclusive(lock_path).await?;
        let current = match tokio::fs::read(&path).await {
            Ok(current) => Some(ObjectVersion::from_bytes(&current)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(source) => {
                return Err(Error::Io {
                    operation: "reading current mutable object for CAS",
                    path,
                    source,
                });
            }
        };
        let matches = match (expected, current.as_ref()) {
            (CasCondition::CreateOnly, None) => true,
            (CasCondition::Matches(expected_version), Some(actual_version)) => {
                actual_version == expected_version
            }
            _ => false,
        };
        ensure!(matches, CasConflictSnafu { key });
        self.atomic_write(&path, bytes).await
    }
}

fn cas_lock_path(path: &Path, root: &Path) -> PathBuf {
    let parent = path.parent().unwrap_or(root);
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("object");
    parent.join(format!(".{name}.lock"))
}

#[async_trait]
impl GcStore for LocalStore {
    fn local_root(&self) -> Option<&Path> {
        Some(&self.root)
    }

    async fn list_prefix(&self, prefix: &str) -> Result<Vec<StoredObject>, Error> {
        let base = self.path(prefix);
        match tokio::fs::metadata(&base).await {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Ok(Vec::new()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(source) => {
                return Err(Error::Io {
                    operation: "listing directory",
                    path: base,
                    source,
                });
            }
        }
        let mut stack = vec![base];
        let mut objects = Vec::new();
        while let Some(dir) = stack.pop() {
            let mut entries = tokio::fs::read_dir(&dir).await.context(IoSnafu {
                operation: "reading directory",
                path: &dir,
            })?;
            while let Some(entry) = entries.next_entry().await.context(IoSnafu {
                operation: "iterating directory",
                path: &dir,
            })? {
                let name = entry.file_name();
                if name.to_string_lossy().starts_with('.') {
                    continue;
                }
                let path = entry.path();
                let meta = tokio::fs::symlink_metadata(&path).await.context(IoSnafu {
                    operation: "reading metadata",
                    path: &path,
                })?;
                if meta.is_dir() {
                    stack.push(path);
                } else if meta.is_file() {
                    let relative = path.strip_prefix(&self.root).map_err(|_| Error::Io {
                        source: io::Error::other("listed path escaped store root"),
                        operation: "normalizing key",
                        path: path.clone(),
                    })?;
                    let key = relative
                        .components()
                        .map(|component| component.as_os_str().to_string_lossy())
                        .collect::<Vec<_>>()
                        .join("/");
                    let modified_at = meta
                        .modified()
                        .ok()
                        .and_then(|time| jiff::Timestamp::try_from(time).ok());
                    objects.push(StoredObject {
                        key,
                        size: meta.len(),
                        modified_at,
                    });
                }
            }
        }
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(objects)
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        let path = self.path(key);
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(source) => Err(Error::Io {
                operation: "deleting",
                path,
                source,
            }),
        }
    }
}

async fn open_file(path: &Path) -> Result<tokio::fs::File, Error> {
    tokio::fs::File::open(path).await.context(IoSnafu {
        operation: "opening file",
        path,
    })
}
