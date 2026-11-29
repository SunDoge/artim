use crate::{
    Algorithm,
    digest::Hasher,
    registry::{FileRef, blob_key},
};
use async_trait::async_trait;
use snafu::{ResultExt, Snafu};
use std::{
    io,
    path::{Path, PathBuf},
};
use tempfile::TempPath;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub type ByteReader<'a> = dyn AsyncRead + Unpin + Send + 'a;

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
    #[snafu(display("I/O error while {operation} {}", path.display()))]
    Io {
        source: std::io::Error,
        operation: &'static str,
        path: PathBuf,
    },
    #[snafu(display("immutable object already exists with different bytes: {}", path.display()))]
    ImmutableConflict { path: PathBuf },
    #[snafu(display("bytes do not match expected digest and size for {key}"))]
    Integrity { key: String },
    #[snafu(display("remote storage operation {operation} failed for {key}"))]
    Remote {
        source: Box<dyn std::error::Error + Send + Sync>,
        operation: &'static str,
        key: String,
    },
}

#[async_trait]
pub trait ReadStore: Send + Sync + 'static {
    async fn get(&self, key: &str) -> Result<Vec<u8>, Error>;
    async fn exists(&self, key: &str) -> Result<bool, Error>;

    /// Open an object body for incremental reads. The default adapts buffered stores.
    async fn open(&self, key: &str) -> Result<Box<ByteReader<'static>>, Error> {
        Ok(Box::new(io::Cursor::new(self.get(key).await?)))
    }
}

#[async_trait]
pub trait ObjectStore: ReadStore {
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error>;
    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error>;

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
        if bytes.len() as u64 != expected.size || !expected.digest.matches(&bytes) {
            return IntegritySnafu { key }.fail();
        }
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
            if &actual != expected {
                return IntegritySnafu {
                    key: format!("import of {}", expected.digest.tagged()),
                }
                .fail();
            }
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
                if &actual != expected {
                    return ImmutableConflictSnafu { path }.fail();
                }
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
}

#[async_trait]
impl ObjectStore for LocalStore {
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
        if &actual != expected {
            return IntegritySnafu { key }.fail();
        }
        self.install_spooled(key, temporary, expected).await
    }

    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.atomic_write(&self.path(key), bytes).await
    }
}

async fn open_file(path: &Path) -> Result<tokio::fs::File, Error> {
    tokio::fs::File::open(path).await.context(IoSnafu {
        operation: "opening file",
        path,
    })
}
