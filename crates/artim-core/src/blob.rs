//! Stream into a private temporary file before taking the SQLite writer lock.
use sha2::{Digest, Sha256};
use snafu::{ResultExt, Snafu, ensure};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("{operation} {}: {source}",path.display()))]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    #[snafu(display("size or content digest mismatch for {}",path.display()))]
    Integrity { path: PathBuf },
    #[snafu(display("unsafe blob path {}",path.display()))]
    UnsafePath { path: PathBuf },
}

type Result<T> = std::result::Result<T, Error>;

pub(crate) fn directory(path: &Path) -> Result<()> {
    let info = fs::symlink_metadata(path).context(IoSnafu {
        operation: "inspect directory",
        path,
    })?;
    ensure!(info.is_dir(), UnsafePathSnafu { path });
    Ok(())
}

pub(crate) fn path(root: &Path, hash: &str) -> Result<PathBuf> {
    ensure!(valid_hash(hash), UnsafePathSnafu { path: root });
    let blobs = root.join("blobs");
    directory(&blobs)?;
    let dir = blobs.join(&hash[..2]);
    if dir.try_exists().context(IoSnafu {
        operation: "inspect shard",
        path: &dir,
    })? {
        directory(&dir)?;
    }
    Ok(dir.join(hash))
}

pub(crate) fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(PartialEq)]
pub(crate) struct Content {
    pub blake3: String,
    pub sha256: String,
    pub size: i64,
}

fn transfer(mut input: impl Read, mut output: impl Write, path: &Path) -> Result<Content> {
    let mut b3 = blake3::Hasher::new();
    let mut sha = Sha256::new();
    let mut size = 0;
    let mut buffer = vec![0; 256 * 1024];
    loop {
        let n = match input.read(&mut buffer) {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            r => r.context(IoSnafu {
                operation: "read input for",
                path,
            })?,
        };
        if n == 0 {
            break;
        }
        let bytes = &buffer[..n];
        output.write_all(bytes).context(IoSnafu {
            operation: "write file for",
            path,
        })?;
        b3.update(bytes);
        sha.update(bytes);
        size += n as i64;
    }
    Ok(Content {
        blake3: b3.finalize().to_string(),
        sha256: hex::encode(sha.finalize()),
        size,
    })
}

impl Content {
    pub fn copy_verified(&self, root: &Path, output: impl Write) -> Result<()> {
        let source = path(root, &self.blake3)?;
        ensure!(
            fs::symlink_metadata(&source)
                .context(IoSnafu {
                    operation: "inspect blob",
                    path: &source
                })?
                .is_file(),
            UnsafePathSnafu { path: &source }
        );
        let input = File::open(&source).context(IoSnafu {
            operation: "open blob",
            path: &source,
        })?;
        ensure!(
            transfer(input, output, &source)? == *self,
            IntegritySnafu { path: source }
        );
        Ok(())
    }
}

pub(crate) struct Staged {
    pub content: Content,
    file: NamedTempFile,
}
impl Staged {
    pub fn verified(file: tempfile::TempPath, content: Content) -> Result<Self> {
        let path: &Path = file.as_ref();
        // install() calls sync_all on this handle. Windows requires write
        // access to flush it, even though verification only reads the bytes.
        let input = File::options()
            .read(true)
            .write(true)
            .open(path)
            .context(IoSnafu {
                operation: "open downloaded blob for verification and sync",
                path,
            })?;
        ensure!(
            transfer(&input, io::sink(), path)? == content,
            IntegritySnafu { path }
        );
        Ok(Self {
            file: NamedTempFile::from_parts(input, file),
            content,
        })
    }
    pub fn new(root: &Path, input: impl Read) -> Result<Self> {
        let mut file = NamedTempFile::new_in(root).context(IoSnafu {
            operation: "stage blob in",
            path: root,
        })?;
        let content = transfer(input, &mut file, root)?;
        Ok(Self { content, file })
    }

    pub fn install(self, root: &Path) -> Result<()> {
        let dest = path(root, &self.content.blake3)?;
        let dir = dest.parent().expect("blob path includes shard");
        fs::create_dir_all(dir).context(IoSnafu {
            operation: "create shard",
            path: dir,
        })?;
        self.file.as_file().sync_all().context(IoSnafu {
            operation: "sync blob",
            path: &dest,
        })?;
        match self.file.persist_noclobber(&dest) {
            Ok(_) => {
                #[cfg(unix)]
                for path in [dir, &root.join("blobs")] {
                    File::open(path)
                        .and_then(|d| d.sync_all())
                        .context(IoSnafu {
                            operation: "sync directory",
                            path,
                        })?;
                }
                Ok(())
            }
            Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => {
                self.content.copy_verified(root, io::sink())
            }
            Err(e) => Err(e.error).context(IoSnafu {
                operation: "install blob",
                path: dest,
            }),
        }
    }
}
