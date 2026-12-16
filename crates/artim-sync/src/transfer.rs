use super::{DivergedSnafu, Error, IoSnafu, JsonSnafu, LocalStore, ObjectStore, ReadStore, Result};
use crate::protocol::{HEAD, Head};
use crate::{protocol, store};
use artim_core::Algorithm;
use futures_util::{TryStreamExt, stream};
use protocol::{Error as ReadError, FileRef, load_verified, snapshot_key};
use snafu::{ResultExt, ensure};
use std::path::Path;
use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use store::{ByteReader, CasCondition, hash_reader};
use tokio::io::AsyncReadExt;
use tokio::io::{AsyncRead, ReadBuf};
/// Progress for an already-materialized snapshot publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UploadEvent<'a> {
    Preparing,
    /// Logical payload bytes processed by the upload, before any server-side deduplication.
    Bytes {
        path: Option<&'a str>,
        completed: u64,
        total: u64,
    },
    CommittingFiles,
    Verifying,
    PublishingHead,
    Complete,
}

type Observer = dyn for<'a> Fn(UploadEvent<'a>) + Send + Sync;

#[derive(Clone, Default)]
pub struct UploadProgress(Option<Arc<Observer>>);

impl UploadProgress {
    pub fn new(observer: impl for<'a> Fn(UploadEvent<'a>) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(observer)))
    }

    pub fn is_enabled(&self) -> bool {
        self.0.is_some()
    }

    pub fn emit(&self, event: UploadEvent<'_>) {
        if let Some(observer) = &self.0 {
            observer(event);
        }
    }
}

async fn with_mutation_lock<T>(
    store: &dyn ObjectStore,
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    let lock = store.lock_mutations().await?;
    let result = operation.await;
    let unlock = store.unlock_mutations(lock).await;
    let result = result?;
    unlock?;
    Ok(result)
}

/// A single append to a file log. Only the new objects need local paths.
pub struct FileDelta {
    pub(super) head: Head,
    pub(super) raw: Vec<u8>,
    base: Option<Head>,
    pub(super) files: BTreeMap<String, FileRef>,
}

impl FileDelta {
    pub(super) fn new(
        head: Head,
        base: Option<Head>,
        files: BTreeMap<String, FileRef>,
    ) -> Result<Self> {
        let raw = serde_json::to_vec(&head).context(JsonSnafu { key: HEAD })?;
        Ok(Self {
            head,
            raw,
            base,
            files,
        })
    }

    pub fn head(&self) -> &Head {
        &self.head
    }
    pub fn files(&self) -> &BTreeMap<String, FileRef> {
        &self.files
    }

    pub async fn files_since(
        &self,
        root: &Path,
        previous: Option<&Head>,
    ) -> Result<(Vec<u8>, BTreeMap<String, FileRef>)> {
        let files = self.changes(previous)?;
        verify_publication_files(&LocalStore::new(root), &files).await?;
        Ok((self.raw.clone(), files))
    }
    fn changes(&self, previous: Option<&Head>) -> Result<BTreeMap<String, FileRef>> {
        if previous == Some(&self.head) {
            return Ok(BTreeMap::new());
        }
        ensure!(
            previous == self.base.as_ref()
                && self.files.get(&snapshot_key(&self.head.snapshot)) == Some(&self.head.snapshot),
            DivergedSnafu
        );
        Ok(self.files.clone())
    }

    pub async fn upload(
        &self,
        root: &Path,
        target: &dyn ObjectStore,
        progress: &UploadProgress,
    ) -> Result<()> {
        with_mutation_lock(target, async {
            progress.emit(UploadEvent::Preparing);
            let (previous, condition) = match target.get_versioned(HEAD).await? {
                None => (None, CasCondition::CreateOnly),
                Some((raw, version)) => {
                    let head = Head::decode(&raw)?;
                    load_verified(target, &snapshot_key(&head.snapshot), &head.snapshot).await?;
                    (Some(head), CasCondition::Matches(version))
                }
            };
            let files = self.changes(previous.as_ref())?;
            if files.is_empty() {
                progress.emit(UploadEvent::Complete);
                return Ok(());
            }
            install_delta(
                &LocalStore::new(root),
                target,
                progress,
                files,
                &self.raw,
                &condition,
            )
            .await
        })
        .await
    }
}
async fn install_delta(
    source: &dyn ReadStore,
    target: &dyn ObjectStore,
    progress: &UploadProgress,
    files: BTreeMap<String, FileRef>,
    head_bytes: &[u8],
    condition: &CasCondition,
) -> Result<()> {
    stream::iter(files.into_iter().map(Ok))
        .try_for_each_concurrent(3, |(key, reference)| async move {
            if key.starts_with("blobs/") {
                let mut reader = source.open(&key).await?;
                let mut tracked = UploadReader {
                    reader: reader.as_mut(),
                    key: &key,
                    total: reference.size,
                    completed: 0,
                    progress,
                };
                target
                    .put_immutable_stream(&key, &mut tracked, &reference)
                    .await?;
                progress.emit(UploadEvent::Verifying);
                verify_blob(target, &key, &reference).await?;
            } else {
                let bytes = load_verified(source, &key, &reference).await?;
                target.put_immutable(&key, &bytes).await?;
                load_verified(target, &key, &reference).await?;
            }
            Ok::<_, Error>(())
        })
        .await?;
    progress.emit(UploadEvent::PublishingHead);
    target.put_mutable_cas(HEAD, head_bytes, condition).await?;
    progress.emit(UploadEvent::Complete);
    Ok(())
}

struct UploadReader<'a> {
    reader: &'a mut ByteReader<'static>,
    key: &'a str,
    total: u64,
    completed: u64,
    progress: &'a UploadProgress,
}

impl AsyncRead for UploadReader<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut *self.reader).poll_read(cx, buffer);
        let read = buffer.filled().len() - before;
        if matches!(result, Poll::Ready(Ok(()))) && read > 0 {
            self.completed += read as u64;
            self.progress.emit(UploadEvent::Bytes {
                path: Some(self.key),
                completed: self.completed,
                total: self.total,
            });
        }
        result
    }
}

async fn verify_publication_files(
    store: &dyn ReadStore,
    files: &BTreeMap<String, FileRef>,
) -> Result<()> {
    for (key, reference) in files {
        if key.starts_with("blobs/") {
            verify_blob(store, key, reference).await?;
        } else {
            load_verified(store, key, reference).await?;
        }
    }
    Ok(())
}

async fn verify_blob(store: &dyn ReadStore, key: &str, expected: &FileRef) -> Result<()> {
    if expected.digest.algorithm() != Algorithm::Blake3 {
        return Err(ReadError::DigestAlgorithm { key: key.into() }.into());
    }
    let mut reader = store.open(key).await?.take(expected.size.saturating_add(1));
    let actual = hash_reader(&mut reader, Algorithm::Blake3)
        .await
        .context(IoSnafu {
            operation: "hash blob",
            path: key,
        })?;
    if &actual != expected {
        return Err(ReadError::DigestMismatch { key: key.into() }.into());
    }
    Ok(())
}
