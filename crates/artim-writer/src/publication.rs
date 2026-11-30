use crate::Snapshot;
use async_trait::async_trait;
use std::sync::Arc;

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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HeadUpdateCapability {
    SingleWriter,
    ConditionalUpdate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BackendCapabilities {
    pub head_update: HeadUpdateCapability,
    pub atomic_multi_file_commit: bool,
    pub range_read: bool,
    pub immutable_revision: bool,
    pub external_blob_upload: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationReceipt {
    pub backend: &'static str,
    pub repository: String,
    pub revision: String,
    pub snapshot_id: String,
    pub sequence: u64,
}

/// Thin common boundary for publishing one already-materialized Snapshot.
///
/// Platform-specific configuration and stronger operations such as conditional
/// parent checks remain on the concrete publisher. This trait intentionally
/// describes only the portable publication workflow.
#[async_trait]
pub trait SnapshotPublisher: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    fn capabilities(&self) -> BackendCapabilities;

    async fn publish_snapshot(
        &self,
        snapshot: &Snapshot,
    ) -> Result<PublicationReceipt, Self::Error>;
}
