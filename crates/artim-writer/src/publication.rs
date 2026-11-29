use crate::Snapshot;
use async_trait::async_trait;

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
