//! Stage artifacts and publish verified, immutable Artim snapshots.

pub mod publication;
pub mod registry;

pub use artim_core::Snapshot;
pub use publication::{
    BackendCapabilities, HeadUpdateCapability, PublicationReceipt, SnapshotPublisher, UploadEvent,
    UploadProgress,
};
pub use registry::{Error, RegistryWriter, sync_store};
