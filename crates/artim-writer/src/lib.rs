//! Stage artifacts and publish verified, immutable Artim snapshots.

pub mod publication;
pub mod registry;
mod staging;

pub use artim_core::Snapshot;
pub use publication::{
    BackendCapabilities, HeadUpdateCapability, PublicationReceipt, SnapshotPublisher, UploadEvent,
    UploadProgress,
};
pub use registry::{
    Error, GcOptions, GcReport, RegistryWriter, compact_store, gc_store, sync_store,
};
