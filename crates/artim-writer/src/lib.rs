//! Stage artifacts and publish verified, immutable Artim snapshots.

pub mod git_lfs;
pub mod publication;
pub mod registry;

pub use artim_core::Snapshot;
pub use git_lfs::{GitLfsCheckout, GitLfsPublication, GitLfsPublisher};
pub use publication::{
    BackendCapabilities, HeadUpdateCapability, PublicationReceipt, SnapshotPublisher,
};
pub use registry::{Error, RegistryWriter, sync_store};
