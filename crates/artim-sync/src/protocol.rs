use crate::store::ReadStore;
use artim_core::{Algorithm, Digest, blake3};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu, ensure};
pub const HEAD: &str = "HEAD";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FileRef {
    pub digest: Digest,
    pub size: u64,
}

impl FileRef {
    pub fn new(bytes: &[u8]) -> Self {
        Self {
            digest: blake3(bytes),
            size: bytes.len() as u64,
        }
    }
}

pub const MAX_SEGMENT_BYTES: usize = 32 << 20;
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Head {
    format: u32,
    pub snapshot_id: String,
    pub sequence: u64,
    pub snapshot: FileRef,
}

impl Head {
    pub fn new(sequence: u64, snapshot: FileRef) -> Self {
        Self {
            format: 4,
            snapshot_id: snapshot.digest.to_string(),
            sequence,
            snapshot,
        }
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let head: Self = serde_json::from_slice(bytes).context(HeadFormatSnafu)?;
        ensure!(
            head.format == 4,
            UnsupportedFormatSnafu {
                format: head.format
            }
        );
        ensure!(
            head.sequence > 0
                && head.snapshot.digest.algorithm() == Algorithm::Blake3
                && head.snapshot_id == head.snapshot.digest.to_string(),
            HistorySnafu {
                id: &head.snapshot_id
            }
        );
        Ok(head)
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("storage operation failed: {source}"))]
    Store { source: crate::store::Error },
    #[snafu(display("invalid HEAD: {source}"))]
    HeadFormat { source: serde_json::Error },
    #[snafu(display("unsupported registry format {format}"))]
    UnsupportedFormat { format: u32 },
    #[snafu(display("inconsistent snapshot history at {id:?}"))]
    History { id: String },
    #[snafu(display("stored bytes do not match the digest and size for {key}"))]
    DigestMismatch { key: String },
    #[snafu(display("registry file {key} must use a BLAKE3 digest"))]
    DigestAlgorithm { key: String },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
pub fn snapshot_key(reference: &FileRef) -> String {
    format!("snapshots/{}.json", reference.digest.path())
}

pub fn blob_key(digest: &Digest) -> String {
    format!("blobs/{}", digest.path())
}

pub async fn load_verified(
    store: &dyn ReadStore,
    key: &str,
    reference: &FileRef,
) -> Result<Vec<u8>> {
    ensure!(
        reference.digest.algorithm() == Algorithm::Blake3,
        DigestAlgorithmSnafu { key }
    );
    let bytes = store.get(key).await.context(StoreSnafu)?;
    ensure!(
        bytes.len() as u64 == reference.size && reference.digest.matches(&bytes),
        DigestMismatchSnafu { key }
    );
    Ok(bytes)
}
