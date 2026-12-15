use crate::{
    Algorithm, Artifact, ArtifactFile, ArtifactRecord, Digest, LocalStore, ModelRecord, ReadStore,
    blake3, model_group::ModelGroup, store::ObjectVersion,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio::sync::OnceCell;

const FORMAT: u32 = 3;
#[doc(hidden)]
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

/// Format 2 stored a single plain JSONL file. Format 3 stores an ordered list of plain JSONL segments.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Catalog {
    Plain(FileRef),
    Segments(Vec<FileRef>),
}

pub const MAX_SEGMENT_BYTES: usize = 32 << 20;

impl Catalog {
    pub fn parts(&self) -> &[FileRef] {
        match self {
            Self::Plain(r) => std::slice::from_ref(r),
            Self::Segments(parts) => parts,
        }
    }

    pub async fn read_part(
        &self,
        store: &dyn ReadStore,
        table: CatalogTable,
        r: &FileRef,
    ) -> Result<Vec<u8>> {
        let key = catalog_key(table, r);
        let bytes = load_verified(store, &key, r).await?;
        if matches!(self, Self::Segments(_)) {
            ensure!(bytes.ends_with(b"\n"), SegmentBoundarySnafu { key });
        }
        Ok(bytes)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub snapshot_id: String,
    pub sequence: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<jiff::Timestamp>,
    pub parent: Option<FileRef>,
    pub model_catalog: Catalog,
    pub model_files_catalog: Catalog,
    pub groups: Catalog,
    pub managed_blobs: Vec<FileRef>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub schemas: std::collections::BTreeMap<Digest, crate::segment::SegmentSchema>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Head {
    format: u32,
    pub snapshot_id: String,
    pub sequence: u64,
    pub snapshot: FileRef,
}

impl Head {
    /// File-log HEADs are intentionally rejected by the model catalog reader.
    pub fn file_log(sequence: u64, snapshot: FileRef) -> Self {
        Self {
            format: 4,
            snapshot_id: snapshot.digest.to_string(),
            sequence,
            snapshot,
        }
    }

    pub fn decode_log(bytes: &[u8]) -> Result<Self> {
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

    #[doc(hidden)]
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let head: Self = serde_json::from_slice(bytes).context(HeadFormatSnafu)?;
        ensure!(head.format != 1, OldCatalogFormatSnafu);
        ensure!(
            matches!(head.format, 2 | FORMAT),
            UnsupportedFormatSnafu {
                format: head.format
            }
        );
        Ok(head)
    }

    #[doc(hidden)]
    pub fn new(snapshot: &Snapshot, reference: FileRef) -> Self {
        Self {
            format: FORMAT,
            snapshot_id: snapshot.snapshot_id.clone(),
            sequence: snapshot.sequence,
            snapshot: reference,
        }
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("missing record boundary in {key}"))]
    SegmentBoundary { key: String },
    #[snafu(display("storage operation failed: {source}"))]
    Store { source: crate::store::Error },
    #[snafu(display("invalid registry JSON in {key}: {source}"))]
    Json {
        source: serde_json::Error,
        key: String,
    },
    #[snafu(display(
        "invalid registry HEAD; rebuild repositories that use the old binary format: {source}"
    ))]
    HeadFormat { source: serde_json::Error },
    #[snafu(display(
        "registry format 1 uses older catalog fields; rebuild it from its source manifests in a new registry"
    ))]
    OldCatalogFormat,
    #[snafu(display("unsupported registry format {format}"))]
    UnsupportedFormat { format: u32 },
    #[snafu(display("no snapshot has been published"))]
    NoSnapshot,
    #[snafu(display("snapshot {id:?} is outside the published history"))]
    SnapshotNotFound { id: String },
    #[snafu(display("inconsistent snapshot history at {id:?}"))]
    History { id: String },
    #[snafu(display("stored bytes do not match the digest and size for {key}"))]
    DigestMismatch { key: String },
    #[snafu(display("registry file {key} must use a BLAKE3 digest"))]
    DigestAlgorithm { key: String },
    #[snafu(display("{source}"))]
    GroupManifest { source: crate::model_group::Error },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GroupRecord {
    pub id: String,
    pub manifest: ModelGroup,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_at: Option<jiff::Timestamp>,
}

#[derive(Serialize, Deserialize)]
#[doc(hidden)]
pub struct ArtifactRow {
    #[serde(rename = "_artim_id")]
    pub id: String,
    #[serde(rename = "_artim_release_seq")]
    pub sequence: usize,
    #[serde(rename = "_artim_size")]
    pub size: u64,
    #[serde(
        rename = "_artim_published_at",
        default,
        serialize_with = "serialize_catalog_timestamp"
    )]
    pub published_at: Option<jiff::Timestamp>,
    #[serde(
        rename = "_artim_schema",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub schema: Option<String>,
    #[serde(flatten)]
    pub artifact: Artifact,
}

/// Metadata-only information from the pinned artifact catalog.
pub struct ArtifactSummary<'a> {
    pub id: &'a str,
    pub artifact: &'a crate::Artifact,
    pub size: u64,
    pub published_at: Option<jiff::Timestamp>,
}

fn serialize_catalog_timestamp<S: serde::Serializer>(
    timestamp: &Option<jiff::Timestamp>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match timestamp {
        // Fixed fractional precision makes UTC strings sort in chronological order in SQL.
        Some(timestamp) => serializer.collect_str(&format_args!("{timestamp:.9}")),
        None => serializer.serialize_none(),
    }
}

#[derive(Serialize, Deserialize)]
#[doc(hidden)]
pub struct FileRow {
    pub model_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub digest: String,
    pub size: u64,
    pub uri: String,
    #[serde(flatten)]
    pub file: ArtifactFile,
}

#[derive(Clone, Copy)]
pub enum CatalogTable {
    Models,
    ModelFiles,
    Groups,
}

impl CatalogTable {
    fn name(self) -> &'static str {
        match self {
            Self::Models => "models",
            Self::ModelFiles => "model-files",
            Self::Groups => "groups",
        }
    }

    #[doc(hidden)]
    pub fn reference(self, snapshot: &Snapshot) -> &Catalog {
        match self {
            Self::Models => &snapshot.model_catalog,
            Self::ModelFiles => &snapshot.model_files_catalog,
            Self::Groups => &snapshot.groups,
        }
    }
}

#[doc(hidden)]
pub fn catalog_key(table: CatalogTable, reference: &FileRef) -> String {
    format!(
        "catalogs/{}/{}.jsonl",
        table.name(),
        reference.digest.path()
    )
}

#[doc(hidden)]
pub fn snapshot_key(reference: &FileRef) -> String {
    format!("snapshots/{}.json", reference.digest.path())
}

#[doc(hidden)]
pub fn blob_key(digest: &Digest) -> String {
    format!("blobs/{}", digest.path())
}

pub async fn read_head(store: &dyn ReadStore) -> Result<(Head, Snapshot, Vec<u8>)> {
    let (head, snapshot, bytes, _) = read_head_versioned(store).await?.context(NoSnapshotSnafu)?;
    Ok((head, snapshot, bytes))
}

pub async fn read_head_versioned(
    store: &dyn ReadStore,
) -> Result<Option<(Head, Snapshot, Vec<u8>, ObjectVersion)>> {
    let Some((bytes, version)) = store.get_versioned(HEAD).await.context(StoreSnafu)? else {
        return Ok(None);
    };
    let head = Head::decode(&bytes)?;
    let snapshot = load_snapshot(store, &head.snapshot, head.sequence).await?;
    ensure!(
        snapshot.snapshot_id == head.snapshot_id,
        HistorySnafu {
            id: &head.snapshot_id,
        }
    );
    Ok(Some((head, snapshot, bytes, version)))
}

#[doc(hidden)]
pub async fn load_snapshot(
    store: &dyn ReadStore,
    reference: &FileRef,
    sequence: u64,
) -> Result<Snapshot> {
    let key = snapshot_key(reference);
    let bytes = load_verified(store, &key, reference).await?;
    let snapshot: Snapshot = decode(&key, &bytes)?;
    ensure!(
        sequence != 0
            && snapshot.sequence == sequence
            && !snapshot.snapshot_id.is_empty()
            && snapshot.parent.is_some() == (sequence > 1),
        HistorySnafu {
            id: snapshot.snapshot_id,
        }
    );
    Ok(snapshot)
}

async fn resolve_snapshot(store: &dyn ReadStore, id: Option<&str>) -> Result<Snapshot> {
    let (_, mut snapshot, _) = read_head(store).await?;
    if let Some(id) = id {
        while snapshot.snapshot_id != id {
            let parent = snapshot
                .parent
                .as_ref()
                .context(SnapshotNotFoundSnafu { id })?;
            snapshot = load_snapshot(store, parent, snapshot.sequence - 1).await?;
        }
    }
    Ok(snapshot)
}

#[doc(hidden)]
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

pub struct CatalogReader<'a> {
    store: &'a dyn ReadStore,
    snapshot: std::borrow::Cow<'a, Snapshot>,
}

impl<'a> CatalogReader<'a> {
    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    pub async fn open(store: &'a dyn ReadStore, snapshot_id: Option<&str>) -> Result<Self> {
        Ok(Self {
            store,
            snapshot: std::borrow::Cow::Owned(resolve_snapshot(store, snapshot_id).await?),
        })
    }

    pub async fn load(&self, table: CatalogTable) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        for part in table.reference(&self.snapshot).parts() {
            bytes.extend(self.load_part(table, part).await?);
        }
        Ok(bytes)
    }

    pub async fn load_part(&self, table: CatalogTable, part: &FileRef) -> Result<Vec<u8>> {
        table
            .reference(&self.snapshot)
            .read_part(self.store, table, part)
            .await
    }
}

pub async fn read_model_catalog(
    store: &dyn ReadStore,
    snapshot_id: Option<&str>,
) -> Result<Vec<u8>> {
    CatalogReader::open(store, snapshot_id)
        .await?
        .load(CatalogTable::Models)
        .await
}

type FileMap = HashMap<String, Vec<ArtifactFile>>;

pub struct SnapshotReader {
    store: Arc<dyn ReadStore>,
    snapshot: Snapshot,
    models: OnceCell<Vec<ArtifactRow>>,
    files: OnceCell<FileMap>,
    groups: OnceCell<Vec<GroupRecord>>,
}

impl SnapshotReader {
    #[doc(hidden)]
    pub fn from_snapshot(store: Arc<dyn ReadStore>, snapshot: Snapshot) -> Self {
        Self {
            store,
            snapshot,
            models: OnceCell::new(),
            files: OnceCell::new(),
            groups: OnceCell::new(),
        }
    }

    /// Open a local registry at the latest snapshot or at a published historical snapshot.
    pub async fn open_local(root: impl Into<PathBuf>, snapshot_id: Option<&str>) -> Result<Self> {
        let store = Arc::new(LocalStore::new(root));
        let snapshot = resolve_snapshot(store.as_ref(), snapshot_id).await?;
        Ok(Self::from_snapshot(store, snapshot))
    }

    pub async fn open_store(store: Arc<dyn ReadStore>) -> Result<Self> {
        let snapshot = resolve_snapshot(store.as_ref(), None).await?;
        Ok(Self::from_snapshot(store, snapshot))
    }

    pub async fn open_store_at(store: Arc<dyn ReadStore>, id: &str) -> Result<Self> {
        let snapshot = resolve_snapshot(store.as_ref(), Some(id)).await?;
        Ok(Self::from_snapshot(store, snapshot))
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    pub fn catalogs(&self) -> CatalogReader<'_> {
        CatalogReader {
            store: self.store.as_ref(),
            snapshot: std::borrow::Cow::Borrowed(&self.snapshot),
        }
    }

    pub async fn model_catalog(&self) -> Result<Vec<u8>> {
        self.catalogs().load(CatalogTable::Models).await
    }

    pub async fn groups(&self) -> Result<&[GroupRecord]> {
        self.groups
            .get_or_try_init(|| async {
                let bytes = self.catalogs().load(CatalogTable::Groups).await?;
                let groups = rows::<GroupRecord>("groups", &bytes)?;
                for group in &groups {
                    group
                        .manifest
                        .validate(&group.id)
                        .context(GroupManifestSnafu)?;
                }
                Ok(groups)
            })
            .await
            .map(Vec::as_slice)
    }

    async fn model_rows(&self) -> Result<&[ArtifactRow]> {
        self.models
            .get_or_try_init(|| async { rows("models", &self.model_catalog().await?) })
            .await
            .map(Vec::as_slice)
    }

    async fn files(&self) -> Result<&FileMap> {
        self.files
            .get_or_try_init(|| async {
                let bytes = self.catalogs().load(CatalogTable::ModelFiles).await?;
                let mut files = FileMap::new();
                for row in rows::<FileRow>("model_files", &bytes)? {
                    files.entry(row.model_id).or_default().push(row.file);
                }
                Ok(files)
            })
            .await
    }

    pub async fn get(&self, id: &str) -> Result<Option<ArtifactRecord>> {
        let Some(row) = self.model_rows().await?.iter().find(|row| row.id == id) else {
            return Ok(None);
        };
        Ok(Some(artifact_record(row, self.files().await?)))
    }

    pub async fn artifact_summaries(&self) -> Result<Vec<ArtifactSummary<'_>>> {
        Ok(self
            .model_rows()
            .await?
            .iter()
            .map(|row| ArtifactSummary {
                id: &row.id,
                artifact: &row.artifact,
                size: row.size,
                published_at: row.published_at,
            })
            .collect())
    }

    pub async fn artifacts(&self) -> Result<Vec<ArtifactRecord>> {
        let files = self.files().await?;
        Ok(self
            .model_rows()
            .await?
            .iter()
            .map(|row| artifact_record(row, files))
            .collect())
    }

    pub async fn models(&self) -> Result<Vec<ModelRecord>> {
        Ok(self
            .artifacts()
            .await?
            .into_iter()
            .filter(|record| record.artifact.kind == crate::Artifact::MODEL_KIND)
            .collect())
    }
}

fn artifact_record(row: &ArtifactRow, files: &FileMap) -> ArtifactRecord {
    let mut artifact = row.artifact.clone();
    artifact.files = files.get(&row.id).cloned().unwrap_or_default();
    ArtifactRecord {
        id: row.id.clone(),
        artifact,
        schema: row.schema.clone(),
        published_at: row.published_at,
    }
}

fn decode<T: DeserializeOwned>(key: &str, bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).context(JsonSnafu { key })
}

fn rows<T: DeserializeOwned>(table: &str, bytes: &[u8]) -> Result<Vec<T>> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    bytes
        .strip_suffix(b"\n")
        .unwrap_or(bytes)
        .split(|byte| *byte == b'\n')
        .enumerate()
        .map(|(index, row)| decode(&format!("{table}:{}", index + 1), row))
        .collect()
}
