use crate::{UploadEvent, UploadProgress, staging};
use artim_core::{
    Algorithm, BlobRef, CasCondition, GcStore, LocalStore, ModelRecord, ObjectStore, ReadStore,
    Snapshot, SnapshotReader, blake3,
    model_group::ModelGroup,
    registry::{
        ArtifactRow, Catalog, CatalogTable, Error as ReadError, FileRef, FileRow, GroupRecord,
        HEAD, Head, MAX_SEGMENT_BYTES, blob_key, catalog_key, load_snapshot, load_verified,
        read_head, read_head_versioned, snapshot_key,
    },
    store::{ByteReader, hash_reader},
};
use futures_util::{TryStreamExt, stream};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(transparent)]
    Segment { source: artim_core::segment::Error },
    #[snafu(transparent)]
    Staging { source: staging::Error },
    #[snafu(display("catalog row exceeds {MAX_SEGMENT_BYTES} bytes"))]
    RowTooLarge,
    #[snafu(display("storage operation failed: {source}"))]
    Store { source: artim_core::store::Error },
    #[snafu(transparent)]
    Read { source: ReadError },
    #[snafu(display("{source}"))]
    GroupManifest {
        source: artim_core::model_group::Error,
    },
    #[snafu(display("could not access {}", path.display()))]
    Io {
        source: std::io::Error,
        path: PathBuf,
    },
    #[snafu(display("invalid registry JSON in {key}: {source}"))]
    Json {
        source: serde_json::Error,
        key: String,
    },
    #[snafu(display("registry ID {id:?} conflicts with a published record"))]
    Conflict { id: String },
    #[snafu(display("registry ID {id:?} was not found"))]
    NotFound { id: String },
    #[snafu(display("managed blob {key} referenced by snapshot is missing"))]
    MissingBlob { key: String },
    #[snafu(display("invalid model {id:?}: {reason}"))]
    InvalidModel { id: String, reason: String },
    #[snafu(display("model {id:?} failed JSON Schema validation: {reason}"))]
    InvalidJsonSchema { id: String, reason: String },
    #[snafu(display("group {group_id:?} references missing model {model_id:?}"))]
    GroupMember { group_id: String, model_id: String },
    #[snafu(display(
        "component {component:?} in group {group_id:?} needs model files and an entrypoint within them"
    ))]
    GroupMemberFiles { group_id: String, component: String },
    #[snafu(display("local HEAD does not point to snapshot {id:?}"))]
    StaleSnapshot { id: String },
    #[snafu(display("destination HEAD is outside the source snapshot history"))]
    DivergedHistory,
    #[snafu(display("GC minimum age is outside the supported timestamp range"))]
    InvalidGcAge,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Staged {
    Model { record: ModelRecord },
    Group { record: GroupRecord },
    RemoveModel { id: String },
    RemoveGroup { id: String },
}

/// Options controlling unreachable object garbage collection.
#[derive(Clone, Debug)]
pub struct GcOptions {
    pub dry_run: bool,
    /// Skip unreachable objects modified more recently than this grace period
    /// to avoid deleting blobs from concurrent in-flight uploads.
    pub min_age: Duration,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            dry_run: false,
            min_age: Duration::from_secs(3600),
        }
    }
}

/// Summary of a garbage-collection scan or deletion pass.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct GcReport {
    pub dry_run: bool,
    pub reachable_objects: usize,
    pub deleted_objects: usize,
    pub deleted_bytes: u64,
    pub skipped_recent_objects: usize,
    pub deleted_keys: Vec<String>,
}

#[derive(Clone, Debug)]
/// Stages records and publishes immutable snapshots in a local registry.
///
/// Publication acquires an exclusive advisory lock (`staging/.publish.lock`)
/// and updates `HEAD` with compare-and-swap semantics.
pub struct RegistryWriter {
    store: LocalStore,
}

impl RegistryWriter {
    /// Create the staging directory for a new or existing registry.
    pub async fn init(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        let writer = Self::open_local(root);
        writer
            .store
            .check_registry_root()
            .await
            .context(StoreSnafu)?;
        let staging = root.join("staging");
        tokio::fs::create_dir_all(&staging)
            .await
            .context(IoSnafu { path: staging })?;
        Ok(writer)
    }

    /// Open a registry directory without making any filesystem changes.
    pub fn open_local(root: impl Into<PathBuf>) -> Self {
        Self {
            store: LocalStore::new(root),
        }
    }

    /// Write content-addressed bytes and return a reference for a model file.
    pub async fn store_blob(&self, bytes: &[u8]) -> Result<BlobRef> {
        let _lock = self.store.lock_mutations().await.context(StoreSnafu)?;
        let reference = FileRef::new(bytes);
        self.store
            .put_immutable(&blob_key(&reference.digest), bytes)
            .await
            .context(StoreSnafu)?;
        Ok(blob_reference(reference))
    }

    /// Stream a local file into the content-addressed blob store.
    pub async fn store_blob_file(&self, path: impl AsRef<Path>) -> Result<BlobRef> {
        let path = path.as_ref();
        let mut file = tokio::fs::File::open(path)
            .await
            .context(IoSnafu { path })?;
        self.store_blob_stream(&mut file, None).await
    }

    /// Stream a blob, optionally verifying a known digest and size before installing it.
    pub async fn store_blob_stream(
        &self,
        reader: &mut ByteReader<'_>,
        expected: Option<&FileRef>,
    ) -> Result<BlobRef> {
        let _lock = self.store.lock_mutations().await.context(StoreSnafu)?;
        let reference = self
            .store
            .import_blob(reader, expected)
            .await
            .context(StoreSnafu)?;
        Ok(blob_reference(reference))
    }

    pub async fn stage_artifact(&self, mut record: artim_core::ArtifactRecord) -> Result<String> {
        validate_model(&record)?;
        record.published_at = None;
        self.stage(Staged::Model { record }).await
    }

    pub async fn stage_model(&self, record: ModelRecord) -> Result<String> {
        self.stage_artifact(record).await
    }

    pub async fn stage_group(&self, id: String, manifest: ModelGroup) -> Result<String> {
        manifest.validate(&id).context(GroupManifestSnafu)?;
        self.stage(Staged::Group {
            record: GroupRecord {
                id,
                manifest,
                published_at: None,
            },
        })
        .await
    }

    pub async fn stage_remove_artifact(&self, id: String) -> Result<String> {
        ensure!(
            !id.trim().is_empty(),
            InvalidModelSnafu {
                id,
                reason: "artifact ID is empty",
            }
        );
        self.stage(Staged::RemoveModel { id }).await
    }

    pub async fn stage_remove_model(&self, id: String) -> Result<String> {
        self.stage_remove_artifact(id).await
    }

    pub async fn stage_remove_group(&self, id: String) -> Result<String> {
        ensure!(
            !id.trim().is_empty(),
            InvalidModelSnafu {
                id,
                reason: "group ID is empty",
            }
        );
        self.stage(Staged::RemoveGroup { id }).await
    }

    async fn stage(&self, record: Staged) -> Result<String> {
        let _lock = self.store.lock_mutations().await.context(StoreSnafu)?;
        let bytes = serialize("staged record", &record)?;
        let id = blake3(&bytes).to_string();
        staging::insert(self.store.root(), id.clone(), bytes).await?;
        Ok(id)
    }

    /// Publish staged records and advance HEAD after verifying the referenced files.
    pub async fn publish(&self) -> Result<Snapshot> {
        let _publish_lock = self.store.lock_mutations().await.context(StoreSnafu)?;
        let current = read_head_versioned(&self.store).await?;
        let mut models = Vec::<ModelRecord>::new();
        let mut groups = Vec::<GroupRecord>::new();
        if let Some((_, parent, _, _)) = &current {
            let reader =
                SnapshotReader::from_snapshot(Arc::new(self.store.clone()), parent.clone());
            models = reader.artifacts().await?;
            groups = reader.groups().await?.to_vec();
        }
        let mut model_ids: HashMap<_, _> = models
            .iter()
            .enumerate()
            .map(|(i, row)| (row.id.clone(), i))
            .collect();
        let mut group_ids: HashMap<_, _> = groups
            .iter()
            .enumerate()
            .map(|(i, row)| (row.id.clone(), i))
            .collect();
        let mut staged = staged_paths(self.store.root()).await?;
        staged.sort();
        let published_at = Some(jiff::Timestamp::now());
        let mut additions = Vec::new();
        let mut removed_models = Vec::new();
        let mut removed_groups = Vec::new();
        let previous_id = current
            .as_ref()
            .map(|(_, snap, _, _)| snap.snapshot_id.clone());
        for entry in pending(self.store.root(), &staged, previous_id).await? {
            match entry {
                Staged::RemoveModel { id } => removed_models.push(id),
                Staged::RemoveGroup { id } => removed_groups.push(id),
                entry => additions.push(entry),
            }
        }
        let mut changed = false;
        for entry in additions {
            match entry {
                Staged::Model { mut record } => {
                    match model_ids.get(&record.id) {
                        Some(index)
                            if models[*index].artifact == record.artifact
                                && models[*index].schema == record.schema =>
                        {
                            continue;
                        }
                        Some(_) => return ConflictSnafu { id: record.id }.fail(),
                        None => {}
                    }
                    validate_model(&record)?;
                    ensure!(
                        !group_ids.contains_key(&record.id),
                        ConflictSnafu { id: record.id }
                    );
                    model_ids.insert(record.id.clone(), models.len());
                    record.published_at = published_at;
                    models.push(record);
                }
                Staged::Group { mut record } => {
                    match group_ids.get(&record.id) {
                        Some(index) if groups[*index].manifest == record.manifest => continue,
                        Some(_) => return ConflictSnafu { id: record.id }.fail(),
                        None => {}
                    }
                    record
                        .manifest
                        .validate(&record.id)
                        .context(GroupManifestSnafu)?;
                    ensure!(
                        !model_ids.contains_key(&record.id),
                        ConflictSnafu { id: record.id }
                    );
                    group_ids.insert(record.id.clone(), groups.len());
                    record.published_at = published_at;
                    groups.push(record);
                }
                Staged::RemoveModel { .. } | Staged::RemoveGroup { .. } => unreachable!(),
            }
            changed = true;
        }
        if !removed_models.is_empty() {
            let mut to_remove = HashSet::new();
            for id in removed_models {
                ensure!(model_ids.contains_key(&id), NotFoundSnafu { id });
                to_remove.insert(id);
            }
            models.retain(|record| !to_remove.contains(&record.id));
            model_ids = models
                .iter()
                .enumerate()
                .map(|(i, row)| (row.id.clone(), i))
                .collect();
            changed = true;
        }
        if !removed_groups.is_empty() {
            let mut to_remove = HashSet::new();
            for id in removed_groups {
                ensure!(group_ids.contains_key(&id), NotFoundSnafu { id });
                to_remove.insert(id);
            }
            groups.retain(|record| !to_remove.contains(&record.id));
            changed = true;
        }
        if !changed && let Some((_, snapshot, _, _)) = current {
            staging::clear(self.store.root()).await?;
            clear_staged(staged).await?;
            return Ok(snapshot);
        }
        for group in &groups {
            for member in &group.manifest.members {
                let index = model_ids.get(&member.model_id).context(GroupMemberSnafu {
                    group_id: &group.id,
                    model_id: &member.model_id,
                })?;
                let files = &models[*index].artifact.files;
                ensure!(
                    !files.is_empty()
                        && member.includes_entrypoint(files.iter().map(|file| file.path.as_str())),
                    GroupMemberFilesSnafu {
                        group_id: &group.id,
                        component: &member.name,
                    }
                );
            }
            group
                .manifest
                .validate_layout(&group.id, |id| {
                    models[model_ids[id]]
                        .artifact
                        .files
                        .iter()
                        .map(|file| file.path.as_str())
                        .collect()
                })
                .context(GroupManifestSnafu)?;
        }
        let mut model_rows = Vec::new();
        let mut file_rows = Vec::new();
        let mut group_rows = Vec::new();
        let mut managed = BTreeMap::new();
        for (index, record) in models.into_iter().enumerate() {
            let ModelRecord {
                id,
                artifact: mut model,
                schema,
                published_at,
            } = record;
            let mut size = 0_u64;
            for file in std::mem::take(&mut model.files) {
                size = size
                    .checked_add(file.blob.size)
                    .with_context(|| InvalidModelSnafu {
                        id: &id,
                        reason: "combined file size exceeds u64",
                    })?;
                let digest = &file.blob.digests[0];
                for uri in &file.blob.uris {
                    if uri.starts_with("blobs/") {
                        let reference = file
                            .blob
                            .digests
                            .iter()
                            .find(|digest| {
                                digest.algorithm() == Algorithm::Blake3 && blob_key(digest) == *uri
                            })
                            .with_context(|| InvalidModelSnafu {
                                id: &id,
                                reason: format!("invalid managed blob URI {uri:?}"),
                            })?;
                        let reference = FileRef {
                            digest: reference.clone(),
                            size: file.blob.size,
                        };
                        ensure!(
                            !managed
                                .insert(uri.clone(), reference.clone())
                                .is_some_and(|old| old != reference),
                            InvalidModelSnafu {
                                id,
                                reason: format!("inconsistent size for managed blob {uri:?}"),
                            }
                        );
                    }
                }
                let row = FileRow {
                    model_id: id.clone(),
                    kind: (model.kind != artim_core::Artifact::MODEL_KIND)
                        .then(|| model.kind.clone()),
                    size: file.blob.size,
                    digest: digest.tagged(),
                    uri: file.blob.uris[0].clone(),
                    file,
                };
                append_row(&mut file_rows, "model_files", &row)?;
            }
            append_row(
                &mut model_rows,
                "models",
                &ArtifactRow {
                    id,
                    sequence: index + 1,
                    size,
                    schema,
                    published_at,
                    artifact: model,
                },
            )?;
        }
        for group in groups {
            append_row(&mut group_rows, "groups", &group)?;
        }
        let base = current.as_ref().map(|(_, snapshot, _, _)| snapshot);
        let mut schemas = BTreeMap::new();
        let snapshot = Snapshot {
            snapshot_id: uuid::Uuid::new_v4().to_string(),
            published_at,
            sequence: current
                .as_ref()
                .map_or(1, |(_, snapshot, _, _)| snapshot.sequence + 1),
            parent: current
                .as_ref()
                .map(|(head, _, _, _)| head.snapshot.clone()),
            model_catalog: self
                .save_catalog(base, &mut schemas, CatalogTable::Models, &model_rows)
                .await?,
            model_files_catalog: self
                .save_catalog(base, &mut schemas, CatalogTable::ModelFiles, &file_rows)
                .await?,
            groups: self
                .save_catalog(base, &mut schemas, CatalogTable::Groups, &group_rows)
                .await?,
            schemas,
            managed_blobs: managed.into_values().collect(),
        };
        let bytes = serialize("snapshot", &snapshot)?;
        let reference = FileRef::new(&bytes);
        self.store
            .put_immutable(&snapshot_key(&reference), &bytes)
            .await
            .context(StoreSnafu)?;
        let head = Head::new(&snapshot, reference);
        let previous = current.as_ref().map(|(head, _, _, _)| head);
        let condition = match &current {
            None => CasCondition::CreateOnly,
            Some((_, _, _, version)) => CasCondition::Matches(version.clone()),
        };
        let files = publication_delta(&self.store, &head, previous).await?;
        verify_publication_files(&self.store, &files).await?;
        staging::mark(self.store.root(), snapshot.snapshot_id.clone()).await?;
        self.store
            .put_mutable_cas(HEAD, &serialize(HEAD, &head)?, &condition)
            .await
            .context(StoreSnafu)?;
        staging::clear(self.store.root()).await?;
        clear_staged(staged).await?;
        Ok(snapshot)
    }

    async fn save_catalog(
        &self,
        base: Option<&Snapshot>,
        schemas: &mut BTreeMap<artim_core::Digest, artim_core::segment::SegmentSchema>,
        table: CatalogTable,
        bytes: &[u8],
    ) -> Result<Catalog> {
        const TARGET: usize = 4 << 20;
        const MERGE_COUNT: usize = 16;
        // Keep small listings to one GET. File references can be much larger
        // and are fetched separately, so always preserve their append path.
        const SMALL_LISTING: usize = 16 * 1024;
        let single = matches!(table, CatalogTable::Models | CatalogTable::Groups)
            && bytes.len() <= SMALL_LISTING;
        // Published segments have already been verified when loading the parent.
        // Compare their digests with exact row-aligned slices of the new JSONL.
        let mut parts = Vec::new();
        let mut offset = 0;
        if let Some(Catalog::Segments(old)) = base.map(|s| table.reference(s)) {
            for r in old {
                let Some(prefix) = bytes[offset..].get(..r.size as usize) else {
                    break;
                };
                if !r.digest.matches(prefix) {
                    break;
                }
                parts.push(r.clone());
                offset += prefix.len();
            }
        }
        if single && (offset != bytes.len() || parts.len() > 1) {
            parts.clear();
            offset = 0;
        } else if offset < bytes.len() && parts.len() >= MERGE_COUNT {
            let start = parts.len() - MERGE_COUNT;
            let tail = parts[start..]
                .iter()
                .map(|r| r.size as usize)
                .sum::<usize>();
            if tail <= TARGET {
                parts.truncate(start);
                offset -= tail;
            }
        }
        let mut rest = &bytes[offset..];
        while !rest.is_empty() {
            let limit = rest.len().min(TARGET);
            let end = rest[..limit]
                .iter()
                .rposition(|b| *b == b'\n')
                .or_else(|| rest.iter().position(|b| *b == b'\n'))
                .context(RowTooLargeSnafu)?
                + 1;
            ensure!(end <= MAX_SEGMENT_BYTES, RowTooLargeSnafu);
            let segment = &rest[..end];
            let r = FileRef::new(segment);
            self.store
                .put_immutable(&catalog_key(table, &r), segment)
                .await
                .context(StoreSnafu)?;
            parts.push(r);
            rest = &rest[end..];
        }
        let mut offset = 0;
        for part in &parts {
            let end = offset + part.size as usize;
            let schema = match base.and_then(|s| s.schemas.get(&part.digest)) {
                Some(schema) => schema.clone(),
                None => artim_core::segment::SegmentSchema::infer(
                    &catalog_key(table, part),
                    &bytes[offset..end],
                )?,
            };
            schemas.insert(part.digest.clone(), schema);
            offset = end;
        }
        Ok(Catalog::Segments(parts))
    }

    /// Return the exact HEAD bytes and verified history keys for a remote publisher.
    pub async fn publication_files(&self, expected: &Snapshot) -> Result<(Vec<u8>, Vec<String>)> {
        self.publication_files_since(expected, None).await
    }

    /// Verify and return files added since the destination's published HEAD.
    pub async fn publication_files_since(
        &self,
        expected: &Snapshot,
        previous: Option<&Head>,
    ) -> Result<(Vec<u8>, Vec<String>)> {
        let (bytes, files) = self.publication_refs_since(expected, previous).await?;
        Ok((bytes, files.into_keys().collect()))
    }

    /// Keep verified references so publishers can verify remote bytes
    /// without reading each local blob a second time.
    pub async fn publication_refs_since(
        &self,
        expected: &Snapshot,
        previous: Option<&Head>,
    ) -> Result<(Vec<u8>, BTreeMap<String, FileRef>)> {
        let (head, snapshot, head_bytes) = read_head(&self.store).await?;
        ensure!(
            &snapshot == expected,
            StaleSnapshotSnafu {
                id: &expected.snapshot_id,
            }
        );
        let files = publication_delta(&self.store, &head, previous).await?;
        verify_publication_files(&self.store, &files).await?;
        Ok((head_bytes, files))
    }

    /// Copy the expected current snapshot and its history to another store.
    pub async fn export_to(&self, expected: &Snapshot, target: &dyn ObjectStore) -> Result<()> {
        self.export_to_with_progress(expected, target, &UploadProgress::default())
            .await
    }

    pub async fn export_to_with_progress(
        &self,
        expected: &Snapshot,
        target: &dyn ObjectStore,
        progress: &UploadProgress,
    ) -> Result<()> {
        let (_, snapshot, _) = read_head(&self.store).await?;
        ensure!(
            &snapshot == expected,
            StaleSnapshotSnafu {
                id: &expected.snapshot_id,
            }
        );
        sync_store_with_progress(&self.store, target, progress).await?;
        Ok(())
    }

    /// Collapse snapshot history into a single verified root snapshot so older
    /// snapshots and removed blobs become eligible for [`Self::gc`].
    pub async fn compact(&self) -> Result<Snapshot> {
        compact_store(&self.store).await
    }

    /// Remove unreachable snapshots, catalogs, and managed blobs from the local registry.
    pub async fn gc(&self, options: GcOptions) -> Result<GcReport> {
        gc_store(&self.store, options).await
    }
}

/// Collapse the snapshot history of any [`ObjectStore`] into a single verified root
/// snapshot (`sequence: 1, parent: None`) using CAS on `HEAD`.
pub async fn compact_store(store: &dyn ObjectStore) -> Result<Snapshot> {
    with_mutation_lock(store, compact_locked(store)).await
}

async fn compact_locked(store: &dyn ObjectStore) -> Result<Snapshot> {
    let Some((_, current, _, version)) = read_head_versioned(store).await? else {
        return Err(ReadError::NoSnapshot.into());
    };
    if current.parent.is_none() && current.sequence == 1 {
        return Ok(current);
    }
    let compacted = Snapshot {
        snapshot_id: uuid::Uuid::new_v4().to_string(),
        sequence: 1,
        published_at: Some(jiff::Timestamp::now()),
        parent: None,
        model_catalog: current.model_catalog.clone(),
        model_files_catalog: current.model_files_catalog.clone(),
        groups: current.groups.clone(),
        managed_blobs: current.managed_blobs.clone(),
        schemas: current.schemas.clone(),
    };
    let bytes = serialize("snapshot", &compacted)?;
    let reference = FileRef::new(&bytes);
    store
        .put_immutable(&snapshot_key(&reference), &bytes)
        .await
        .context(StoreSnafu)?;
    load_snapshot(store, &reference, 1).await?;
    for table in [
        CatalogTable::Models,
        CatalogTable::ModelFiles,
        CatalogTable::Groups,
    ] {
        let catalog = table.reference(&compacted);
        for part in catalog.parts() {
            load_verified(store, &catalog_key(table, part), part).await?;
        }
    }
    for blob in &compacted.managed_blobs {
        let key = blob_key(&blob.digest);
        verify_blob(store, &key, blob).await?;
    }
    let head = Head::new(&compacted, reference);
    store
        .put_mutable_cas(
            HEAD,
            &serialize(HEAD, &head)?,
            &CasCondition::Matches(version),
        )
        .await
        .context(StoreSnafu)?;
    Ok(compacted)
}

/// Sweep unreachable objects under `snapshots/`, `catalogs/`, and `blobs/` from a [`GcStore`].
pub async fn gc_store(store: &dyn GcStore, options: GcOptions) -> Result<GcReport> {
    with_mutation_lock(store, gc_locked(store, options)).await
}

async fn with_mutation_lock<T>(
    store: &dyn ObjectStore,
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    let lock = store.lock_mutations().await.context(StoreSnafu)?;
    let result = operation.await;
    let unlock = store.unlock_mutations(lock).await.context(StoreSnafu);
    let result = result?;
    unlock?;
    Ok(result)
}

async fn gc_locked(store: &dyn GcStore, options: GcOptions) -> Result<GcReport> {
    let (head, _, _) = read_head(store).await?;
    let mut reachable: HashSet<_> = publication_delta(store, &head, None)
        .await?
        .into_keys()
        .collect();
    if let Some(root) = store.local_root() {
        for entry in pending(root, &staged_paths(root).await?, None).await? {
            if let Staged::Model { record } = entry {
                reachable.extend(record.artifact.files.into_iter().flat_map(|file| {
                    file.blob
                        .uris
                        .into_iter()
                        .filter(|uri| uri.starts_with("blobs/"))
                }));
            }
        }
    }
    let cutoff = if options.min_age.is_zero() {
        None
    } else {
        let grace = jiff::SignedDuration::try_from(options.min_age)
            .ok()
            .context(InvalidGcAgeSnafu)?;
        Some(
            jiff::Timestamp::now()
                .checked_sub(grace)
                .ok()
                .context(InvalidGcAgeSnafu)?,
        )
    };
    let mut report = GcReport {
        dry_run: options.dry_run,
        reachable_objects: reachable.len(),
        ..Default::default()
    };
    for prefix in ["snapshots", "catalogs", "blobs"] {
        let objects = store.list_prefix(prefix).await.context(StoreSnafu)?;
        for object in objects {
            if reachable.contains(&object.key) {
                continue;
            }
            if let Some(cutoff) = cutoff {
                match object.modified_at {
                    Some(modified_at) if modified_at > cutoff => {
                        report.skipped_recent_objects += 1;
                        continue;
                    }
                    None => {
                        report.skipped_recent_objects += 1;
                        continue;
                    }
                    Some(_) => {}
                }
            }
            if !options.dry_run {
                store.delete(&object.key).await.context(StoreSnafu)?;
            }
            report.deleted_objects += 1;
            report.deleted_bytes = report.deleted_bytes.saturating_add(object.size);
            report.deleted_keys.push(object.key);
        }
    }
    Ok(report)
}

fn blob_reference(reference: FileRef) -> BlobRef {
    BlobRef {
        uris: vec![blob_key(&reference.digest)],
        digests: vec![reference.digest],
        size: reference.size,
        ..Default::default()
    }
}

/// A single append to a file log. Only the new objects need local paths.
pub struct FileDelta {
    pub head: Head,
    pub base: Option<Head>,
    pub files: BTreeMap<String, FileRef>,
}

impl FileDelta {
    fn changes(&self, previous: Option<&Head>) -> Result<BTreeMap<String, FileRef>> {
        if previous == Some(&self.head) {
            return Ok(BTreeMap::new());
        }
        ensure!(
            previous == self.base.as_ref()
                && self.files.get(&snapshot_key(&self.head.snapshot)) == Some(&self.head.snapshot),
            DivergedHistorySnafu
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
            let (previous, condition) =
                match target.get_versioned(HEAD).await.context(StoreSnafu)? {
                    None => (None, CasCondition::CreateOnly),
                    Some((raw, version)) => {
                        let head = Head::decode_log(&raw)?;
                        load_verified(target, &snapshot_key(&head.snapshot), &head.snapshot)
                            .await?;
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
                &serialize(HEAD, &self.head)?,
                &condition,
            )
            .await
        })
        .await
    }
}

/// Both publication formats use the same immutable transfers and final HEAD commit.
pub enum Publication<'a> {
    Catalog(&'a Snapshot),
    Log(&'a FileDelta),
}

impl<'a> From<&'a Snapshot> for Publication<'a> {
    fn from(value: &'a Snapshot) -> Self {
        Self::Catalog(value)
    }
}
impl<'a> From<&'a FileDelta> for Publication<'a> {
    fn from(value: &'a FileDelta) -> Self {
        Self::Log(value)
    }
}
impl Publication<'_> {
    pub fn identity(&self) -> (&str, u64) {
        match self {
            Self::Catalog(s) => (&s.snapshot_id, s.sequence),
            Self::Log(d) => (&d.head.snapshot_id, d.head.sequence),
        }
    }
    pub fn decode_head(&self, raw: &[u8]) -> artim_core::registry::Result<Head> {
        match self {
            Self::Catalog(_) => Head::decode(raw),
            Self::Log(_) => Head::decode_log(raw),
        }
    }
    pub async fn files_since(
        &self,
        root: &Path,
        previous: Option<&Head>,
    ) -> Result<(Vec<u8>, BTreeMap<String, FileRef>)> {
        match self {
            Self::Catalog(snapshot) => {
                RegistryWriter::open_local(root)
                    .publication_refs_since(snapshot, previous)
                    .await
            }
            Self::Log(delta) => {
                let files = delta.changes(previous)?;
                verify_publication_files(&LocalStore::new(root), &files).await?;
                Ok((serialize(HEAD, &delta.head)?, files))
            }
        }
    }
}

/// Copy a verified publish history. Install HEAD only after every file has been read back.
pub async fn sync_store(source: &dyn ReadStore, target: &dyn ObjectStore) -> Result<Snapshot> {
    sync_store_with_progress(source, target, &UploadProgress::default()).await
}

async fn sync_store_with_progress(
    source: &dyn ReadStore,
    target: &dyn ObjectStore,
    progress: &UploadProgress,
) -> Result<Snapshot> {
    with_mutation_lock(target, sync_locked(source, target, progress)).await
}

async fn sync_locked(
    source: &dyn ReadStore,
    target: &dyn ObjectStore,
    progress: &UploadProgress,
) -> Result<Snapshot> {
    progress.emit(UploadEvent::Preparing);
    let (head, snapshot, head_bytes) = read_head(source).await?;
    let target_head = read_head_versioned(target).await?;
    let previous = target_head.as_ref().map(|(head, ..)| head);
    let condition = match &target_head {
        None => CasCondition::CreateOnly,
        Some((_, _, _, version)) => CasCondition::Matches(version.clone()),
    };
    let files = publication_delta(source, &head, previous).await?;
    if previous == Some(&head) {
        progress.emit(UploadEvent::Complete);
        return Ok(snapshot);
    }
    install_delta(source, target, progress, files, &head_bytes, &condition).await?;
    Ok(snapshot)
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
                let mut reader = source.open(&key).await.context(StoreSnafu)?;
                let mut tracked = UploadReader {
                    reader: reader.as_mut(),
                    key: &key,
                    total: reference.size,
                    completed: 0,
                    progress,
                };
                target
                    .put_immutable_stream(&key, &mut tracked, &reference)
                    .await
                    .context(StoreSnafu)?;
                progress.emit(UploadEvent::Verifying);
                verify_blob(target, &key, &reference).await?;
            } else {
                let bytes = load_verified(source, &key, &reference).await?;
                target
                    .put_immutable(&key, &bytes)
                    .await
                    .context(StoreSnafu)?;
                load_verified(target, &key, &reference).await?;
            }
            Ok::<_, Error>(())
        })
        .await?;
    progress.emit(UploadEvent::PublishingHead);
    target
        .put_mutable_cas(HEAD, head_bytes, condition)
        .await
        .context(StoreSnafu)?;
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

async fn publication_delta(
    store: &dyn ReadStore,
    head: &Head,
    previous: Option<&Head>,
) -> Result<BTreeMap<String, FileRef>> {
    let mut files = BTreeMap::new();
    let mut reference = head.snapshot.clone();
    let mut sequence = head.sequence;
    loop {
        if let Some(previous) = previous {
            ensure!(sequence >= previous.sequence, DivergedHistorySnafu);
            if sequence == previous.sequence {
                ensure!(reference == previous.snapshot, DivergedHistorySnafu);
                let snapshot = load_snapshot(store, &reference, sequence).await?;
                ensure!(
                    snapshot.snapshot_id == previous.snapshot_id,
                    DivergedHistorySnafu
                );
                for (key, baseline) in snapshot_files(&snapshot) {
                    if let Some(candidate) = files.remove(&key)
                        && &candidate != baseline
                    {
                        return Err(ReadError::DigestMismatch { key }.into());
                    }
                }
                break;
            }
        }
        let snapshot = load_snapshot(store, &reference, sequence).await?;
        files.insert(snapshot_key(&reference), reference);
        for (key, reference) in snapshot_files(&snapshot) {
            match files.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(reference.clone());
                }
                std::collections::btree_map::Entry::Occupied(entry) if entry.get() != reference => {
                    return Err(ReadError::DigestMismatch {
                        key: entry.key().to_owned(),
                    }
                    .into());
                }
                _ => {}
            }
        }
        match snapshot.parent {
            Some(parent) => {
                reference = parent;
                sequence -= 1;
            }
            None => {
                ensure!(previous.is_none(), DivergedHistorySnafu);
                break;
            }
        }
    }
    Ok(files)
}

fn snapshot_files(snapshot: &Snapshot) -> impl Iterator<Item = (String, &FileRef)> {
    [
        CatalogTable::Models,
        CatalogTable::ModelFiles,
        CatalogTable::Groups,
    ]
    .into_iter()
    .flat_map(|table| {
        let catalog = table.reference(snapshot);
        catalog
            .parts()
            .iter()
            .map(move |part| (catalog_key(table, part), part))
    })
    .chain(
        snapshot
            .managed_blobs
            .iter()
            .map(|blob| (blob_key(&blob.digest), blob)),
    )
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
    let mut reader = store
        .open(key)
        .await
        .context(StoreSnafu)?
        .take(expected.size.saturating_add(1));
    let actual = hash_reader(&mut reader, Algorithm::Blake3)
        .await
        .context(IoSnafu { path: key })?;
    if &actual != expected {
        return Err(ReadError::DigestMismatch { key: key.into() }.into());
    }
    Ok(())
}

fn serialize(key: &str, value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).context(JsonSnafu { key })
}

fn decode<T: DeserializeOwned>(key: &str, bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).context(JsonSnafu { key })
}

fn append_row(output: &mut Vec<u8>, table: &str, row: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *output, row).context(JsonSnafu { key: table })?;
    output.push(b'\n');
    Ok(())
}

fn validate_model(record: &ModelRecord) -> Result<()> {
    let id = &record.id;
    ensure!(
        !id.trim().is_empty()
            && !record
                .artifact
                .metadata
                .keys()
                .any(|key| key.starts_with("_artim_")),
        InvalidModelSnafu {
            id,
            reason: "artifact ID is empty or metadata uses a reserved field",
        }
    );
    let kind = &record.artifact.kind;
    ensure!(
        kind.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && kind.bytes().all(|byte| byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'_' | b'-'))
            && kind != artim_core::Artifact::GROUP_KIND,
        InvalidModelSnafu {
            id,
            reason: format!(
                "invalid artifact kind {kind:?}; use a lowercase identifier other than group"
            ),
        }
    );
    let mut paths = HashSet::new();
    for file in &record.artifact.files {
        ensure!(
            valid_artifact_path(&file.path)
                && paths.insert(file.path.to_ascii_lowercase())
                && !file.blob.digests.is_empty()
                && !file.blob.uris.is_empty(),
            InvalidModelSnafu {
                id,
                reason: format!(
                    "invalid path, duplicate path, or missing digest/URI for {:?}",
                    file.path
                ),
            }
        );
    }
    if let Some(schema) = &record.schema {
        let raw: serde_json::Value = decode("model JSON Schema", schema.as_bytes())?;
        let validator =
            jsonschema::validator_for(&raw).map_err(|source| Error::InvalidJsonSchema {
                id: id.clone(),
                reason: source.to_string(),
            })?;
        let model = serde_json::to_value(&record.artifact).context(JsonSnafu { key: id })?;
        validator
            .validate(&model)
            .map_err(|source| Error::InvalidJsonSchema {
                id: id.clone(),
                reason: format!("{}: {source}", source.instance_path()),
            })?;
    }
    Ok(())
}

fn valid_artifact_path(path: &str) -> bool {
    !path.contains('\\')
        && !path.chars().any(char::is_control)
        && !path
            .split('/')
            .next()
            .is_some_and(|part| part.eq_ignore_ascii_case(".artim"))
        && path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && !part.contains(':')
                && !part.ends_with(['.', ' '])
                && !part.to_ascii_lowercase().ends_with(".artim-part")
        })
}

async fn staged_paths(root: &Path) -> Result<Vec<PathBuf>> {
    let path = root.join("staging");
    let mut entries = tokio::fs::read_dir(&path)
        .await
        .context(IoSnafu { path: &path })?;
    let mut paths = Vec::new();
    while let Some(entry) = entries
        .next_entry()
        .await
        .context(IoSnafu { path: &path })?
    {
        let entry_path = entry.path();
        if entry_path
            .extension()
            .is_some_and(|extension| extension == "json")
        {
            paths.push(entry_path);
        }
    }
    Ok(paths)
}

async fn clear_staged(paths: Vec<PathBuf>) -> Result<()> {
    for path in paths {
        tokio::fs::remove_file(&path)
            .await
            .context(IoSnafu { path })?;
    }
    Ok(())
}

// Accept unpublished staging files left by a pre-SQLite writer.
async fn pending(root: &Path, paths: &[PathBuf], head: Option<String>) -> Result<Vec<Staged>> {
    let mut items = Vec::new();
    for path in paths {
        let bytes = tokio::fs::read(path).await.context(IoSnafu { path })?;
        items.push(decode(&path.to_string_lossy(), &bytes)?);
    }
    for (key, bytes) in staging::records(root, head).await? {
        items.push(decode(&key, &bytes)?);
    }
    Ok(items)
}
