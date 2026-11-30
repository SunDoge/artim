use crate::{UploadEvent, UploadProgress};
use artim_core::{
    Algorithm, BlobRef, LocalStore, ModelRecord, ObjectStore, ReadStore, Snapshot, SnapshotReader,
    blake3,
    model_group::ModelGroup,
    registry::{
        CatalogTable, Error as ReadError, FileRef, FileRow, GroupRecord, HEAD, Head, ModelRow,
        blob_key, catalog_key, load_snapshot, load_verified, read_head, snapshot_key,
    },
    store::{ByteReader, hash_reader},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use snafu::{OptionExt, ResultExt, Snafu, ensure};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

#[derive(Debug, Snafu)]
pub enum Error {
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
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Staged {
    Model { record: ModelRecord },
    Group { record: GroupRecord },
}

#[derive(Clone, Debug)]
/// Stages records and publishes immutable snapshots in a local registry.
///
/// Serialize publication through one external writer per registry directory.
pub struct RegistryWriter {
    store: LocalStore,
}

impl RegistryWriter {
    /// Create the staging directory for a new or existing registry.
    pub async fn init(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        let staging = root.join("staging");
        tokio::fs::create_dir_all(&staging)
            .await
            .context(IoSnafu { path: staging })?;
        Ok(Self::open_local(root))
    }

    /// Open a registry directory without making any filesystem changes.
    pub fn open_local(root: impl Into<PathBuf>) -> Self {
        Self {
            store: LocalStore::new(root),
        }
    }

    /// Write content-addressed bytes and return a reference for a model file.
    pub async fn store_blob(&self, bytes: &[u8]) -> Result<BlobRef> {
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
        let reference = self
            .store
            .import_blob(reader, expected)
            .await
            .context(StoreSnafu)?;
        Ok(blob_reference(reference))
    }

    pub async fn stage_model(&self, mut record: ModelRecord) -> Result<String> {
        validate_model(&record)?;
        record.published_at = None;
        self.stage(Staged::Model { record }).await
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

    async fn stage(&self, record: Staged) -> Result<String> {
        let bytes = serialize("staged record", &record)?;
        let id = blake3(&bytes).to_string();
        self.store
            .put_immutable(&format!("staging/{id}.json"), &bytes)
            .await
            .context(StoreSnafu)?;
        Ok(id)
    }

    /// Publish staged records and advance HEAD after verifying the referenced files.
    pub async fn publish(&self) -> Result<Snapshot> {
        let current = if self.store.exists(HEAD).await.context(StoreSnafu)? {
            Some(read_head(&self.store).await?)
        } else {
            None
        };
        let mut models = Vec::<ModelRecord>::new();
        let mut groups = Vec::<GroupRecord>::new();
        if let Some((_, parent, _)) = &current {
            let reader =
                SnapshotReader::from_snapshot(Arc::new(self.store.clone()), parent.clone());
            models = reader.models().await?;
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
        let mut changed = false;
        for path in &staged {
            let bytes = tokio::fs::read(path).await.context(IoSnafu { path })?;
            let key = path.display().to_string();
            match decode::<Staged>(&key, &bytes)? {
                Staged::Model { mut record } => {
                    match model_ids.get(&record.id) {
                        Some(index)
                            if models[*index].model == record.model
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
            }
            changed = true;
        }
        if !changed && let Some((_, snapshot, _)) = current {
            clear_staged(staged).await?;
            return Ok(snapshot);
        }
        for group in &groups {
            for member in &group.manifest.members {
                let index = model_ids.get(&member.model_id).context(GroupMemberSnafu {
                    group_id: &group.id,
                    model_id: &member.model_id,
                })?;
                let files = &models[*index].model.files;
                ensure!(
                    !files.is_empty()
                        && member.includes_entrypoint(files.iter().map(|file| file.path.as_str())),
                    GroupMemberFilesSnafu {
                        group_id: &group.id,
                        component: &member.name,
                    }
                );
            }
        }
        let mut model_rows = Vec::new();
        let mut file_rows = Vec::new();
        let mut group_rows = Vec::new();
        let mut managed = BTreeMap::new();
        for (index, record) in models.into_iter().enumerate() {
            let ModelRecord {
                id,
                mut model,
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
                &ModelRow {
                    id,
                    sequence: index + 1,
                    size,
                    schema,
                    published_at,
                    model,
                },
            )?;
        }
        for group in groups {
            append_row(&mut group_rows, "groups", &group)?;
        }
        let snapshot = Snapshot {
            snapshot_id: uuid::Uuid::new_v4().to_string(),
            published_at,
            sequence: current
                .as_ref()
                .map_or(1, |(_, snapshot, _)| snapshot.sequence + 1),
            parent: current.as_ref().map(|(head, _, _)| head.snapshot.clone()),
            model_catalog: self.save_catalog(CatalogTable::Models, &model_rows).await?,
            model_files_catalog: self
                .save_catalog(CatalogTable::ModelFiles, &file_rows)
                .await?,
            groups: self.save_catalog(CatalogTable::Groups, &group_rows).await?,
            managed_blobs: managed.into_values().collect(),
        };
        let bytes = serialize("snapshot", &snapshot)?;
        let reference = FileRef::new(&bytes);
        self.store
            .put_immutable(&snapshot_key(&reference), &bytes)
            .await
            .context(StoreSnafu)?;
        let head = Head::new(&snapshot, reference);
        let previous = current.as_ref().map(|(head, _, _)| head);
        let files = publication_delta(&self.store, &head, previous).await?;
        verify_publication_files(&self.store, &files).await?;
        self.store
            .put_mutable(HEAD, &serialize(HEAD, &head)?)
            .await
            .context(StoreSnafu)?;
        clear_staged(staged).await?;
        Ok(snapshot)
    }

    async fn save_catalog(&self, table: CatalogTable, bytes: &[u8]) -> Result<FileRef> {
        let reference = FileRef::new(bytes);
        self.store
            .put_immutable(&catalog_key(table, &reference), bytes)
            .await
            .context(StoreSnafu)?;
        Ok(reference)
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
        let (head, snapshot, head_bytes) = read_head(&self.store).await?;
        ensure!(
            &snapshot == expected,
            StaleSnapshotSnafu {
                id: &expected.snapshot_id,
            }
        );
        let files = publication_delta(&self.store, &head, previous).await?;
        verify_publication_files(&self.store, &files).await?;
        Ok((head_bytes, files.into_keys().collect()))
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
}

fn blob_reference(reference: FileRef) -> BlobRef {
    BlobRef {
        uris: vec![blob_key(&reference.digest)],
        digests: vec![reference.digest],
        size: reference.size,
        ..Default::default()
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
    progress.emit(UploadEvent::Preparing);
    let (head, snapshot, head_bytes) = read_head(source).await?;
    let previous = if target.exists(HEAD).await.context(StoreSnafu)? {
        Some(read_head(target).await?.0)
    } else {
        None
    };
    let files = publication_delta(source, &head, previous.as_ref()).await?;
    if previous.as_ref() == Some(&head) {
        progress.emit(UploadEvent::Complete);
        return Ok(snapshot);
    }
    for (key, reference) in files {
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
    }
    progress.emit(UploadEvent::PublishingHead);
    target
        .put_mutable(HEAD, &head_bytes)
        .await
        .context(StoreSnafu)?;
    progress.emit(UploadEvent::Complete);
    Ok(snapshot)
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
    .map(|table| {
        let reference = table.reference(snapshot);
        (catalog_key(table, reference), reference)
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
                .model
                .metadata
                .keys()
                .any(|key| key.starts_with("_refnix_")),
        InvalidModelSnafu {
            id,
            reason: "model ID is empty or metadata uses a reserved field",
        }
    );
    let mut paths = HashSet::new();
    for file in &record.model.files {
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
        let model = serde_json::to_value(&record.model).context(JsonSnafu { key: id })?;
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
            .is_some_and(|part| part.eq_ignore_ascii_case(".refnix"))
        && path.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && !part.contains(':')
                && !part.ends_with(['.', ' '])
                && !part.to_ascii_lowercase().ends_with(".refnix-part")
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
