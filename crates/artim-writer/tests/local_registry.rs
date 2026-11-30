use artim_core::{
    ArtifactFile, LocalStore, Model, ModelRecord, ObjectStore, ReadStore, SnapshotReader,
    registry::{
        CatalogTable, Error as ReadError, FileRef, Head, catalog_key, read_head, snapshot_key,
    },
    store::Error as StoreError,
};
use artim_writer::{Error, RegistryWriter, UploadEvent, UploadProgress};
use async_trait::async_trait;
use std::sync::Arc;

fn model(id: &str) -> ModelRecord {
    ModelRecord {
        id: id.into(),
        model: Model::default(),
        schema: None,
        published_at: None,
    }
}

#[tokio::test]
async fn publication_is_idempotent_and_readers_stay_pinned() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let mut first_model = model("model:first");
    let id = writer.stage_model(first_model.clone()).await.unwrap();
    assert_eq!(writer.stage_model(first_model.clone()).await.unwrap(), id);
    let first = writer.publish().await.unwrap();
    assert!(first.published_at.is_some());
    first_model.published_at = first.published_at;
    let pinned = SnapshotReader::open_local(root.path(), None).await.unwrap();
    assert_eq!(writer.publish().await.unwrap(), first);
    assert_eq!(writer.stage_model(first_model.clone()).await.unwrap(), id);
    assert_eq!(writer.publish().await.unwrap(), first);
    let mut second_model = model("model:second");
    writer.stage_model(second_model.clone()).await.unwrap();
    let second = writer.publish().await.unwrap();
    assert!(second.published_at.is_some());
    second_model.published_at = second.published_at;
    assert_eq!(second.sequence, first.sequence + 1);
    let latest = SnapshotReader::open_local(root.path(), None).await.unwrap();
    let reopened = SnapshotReader::open_local(root.path(), Some(&first.snapshot_id))
        .await
        .unwrap();
    let (older, newest) = tokio::join!(pinned.get(&second_model.id), latest.get(&second_model.id));
    assert!(older.unwrap().is_none());
    assert_eq!(newest.unwrap(), Some(second_model));
    assert_eq!(
        latest.get(&first_model.id).await.unwrap(),
        Some(first_model.clone())
    );
    assert_eq!(
        reopened.models().await.unwrap().as_slice(),
        std::slice::from_ref(&first_model)
    );
    let mut conflict = first_model;
    conflict.model.name = "updated".into();
    writer.stage_model(conflict).await.unwrap();
    assert!(matches!(
        writer.publish().await,
        Err(Error::Conflict { .. })
    ));
    assert_eq!(
        SnapshotReader::open_local(root.path(), None)
            .await
            .unwrap()
            .snapshot(),
        &second
    );
}

#[tokio::test]
async fn publishing_from_legacy_catalog_preserves_unknown_times() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let store = LocalStore::new(root.path());
    let mut legacy = writer.publish().await.unwrap();
    let models =
        b"{\"_refnix_id\":\"model:legacy\",\"_refnix_release_seq\":1,\"_refnix_size\":0}\n";
    legacy.model_catalog = FileRef::new(models);
    legacy.published_at = None;
    store
        .put_immutable(
            &catalog_key(CatalogTable::Models, &legacy.model_catalog),
            models,
        )
        .await
        .unwrap();
    let bytes = serde_json::to_vec(&legacy).unwrap();
    let reference = FileRef::new(&bytes);
    store
        .put_immutable(&snapshot_key(&reference), &bytes)
        .await
        .unwrap();
    let head = serde_json::to_vec(&Head::new(&legacy, reference)).unwrap();
    store.put_mutable("HEAD", &head).await.unwrap();

    writer.stage_model(model("model:new")).await.unwrap();
    let published = writer.publish().await.unwrap();
    let reader = SnapshotReader::open_local(root.path(), None).await.unwrap();
    let models = reader.models().await.unwrap();
    assert_eq!(models[0].id, "model:legacy");
    assert_eq!(models[0].published_at, None);
    assert_eq!(models[1].published_at, published.published_at);
    let pinned = SnapshotReader::open_local(root.path(), Some(&legacy.snapshot_id))
        .await
        .unwrap();
    assert_eq!(pinned.snapshot().published_at, None);
}

#[tokio::test]
async fn verifies_managed_blob_before_replacing_head() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let first = writer.publish().await.unwrap();
    let mut record = model("model:managed");
    let blob = writer.store_blob(b"weights").await.unwrap();
    let path = root.path().join(&blob.uris[0]);
    record.model.files.push(ArtifactFile {
        path: "weights.bin".into(),
        blob,
        ..Default::default()
    });
    writer.stage_model(record).await.unwrap();
    std::fs::write(&path, b"corrupt").unwrap();
    assert!(matches!(
        writer.publish().await,
        Err(Error::Read {
            source: ReadError::DigestMismatch { .. }
        })
    ));
    assert_eq!(
        SnapshotReader::open_local(root.path(), None)
            .await
            .unwrap()
            .snapshot(),
        &first
    );
    std::fs::write(path, b"weights").unwrap();
    assert_eq!(writer.publish().await.unwrap().sequence, 2);
}

#[tokio::test]
async fn verifies_catalogs_and_historical_snapshot_bytes() {
    let root = tempfile::tempdir().unwrap();
    let registry = RegistryWriter::init(root.path()).await.unwrap();
    registry.stage_model(model("model:one")).await.unwrap();
    let first = registry.publish().await.unwrap();
    let store = LocalStore::new(root.path());
    let (old_head, _, _) = read_head(&store).await.unwrap();
    registry.stage_model(model("model:two")).await.unwrap();
    let latest = registry.publish().await.unwrap();
    let catalog = root.path().join(format!(
        "catalogs/models/{}.jsonl",
        latest.model_catalog.digest.path()
    ));
    std::fs::write(catalog, b"changed").unwrap();
    let reader = SnapshotReader::open_local(root.path(), None).await.unwrap();
    assert!(matches!(
        reader.models().await,
        Err(ReadError::DigestMismatch { .. })
    ));
    let old_manifest = root.path().join(format!(
        "snapshots/{}.json",
        old_head.snapshot.digest.path()
    ));
    std::fs::write(old_manifest, b"changed").unwrap();
    assert!(matches!(
        SnapshotReader::open_local(root.path(), Some(&first.snapshot_id)).await,
        Err(ReadError::DigestMismatch { .. })
    ));
}

#[tokio::test]
async fn binary_head_reports_a_rebuild_requirement() {
    let root = tempfile::tempdir().unwrap();
    let registry = RegistryWriter::init(root.path()).await.unwrap();
    std::fs::write(root.path().join("HEAD"), b"\x0a\x00\xff").unwrap();
    assert!(matches!(
        SnapshotReader::open_local(root.path(), None).await,
        Err(ReadError::HeadFormat { .. })
    ));
    assert!(matches!(
        registry.publish().await,
        Err(Error::Read {
            source: ReadError::HeadFormat { .. }
        })
    ));
}

struct FailingTarget {
    local: LocalStore,
    key: String,
    fail_reads: bool,
}

#[async_trait]
impl ReadStore for FailingTarget {
    async fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        if self.fail_reads {
            self.check(key)?;
        }
        self.local.get(key).await
    }
    async fn exists(&self, key: &str) -> Result<bool, StoreError> {
        self.local.exists(key).await
    }
}

#[async_trait]
impl ObjectStore for FailingTarget {
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.check(key)?;
        self.local.put_immutable(key, bytes).await
    }
    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.check(key)?;
        self.local.put_mutable(key, bytes).await
    }
}

impl FailingTarget {
    fn check(&self, key: &str) -> Result<(), StoreError> {
        if key != self.key {
            return Ok(());
        }
        Err(StoreError::Remote {
            operation: "injecting write failure",
            key: key.into(),
            source: std::io::Error::other("injected").into(),
        })
    }
}

#[tokio::test]
async fn interrupted_export_keeps_previous_head_and_can_resume() {
    let directory = tempfile::tempdir().unwrap();
    let source = RegistryWriter::init(directory.path().join("source"))
        .await
        .unwrap();
    let target = LocalStore::new(directory.path().join("target"));
    source.stage_model(model("model:one")).await.unwrap();
    let first = source.publish().await.unwrap();
    source.export_to(&first, &target).await.unwrap();
    let head = target.get("HEAD").await.unwrap();
    let first_reader = SnapshotReader::open_store(Arc::new(target.clone()))
        .await
        .unwrap();
    source.stage_model(model("model:two")).await.unwrap();
    let latest = source.publish().await.unwrap();
    for key in [
        format!(
            "catalogs/models/{}.jsonl",
            latest.model_catalog.digest.path()
        ),
        "HEAD".into(),
    ] {
        let failed = FailingTarget {
            key,
            local: target.clone(),
            fail_reads: false,
        };
        assert!(source.export_to(&latest, &failed).await.is_err());
        assert_eq!(target.get("HEAD").await.unwrap(), head);
    }
    source.export_to(&latest, &target).await.unwrap();
    assert!(first_reader.get("model:two").await.unwrap().is_none());
    let current = SnapshotReader::open_store(Arc::new(target)).await.unwrap();
    assert!(current.get("model:two").await.unwrap().is_some());
}

#[tokio::test]
async fn export_reuses_published_blobs_and_copies_intermediate_snapshots() {
    let directory = tempfile::tempdir().unwrap();
    let source_root = directory.path().join("source");
    let source = RegistryWriter::init(&source_root).await.unwrap();
    let target = LocalStore::new(directory.path().join("target"));

    let blob = source
        .store_blob(b"already published weights")
        .await
        .unwrap();
    let blob_key = blob.uris[0].clone();
    let mut original = model("model:original");
    original.model.files.push(ArtifactFile {
        path: "weights.bin".into(),
        blob,
        ..Default::default()
    });
    source.stage_model(original).await.unwrap();
    let first = source.publish().await.unwrap();
    source.export_to(&first, &target).await.unwrap();

    source
        .stage_model(model("model:intermediate"))
        .await
        .unwrap();
    let intermediate = source.publish().await.unwrap();
    source.stage_model(model("model:latest")).await.unwrap();
    let latest = source.publish().await.unwrap();

    let (previous, _, _) = read_head(&target).await.unwrap();
    let (_, keys) = source
        .publication_files_since(&latest, Some(&previous))
        .await
        .unwrap();
    assert!(!keys.contains(&blob_key));
    assert!(!keys.contains(&catalog_key(
        CatalogTable::ModelFiles,
        &first.model_files_catalog
    )));
    assert!(keys.contains(&catalog_key(
        CatalogTable::Models,
        &intermediate.model_catalog
    )));

    let target_with_blocked_blob = FailingTarget {
        key: blob_key,
        local: target.clone(),
        fail_reads: true,
    };
    source
        .export_to(&latest, &target_with_blocked_blob)
        .await
        .unwrap();
    let reader = SnapshotReader::open_store_at(Arc::new(target.clone()), &intermediate.snapshot_id)
        .await
        .unwrap();
    assert!(reader.get("model:intermediate").await.unwrap().is_some());
    assert!(reader.get("model:latest").await.unwrap().is_none());

    let target_with_blocked_head_write = FailingTarget {
        key: "HEAD".into(),
        local: target,
        fail_reads: false,
    };
    source
        .export_to(&latest, &target_with_blocked_head_write)
        .await
        .unwrap();
}

#[tokio::test]
async fn export_rejects_a_destination_outside_source_history() {
    let directory = tempfile::tempdir().unwrap();
    let source = RegistryWriter::init(directory.path().join("source"))
        .await
        .unwrap();
    let target_root = directory.path().join("target");
    let target_writer = RegistryWriter::init(&target_root).await.unwrap();
    let target = LocalStore::new(&target_root);
    target_writer.publish().await.unwrap();
    let previous_head = target.get("HEAD").await.unwrap();

    source.publish().await.unwrap();
    source.stage_model(model("model:new")).await.unwrap();
    let latest = source.publish().await.unwrap();
    assert!(matches!(
        source.export_to(&latest, &target).await,
        Err(Error::DivergedHistory)
    ));
    assert_eq!(target.get("HEAD").await.unwrap(), previous_head);
}

#[tokio::test]
async fn export_reports_progress_and_completes_only_after_head_is_written() {
    let directory = tempfile::tempdir().unwrap();
    let source = RegistryWriter::init(directory.path().join("source"))
        .await
        .unwrap();
    let mut record = model("model:weights");
    let bytes = b"managed weights";
    let blob = source.store_blob(bytes).await.unwrap();
    let key = blob.uris[0].clone();
    record.model.files.push(ArtifactFile {
        path: "weights.bin".into(),
        blob,
        ..Default::default()
    });
    source.stage_model(record).await.unwrap();
    let snapshot = source.publish().await.unwrap();
    let (sender, events) = std::sync::mpsc::channel();
    let progress = UploadProgress::new(move |event| {
        let step = match event {
            UploadEvent::Preparing => "preparing",
            UploadEvent::Bytes {
                path,
                completed,
                total,
            } => {
                assert_eq!(path, Some(key.as_str()));
                assert_eq!(total, bytes.len() as u64);
                if completed != total {
                    return;
                }
                "transferred"
            }
            UploadEvent::Verifying => "verifying",
            UploadEvent::PublishingHead => "head",
            UploadEvent::Complete => "complete",
            UploadEvent::CommittingFiles => unreachable!(),
        };
        sender.send(step).unwrap();
    });
    let target = LocalStore::new(directory.path().join("target"));
    let interrupted = FailingTarget {
        local: target.clone(),
        key: "HEAD".into(),
        fail_reads: false,
    };
    assert!(
        source
            .export_to_with_progress(&snapshot, &interrupted, &progress)
            .await
            .is_err()
    );
    assert_eq!(
        events.try_iter().collect::<Vec<_>>(),
        ["preparing", "transferred", "verifying", "head"]
    );
    source
        .export_to_with_progress(&snapshot, &target, &progress)
        .await
        .unwrap();
    assert_eq!(events.try_iter().last(), Some("complete"));
}

#[tokio::test]
async fn streams_managed_blob_and_rejects_corruption_without_advancing_head() {
    use artim_core::{registry::FileRef, sha256, store::hash_reader};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("registry");
    let source = directory.path().join("weights.bin");
    let writer = RegistryWriter::init(&root).await.unwrap();
    let first = writer.publish().await.unwrap();

    let mut file = tokio::fs::File::create(&source).await.unwrap();
    let size = 33 * 1024 * 1024 + 17;
    tokio::io::copy(&mut tokio::io::repeat(0xa7).take(size), &mut file)
        .await
        .unwrap();
    file.flush().await.unwrap();
    drop(file);

    let wrong = FileRef {
        size,
        digest: sha256(b"wrong"),
    };
    let mut input = tokio::fs::File::open(&source).await.unwrap();
    assert!(matches!(
        writer.store_blob_stream(&mut input, Some(&wrong)).await,
        Err(Error::Store {
            source: StoreError::Integrity { .. }
        })
    ));
    assert_eq!(std::fs::read_dir(root.join("blobs")).unwrap().count(), 0);

    let mut input = tokio::fs::File::open(&source).await.unwrap();
    let expected = hash_reader(&mut input, artim_core::Algorithm::Sha256)
        .await
        .unwrap();
    let mut input = tokio::fs::File::open(&source).await.unwrap();
    let blob = writer
        .store_blob_stream(&mut input, Some(&expected))
        .await
        .unwrap();
    assert_eq!(blob, writer.store_blob_file(&source).await.unwrap());

    let key = blob.uris[0].clone();
    let mut record = model("model:large");
    record.model.files.push(ArtifactFile {
        path: "weights.bin".into(),
        blob,
        ..Default::default()
    });
    writer.stage_model(record).await.unwrap();
    std::fs::write(root.join(&key), b"corrupt").unwrap();
    assert!(matches!(
        writer.store_blob_file(&source).await,
        Err(Error::Store {
            source: StoreError::ImmutableConflict { .. }
        })
    ));
    assert!(writer.publish().await.is_err());
    assert_eq!(
        SnapshotReader::open_local(&root, None)
            .await
            .unwrap()
            .snapshot(),
        &first
    );

    std::fs::remove_file(root.join(&key)).unwrap();
    writer.store_blob_file(&source).await.unwrap();
    let latest = writer.publish().await.unwrap();
    let target = LocalStore::new(directory.path().join("mirror"));
    writer.export_to(&latest, &target).await.unwrap();
    let mut found = target.open(&key).await.unwrap();
    assert_eq!(
        hash_reader(&mut found, artim_core::Algorithm::Sha256)
            .await
            .unwrap(),
        expected
    );
}
