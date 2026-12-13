use artim_core::{
    ArtifactFile, CasCondition, LocalStore, Model, ModelRecord, ObjectStore, ObjectVersion,
    ReadStore, SnapshotReader,
    registry::{
        CatalogTable, Error as ReadError, FileRef, Head, catalog_key, read_head, snapshot_key,
    },
    store::Error as StoreError,
};
use artim_writer::{Error, GcOptions, RegistryWriter, UploadEvent, UploadProgress};
use async_trait::async_trait;
use std::sync::Arc;

fn model(id: &str) -> ModelRecord {
    ModelRecord {
        id: id.into(),
        artifact: Model::default(),
        schema: None,
        published_at: None,
    }
}

#[tokio::test]
async fn old_catalog_format_requires_a_new_registry_before_publishing() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    writer.publish().await.unwrap();
    let store = LocalStore::new(root.path());
    let mut head: serde_json::Value =
        serde_json::from_slice(&store.get("HEAD").await.unwrap()).unwrap();
    assert_eq!(head["format"], 3);
    head["format"] = 1.into();
    let old = serde_json::to_vec(&head).unwrap();
    store.put_mutable("HEAD", &old).await.unwrap();

    assert!(matches!(
        SnapshotReader::open_local(root.path(), None).await,
        Err(ReadError::OldCatalogFormat)
    ));
    assert!(matches!(
        writer.publish().await,
        Err(Error::Read {
            source: ReadError::OldCatalogFormat
        })
    ));
    assert_eq!(store.get("HEAD").await.unwrap(), old);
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
    conflict.artifact.name = "updated".into();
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
    let models = b"{\"_artim_id\":\"model:legacy\",\"_artim_release_seq\":1,\"_artim_size\":0}\n";
    legacy.model_catalog = artim_core::registry::Catalog::Plain(FileRef::new(models));
    legacy.published_at = None;
    let empty = FileRef::new(&[]);
    legacy.model_files_catalog = artim_core::registry::Catalog::Plain(empty.clone());
    legacy.groups = artim_core::registry::Catalog::Plain(empty.clone());
    for table in [CatalogTable::ModelFiles, CatalogTable::Groups] {
        store
            .put_immutable(&catalog_key(table, &empty), &[])
            .await
            .unwrap();
    }
    store
        .put_immutable(
            &catalog_key(CatalogTable::Models, &FileRef::new(models)),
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
    let mut head = serde_json::to_value(Head::new(&legacy, reference)).unwrap();
    head["format"] = 2.into();
    store
        .put_mutable("HEAD", &serde_json::to_vec(&head).unwrap())
        .await
        .unwrap();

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
    record.artifact.files.push(ArtifactFile {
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
    let catalog = root.path().join(catalog_key(
        CatalogTable::Models,
        latest.model_catalog.parts().last().unwrap(),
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
    async fn get_versioned(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, ObjectVersion)>, StoreError> {
        if self.fail_reads {
            self.check(key)?;
        }
        self.local.get_versioned(key).await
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
    async fn put_mutable_cas(
        &self,
        key: &str,
        bytes: &[u8],
        expected: &CasCondition,
    ) -> Result<(), StoreError> {
        self.check(key)?;
        self.local.put_mutable_cas(key, bytes, expected).await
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
        catalog_key(
            CatalogTable::Models,
            latest.model_catalog.parts().last().unwrap(),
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
    // Exercise prefix reuse above the small-listing threshold.
    original.artifact.description = "x".repeat(16 * 1024);
    original.artifact.files.push(ArtifactFile {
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
    assert_eq!(latest.model_catalog.parts().len(), 3);
    for r in latest.model_catalog.parts() {
        let key = catalog_key(CatalogTable::Models, r);
        assert!(key.ends_with(".jsonl"));
        let bytes = std::fs::read(source_root.join(key)).unwrap();
        assert_eq!(FileRef::new(&bytes), *r);
        assert!(bytes.ends_with(b"\n"));
        let row: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(row["_artim_id"].is_string());
    }
    assert!(
        latest
            .model_catalog
            .parts()
            .starts_with(first.model_catalog.parts())
    );
    for table in [CatalogTable::Models, CatalogTable::ModelFiles] {
        let catalog = table.reference(&first);
        for r in catalog.parts() {
            assert!(!keys.contains(&catalog_key(table, r)));
        }
    }
    assert!(keys.contains(&catalog_key(
        CatalogTable::Models,
        intermediate.model_catalog.parts().last().unwrap()
    )));
    assert!(keys.iter().all(|key| !key.starts_with("staging/")));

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
    record.artifact.files.push(ArtifactFile {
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
    record.artifact.files.push(ArtifactFile {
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

#[tokio::test]
async fn local_cas_rejects_concurrent_head_update() {
    let directory = tempfile::tempdir().unwrap();
    let store = LocalStore::new(directory.path());
    assert!(store.get_versioned("HEAD").await.unwrap().is_none());

    store
        .put_mutable_cas("HEAD", b"v1", &CasCondition::CreateOnly)
        .await
        .unwrap();
    let (bytes, v1) = store.get_versioned("HEAD").await.unwrap().unwrap();
    assert_eq!(bytes, b"v1");

    // Duplicate CreateOnly must fail with CasConflict.
    let duplicate = store
        .put_mutable_cas("HEAD", b"v2", &CasCondition::CreateOnly)
        .await;
    assert!(matches!(
        duplicate,
        Err(StoreError::CasConflict { ref key }) if key == "HEAD"
    ));

    // Matching version succeeds.
    store
        .put_mutable_cas("HEAD", b"v2", &CasCondition::Matches(v1.clone()))
        .await
        .unwrap();
    let (bytes, v2) = store.get_versioned("HEAD").await.unwrap().unwrap();
    assert_eq!(bytes, b"v2");
    assert_ne!(v1, v2);

    // Stale version fails with CasConflict and leaves v2 untouched.
    let stale = store
        .put_mutable_cas("HEAD", b"v3", &CasCondition::Matches(v1))
        .await;
    assert!(matches!(
        stale,
        Err(StoreError::CasConflict { ref key }) if key == "HEAD"
    ));
    assert_eq!(store.get("HEAD").await.unwrap(), b"v2");
}

#[tokio::test]
async fn concurrent_local_publish_serializes_cleanly() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().to_path_buf();
    let writer = RegistryWriter::init(&root).await.unwrap();

    // Publish initial snapshot so subsequent concurrent writers race on advancing HEAD.
    writer.stage_model(model("model:base")).await.unwrap();
    writer.publish().await.unwrap();

    let mut tasks = Vec::new();
    for i in 0..6 {
        let root = root.clone();
        tasks.push(tokio::spawn(async move {
            let writer = RegistryWriter::open_local(root);
            writer
                .stage_model(model(&format!("model:worker-{i}")))
                .await
                .unwrap();
            writer.publish().await.unwrap()
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let reader = SnapshotReader::open_local(&root, None).await.unwrap();
    let mut ids: Vec<_> = reader
        .models()
        .await
        .unwrap()
        .into_iter()
        .map(|record| record.id)
        .collect();
    ids.sort();
    assert_eq!(
        ids,
        vec![
            "model:base",
            "model:worker-0",
            "model:worker-1",
            "model:worker-2",
            "model:worker-3",
            "model:worker-4",
            "model:worker-5",
        ]
    );
}

struct RacingTarget {
    local: LocalStore,
    competing_head: Vec<u8>,
}

#[async_trait]
impl ReadStore for RacingTarget {
    async fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        self.local.get(key).await
    }
    async fn exists(&self, key: &str) -> Result<bool, StoreError> {
        self.local.exists(key).await
    }
    async fn get_versioned(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, ObjectVersion)>, StoreError> {
        self.local.get_versioned(key).await
    }
}

#[async_trait]
impl ObjectStore for RacingTarget {
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.local.put_immutable(key, bytes).await
    }
    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        self.local.put_mutable(key, bytes).await
    }
    async fn put_mutable_cas(
        &self,
        key: &str,
        bytes: &[u8],
        expected: &CasCondition,
    ) -> Result<(), StoreError> {
        if key == "HEAD" {
            // Simulate a concurrent writer updating HEAD right before our CAS lands.
            self.local.put_mutable("HEAD", &self.competing_head).await?;
        }
        self.local.put_mutable_cas(key, bytes, expected).await
    }
}

#[tokio::test]
async fn sync_store_rejects_concurrent_target_head_change() {
    let directory = tempfile::tempdir().unwrap();
    let source = RegistryWriter::init(directory.path().join("source"))
        .await
        .unwrap();
    source.stage_model(model("model:first")).await.unwrap();
    let first = source.publish().await.unwrap();

    let target_local = LocalStore::new(directory.path().join("target"));
    source.export_to(&first, &target_local).await.unwrap();

    source.stage_model(model("model:second")).await.unwrap();
    let second = source.publish().await.unwrap();

    let competing_head = b"{\"competing\":\"head\"}".to_vec();
    let racing = RacingTarget {
        local: target_local.clone(),
        competing_head: competing_head.clone(),
    };
    let error = source.export_to(&second, &racing).await.unwrap_err();
    assert!(matches!(
        error,
        Error::Store {
            source: StoreError::CasConflict { ref key }
        } if key == "HEAD"
    ));
    // Target HEAD must still hold the competing writer's bytes, not ours.
    assert_eq!(target_local.get("HEAD").await.unwrap(), competing_head);
}

#[tokio::test]
async fn remove_compact_and_gc_reclaims_unreferenced_blobs_and_snapshots() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let writer = RegistryWriter::init(root).await.unwrap();

    let kept_blob = writer.store_blob(b"kept-weights").await.unwrap();
    let dropped_blob = writer.store_blob(b"dropped-weights").await.unwrap();
    let orphan_blob = writer.store_blob(b"never-published-orphan").await.unwrap();

    let mut kept = model("model:keep");
    kept.artifact.files.push(ArtifactFile {
        path: "keep.bin".into(),
        blob: kept_blob.clone(),
        ..Default::default()
    });
    let mut dropped = model("model:drop");
    dropped.artifact.files.push(ArtifactFile {
        path: "drop.bin".into(),
        blob: dropped_blob.clone(),
        ..Default::default()
    });

    writer.stage_model(kept).await.unwrap();
    writer.stage_model(dropped).await.unwrap();
    writer
        .stage_group(
            "group:uses-drop".into(),
            artim_core::model_group::ModelGroup {
                mode: "test".into(),
                runtime: artim_core::model_group::GroupRuntime {
                    name: "onnx".into(),
                    version: None,
                    notes: None,
                },
                quantization: None,
                description: None,
                recommended: false,
                features: Vec::new(),
                preparation_bytes: None,
                members: vec![artim_core::model_group::GroupMember {
                    name: "main".into(),
                    model_id: "model:drop".into(),
                    description: None,
                    entrypoint: Some("drop.bin".into()),
                    install_paths: Default::default(),
                }],
            },
        )
        .await
        .unwrap();
    let first = writer.publish().await.unwrap();
    assert_eq!(first.sequence, 1);

    // Grace period protects recently written orphan blobs.
    let guarded = writer.gc(GcOptions::default()).await.unwrap();
    assert_eq!(guarded.deleted_objects, 0);
    assert_eq!(guarded.skipped_recent_objects, 1);

    // Dry run reports the orphan without deleting it.
    let dry = writer
        .gc(GcOptions {
            dry_run: true,
            min_age: std::time::Duration::ZERO,
        })
        .await
        .unwrap();
    assert_eq!(dry.deleted_objects, 1);
    assert_eq!(dry.deleted_keys, vec![orphan_blob.uris[0].clone()]);
    assert!(
        LocalStore::new(root)
            .exists(&orphan_blob.uris[0])
            .await
            .unwrap()
    );

    // Removing a model still referenced by a group must be rejected.
    writer
        .stage_remove_model("model:drop".into())
        .await
        .unwrap();
    assert!(matches!(
        writer.publish().await,
        Err(Error::GroupMember { .. })
    ));

    // Removing the group together with the model succeeds.
    writer
        .stage_remove_group("group:uses-drop".into())
        .await
        .unwrap();
    let second = writer.publish().await.unwrap();
    assert_eq!(second.sequence, 2);
    assert!(second.parent.is_some());

    // Before compact, parent snapshot still references dropped_blob, so GC only reclaims orphan_blob.
    let before_compact = writer
        .gc(GcOptions {
            dry_run: false,
            min_age: std::time::Duration::ZERO,
        })
        .await
        .unwrap();
    assert_eq!(
        before_compact.deleted_keys,
        vec![orphan_blob.uris[0].clone()]
    );
    assert!(
        LocalStore::new(root)
            .exists(&dropped_blob.uris[0])
            .await
            .unwrap()
    );

    // Compact collapses history into a fresh root snapshot (sequence 1, parent None).
    let compacted = writer.compact().await.unwrap();
    assert_eq!(compacted.sequence, 1);
    assert!(compacted.parent.is_none());

    // GC now reclaims old snapshots, old catalogs, and dropped_blob, keeping kept_blob intact.
    let after_compact = writer
        .gc(GcOptions {
            dry_run: false,
            min_age: std::time::Duration::ZERO,
        })
        .await
        .unwrap();
    assert!(after_compact.deleted_keys.contains(&dropped_blob.uris[0]));
    assert!(!after_compact.deleted_keys.contains(&kept_blob.uris[0]));

    let store = LocalStore::new(root);
    assert!(!store.exists(&dropped_blob.uris[0]).await.unwrap());
    assert!(store.exists(&kept_blob.uris[0]).await.unwrap());

    let reader = SnapshotReader::open_local(root, None).await.unwrap();
    let models = reader.models().await.unwrap();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id, "model:keep");
    assert!(reader.groups().await.unwrap().is_empty());
}

#[tokio::test]
async fn gc_preserves_staged_weights_and_rejects_an_unrepresentable_age() {
    let directory = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(directory.path()).await.unwrap();
    writer.publish().await.unwrap();
    let staged = writer.store_blob(b"staged").await.unwrap();
    let orphan = writer.store_blob(b"orphan").await.unwrap();
    let mut candidate = model("model:staged");
    candidate.artifact.files.push(ArtifactFile {
        path: "weights.bin".into(),
        blob: staged.clone(),
        ..Default::default()
    });
    writer.stage_model(candidate).await.unwrap();

    let invalid = writer
        .gc(GcOptions {
            min_age: std::time::Duration::MAX,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(invalid, Error::InvalidGcAge));

    let report = writer
        .gc(GcOptions {
            min_age: std::time::Duration::ZERO,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(report.deleted_keys, orphan.uris);
    writer.publish().await.unwrap();
    assert!(
        LocalStore::new(directory.path())
            .exists(&staged.uris[0])
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn merging_small_segments_keeps_old_snapshots_readable() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    for i in 0..16 {
        let mut row = model(&format!("a{i}"));
        row.artifact.description = "x".repeat(16 * 1024);
        writer.stage_artifact(row).await.unwrap();
        writer.publish().await.unwrap();
    }
    let old = writer.publish().await.unwrap();
    assert_eq!(old.model_catalog.parts().len(), 16);
    writer.stage_artifact(model("last")).await.unwrap();
    let current = writer.publish().await.unwrap();
    assert_eq!(current.model_catalog.parts().len(), 1);
    let pinned = SnapshotReader::open_local(root.path(), Some(&old.snapshot_id))
        .await
        .unwrap();
    assert_eq!(pinned.artifacts().await.unwrap().len(), 16);
    let fresh = SnapshotReader::open_local(root.path(), None).await.unwrap();
    assert_eq!(fresh.artifacts().await.unwrap().len(), 17);
}

#[tokio::test]
async fn sqlite_staging_recovers_across_head_and_rejects_future_migrations() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let id = writer.stage_artifact(model("one")).await.unwrap();
    let path = root.path().join("staging/writer.sqlite");
    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    // Prepared locally, but HEAD never advanced.
    db.execute("UPDATE pending SET publishing='interrupted'", [])
        .unwrap();
    let first = RegistryWriter::open_local(root.path())
        .publish()
        .await
        .unwrap();
    assert_eq!(first.sequence, 1);
    let removal = writer.stage_remove_artifact("one".into()).await.unwrap();
    assert_ne!(removal, id);
    let bytes: Vec<u8> = db
        .query_row("SELECT record FROM pending", [], |r| r.get(0))
        .unwrap();
    let second = writer.publish().await.unwrap();
    // Restore exactly the durable state after HEAD but before cleanup.
    db.execute(
        "INSERT INTO pending VALUES (?,?,?)",
        rusqlite::params![removal, bytes, second.snapshot_id],
    )
    .unwrap();
    assert_eq!(writer.publish().await.unwrap(), second);
    db.execute_batch("PRAGMA user_version=99").unwrap();
    assert!(writer.stage_artifact(model("two")).await.is_err());
    let reader = SnapshotReader::open_local(root.path(), None).await.unwrap();
    assert_eq!(reader.snapshot(), &second);
    assert!(reader.artifacts().await.unwrap().is_empty());
}

#[tokio::test]
async fn small_listings_use_one_get_and_preserve_incremental_files_and_history() {
    let root = tempfile::tempdir().unwrap();
    let writer = RegistryWriter::init(root.path()).await.unwrap();
    let blob = writer.store_blob(b"shared").await.unwrap();
    let mut snapshots = Vec::new();
    for i in 0..3 {
        let mut row = model(&format!("model:{i}"));
        row.artifact.files.push(ArtifactFile {
            path: "tokenizer.json".into(),
            blob: blob.clone(),
            ..Default::default()
        });
        writer.stage_artifact(row).await.unwrap();
        let snap = writer.publish().await.unwrap();
        assert_eq!(snap.model_catalog.parts().len(), 1);
        assert_eq!(snap.model_files_catalog.parts().len(), i + 1);
        snapshots.push(snap);
    }
    let mut large = model("model:large");
    large.artifact.description = "x".repeat(16 * 1024);
    writer.stage_artifact(large).await.unwrap();
    let expanded = writer.publish().await.unwrap();
    assert_eq!(expanded.model_catalog.parts().len(), 2);
    assert!(
        expanded
            .model_catalog
            .parts()
            .starts_with(snapshots[2].model_catalog.parts())
    );
    assert_eq!(
        expanded.model_files_catalog,
        snapshots[2].model_files_catalog
    );
    writer
        .stage_remove_artifact("model:large".into())
        .await
        .unwrap();
    let small = writer.publish().await.unwrap();
    assert_eq!(small.model_catalog, snapshots[2].model_catalog);
    for (i, snap) in snapshots.iter().enumerate() {
        let pinned = SnapshotReader::open_local(root.path(), Some(&snap.snapshot_id))
            .await
            .unwrap();
        assert_eq!(pinned.artifacts().await.unwrap().len(), i + 1);
    }
}
