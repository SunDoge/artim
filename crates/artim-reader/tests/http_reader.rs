use artim_core::{
    ArtifactFile, ArtifactSource, BlobRef, LicenseDocument, Model, ModelRecord, blake3, sha256,
};
use artim_reader::{
    ArtimReader, DownloadEvent, GroupMember, GroupRuntime, ModelGroup, ModelVersionFilter,
    model_installation,
};
use artim_writer::RegistryWriter;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

fn group_manifest(entries: &[(&str, &str)], entrypoint: &str) -> ModelGroup {
    ModelGroup {
        mode: "vision".into(),
        runtime: GroupRuntime {
            name: "test-runtime".into(),
            version: Some("1.0".into()),
            notes: None,
        },
        quantization: Some("Q4_K_M".into()),
        description: Some("Image and text inputs".into()),
        recommended: true,
        features: vec![],
        preparation_bytes: None,
        members: entries
            .iter()
            .map(|(name, id)| GroupMember {
                name: (*name).into(),
                model_id: (*id).into(),
                description: Some(format!("Required {name} component")),
                entrypoint: Some(entrypoint.into()),
                install_paths: Default::default(),
            })
            .collect(),
    }
}

#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_needs_only_head_snapshot_and_catalog_over_http() {
    let root = tempfile::tempdir().unwrap();
    let registry_root = root.path().join("registry");
    let registry = RegistryWriter::init(&registry_root).await.unwrap();
    let blob = registry.store_blob(b"test graph").await.unwrap();
    registry
        .stage_model(ModelRecord {
            id: "model:http-sql@1.0.0".into(),
            schema: None,
            published_at: None,
            artifact: serde_json::from_value(serde_json::json!({
                "name":"http-sql", "version":"1.0.0", "format":"onnx", "width":960,
                "files":[{"path":"runtime/model.onnx", "role":"weight", "blob":blob}],
            }))
            .unwrap(),
        })
        .await
        .unwrap();
    let snapshot = registry.publish().await.unwrap();
    let catalog_key = artim_core::registry::catalog_key(
        artim_core::registry::CatalogTable::Models,
        &snapshot.model_catalog.parts()[0],
    );
    let (head, _, _) =
        artim_core::registry::read_head(&artim_core::LocalStore::new(&registry_root))
            .await
            .unwrap();
    let static_root = root.path().join("static");
    for key in [
        "HEAD".to_owned(),
        format!("snapshots/{}.json", head.snapshot.digest.path()),
    ] {
        let path = static_root.join(&key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::copy(registry_root.join(key), path).unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server_root = static_root.clone();
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            serve(stream, server_root.clone(), Arc::default(), Arc::default())
                .await
                .unwrap();
        }
    });
    // Only HEAD and the snapshot are available on this HTTP server.
    let schema = ArtimReader::builder(&url)
        .cache_dir(root.path().join("schema-cache"))
        .database_schema()
        .await
        .unwrap();
    assert!(schema.tables["artifacts"].columns.contains_key("width"));
    assert!(!schema.tables["artifact_files"].columns["role"].optional);
    let path = static_root.join(&catalog_key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::copy(registry_root.join(&catalog_key), path).unwrap();
    let statement = "SELECT version FROM models WHERE width = 960 AND format = 'onnx'";
    let result = ArtimReader::builder(&url)
        .cache_dir(root.path().join("cache"))
        .sql(statement)
        .await
        .unwrap();
    assert_eq!(result["rows"], serde_json::json!([["1.0.0"]]));

    let files_key = artim_core::registry::catalog_key(
        artim_core::registry::CatalogTable::ModelFiles,
        &snapshot.model_files_catalog.parts()[0],
    );
    let files_path = static_root.join(&files_key);
    std::fs::create_dir_all(files_path.parent().unwrap()).unwrap();
    std::fs::copy(registry_root.join(files_key), files_path).unwrap();
    let result = ArtimReader::builder(&url).cache_dir(root.path().join("cache"))
        .sql("SELECT m.version, f.path, f.role, f.size FROM models AS m JOIN model_files AS f ON m._artim_id = f.model_id")
        .await.unwrap();
    assert_eq!(
        result["rows"],
        serde_json::json!([["1.0.0", "runtime/model.onnx", "weight", 10]])
    );

    let path = static_root.join(catalog_key);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 1;
    std::fs::write(path, bytes).unwrap();
    let files_only = ArtimReader::builder(&url)
        .cache_dir(root.path().join("fresh-cache"))
        .sql("SELECT model_id, path FROM model_files")
        .await
        .unwrap();
    assert_eq!(
        files_only["rows"],
        serde_json::json!([["model:http-sql@1.0.0", "runtime/model.onnx"]])
    );
    let error = ArtimReader::builder(&url)
        .cache_dir(root.path().join("fresh-cache"))
        .sql(statement)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        artim_reader::Error::Registry {
            source: artim_core::registry::Error::DigestMismatch { .. },
        }
    ));
    server.abort();
}

#[tokio::test]
async fn unnamed_model_downloads_keep_same_named_files_separate() {
    check_variant_downloads("", "").await;
}

#[tokio::test]
async fn variants_sharing_name_and_version_install_separately() {
    check_variant_downloads("encoder", "1.0.0").await;
}

async fn check_variant_downloads(name: &str, version: &str) {
    let root = tempfile::tempdir().unwrap();
    let registry_root = root.path().join("registry");
    let registry = RegistryWriter::init(&registry_root).await.unwrap();
    let models = [
        ("model:a/b", b"first".as_slice()),
        ("model:a:b", b"second".as_slice()),
    ];
    let tokenizer_bytes = br#"{"tokenizer":"shared"}"#;
    for (id, bytes) in models {
        let blob = registry.store_blob(bytes).await.unwrap();
        let tokenizer = registry.store_blob(tokenizer_bytes).await.unwrap();
        let model = Model {
            name: name.into(),
            version: version.into(),
            files: vec![
                ArtifactFile {
                    path: "model.onnx".into(),
                    blob,
                    ..Default::default()
                },
                ArtifactFile {
                    path: "tokenizer.json".into(),
                    blob: tokenizer,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        registry
            .stage_model(ModelRecord {
                id: id.into(),
                artifact: model,
                schema: None,
                published_at: None,
            })
            .await
            .unwrap();
    }
    let before_group = registry.publish().await.unwrap();
    let group = group_manifest(
        &[("llm", models[1].0), ("vision", models[0].0)],
        "model.onnx",
    );
    registry
        .stage_group("group:models".into(), group.clone())
        .await
        .unwrap();
    let mut mapped = group.clone();
    mapped.preparation_bytes = Some(4096);
    for member in &mut mapped.members {
        member
            .install_paths
            .insert("model.onnx".into(), format!("launch/{}.onnx", member.name));
        member.install_paths.insert(
            "tokenizer.json".into(),
            format!("launch/{}-tokenizer.json", member.name),
        );
    }
    registry
        .stage_group("group:mapped".into(), mapped)
        .await
        .unwrap();
    let snapshot = registry.publish().await.unwrap();
    assert_eq!(snapshot.managed_blobs.len(), 3);
    let files_key = artim_core::registry::catalog_key(
        artim_core::registry::CatalogTable::ModelFiles,
        &snapshot.model_files_catalog.parts()[0],
    );
    let files_catalog = registry_root.join(files_key);
    assert_eq!(
        std::fs::read_dir(registry_root.join("blobs/blake3"))
            .unwrap()
            .count(),
        3
    );
    let second_blob = registry_root
        .join("blobs/blake3")
        .join(blake3(models[0].1).to_string());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            serve(
                stream,
                registry_root.clone(),
                Arc::default(),
                Arc::default(),
            )
            .await
            .unwrap();
        }
    });
    let reader = ArtimReader::builder(&url)
        .cache_dir(root.path().join("cache"))
        .open()
        .await
        .unwrap();
    #[cfg(unix)]
    {
        let outside = root.path().join("outside-group");
        let destination = root.path().join("symlinked-group");
        std::fs::create_dir(&outside).unwrap();
        std::fs::create_dir(&destination).unwrap();
        std::os::unix::fs::symlink(&outside, destination.join("vision")).unwrap();
        let result = reader
            .download_model_group("group:models", &destination)
            .await;
        assert!(matches!(
            result,
            Err(artim_reader::Error::UnsafeDownloadPath { .. })
        ));
        assert_eq!(std::fs::read_dir(outside).unwrap().count(), 0);
    }
    assert_eq!(reader.model_group("group:models").await.unwrap(), group);
    let old = ArtimReader::builder(&url)
        .snapshot(before_group.snapshot_id)
        .cache_dir(root.path().join("cache"))
        .open()
        .await
        .unwrap();
    assert!(matches!(
        old.model_group("group:models").await,
        Err(artim_reader::Error::GroupPlan {
            source: artim_reader::GroupPlanError::GroupNotFound { .. }
        })
    ));
    let plan = reader.group_plan("group:models").await.unwrap();
    assert_eq!(plan.snapshot_id, snapshot.snapshot_id);
    assert_eq!(plan.mode, "vision");
    assert_eq!(plan.runtime.name, "test-runtime");
    assert_eq!(plan.components[0].entrypoint, "llm/model.onnx");
    assert_eq!(plan.components[1].entrypoint, "vision/model.onnx");
    assert_eq!(plan.components[0].files[0].path, "llm/model.onnx");
    assert_eq!(plan.components[0].files[0].digests.len(), 1);
    assert_eq!(
        plan.total_bytes as usize,
        models[0].1.len() + models[1].1.len() + tokenizer_bytes.len() * 2
    );
    assert!(
        reader
            .model_groups()
            .await
            .unwrap()
            .iter()
            .any(|entry| entry.manifest == group)
    );
    let destination = root.path().join("group");
    assert!(!destination.exists());
    let removed = second_blob.with_extension("offline");
    std::fs::rename(&second_blob, &removed).unwrap();
    let failed = reader
        .download_model_group("group:models", &destination)
        .await;
    std::fs::rename(removed, second_blob).unwrap();
    assert!(matches!(
        failed,
        Err(artim_reader::Error::MirrorsFailed { .. })
    ));
    assert!(model_installation(&destination).await.unwrap().is_none());
    assert!(
        model_installation(destination.join("llm"))
            .await
            .unwrap()
            .is_some()
    );
    let group = reader
        .download_model_group("group:models", &destination)
        .await
        .unwrap();
    assert_eq!(group[0].model.object_id, models[1].0);
    assert_eq!(
        group[0].blobs[0].path,
        destination.join(&plan.components[0].files[0].path)
    );
    let receipt = model_installation(&destination).await.unwrap().unwrap();
    assert_eq!(receipt.object_id, "group:models");
    assert_eq!(receipt.files.len(), 4);
    {
        let downloaded = group;
        assert_eq!(downloaded.len(), 2);
        assert_ne!(downloaded[0].blobs[0].path, downloaded[1].blobs[0].path);
        let left = &downloaded[0].blobs[1];
        let right = &downloaded[1].blobs[1];
        assert_ne!(left.path, right.path);
        assert_eq!(left.digest, right.digest);
        assert!(right.source_uri.starts_with("cache:"));
        for (id, bytes) in models {
            let model = downloaded
                .iter()
                .find(|item| item.model.object_id == id)
                .unwrap();
            assert_eq!(std::fs::read(&model.blobs[0].path).unwrap(), bytes);
            assert_eq!(
                std::fs::read(&model.blobs[1].path).unwrap(),
                tokenizer_bytes
            );
        }
    }

    let mapped = reader.group_plan("group:mapped").await.unwrap();
    assert_eq!(mapped.preparation_bytes, Some(4096));
    assert_eq!(
        mapped.download_bytes,
        plan.total_bytes - tokenizer_bytes.len() as u64
    );
    assert_eq!(mapped.estimated_download_bytes, Some(0));
    assert_eq!(mapped.components[0].entrypoint, "launch/llm.onnx");
    let mapped_destination = root.path().join("mapped");
    let mapped_models = reader
        .download_model_group("group:mapped", &mapped_destination)
        .await
        .unwrap();
    for (component, model) in mapped.components.iter().zip(mapped_models) {
        for (file, blob) in component.files.iter().zip(model.blobs) {
            assert_eq!(mapped_destination.join(&file.path), blob.path);
            assert!(blob.source_uri.starts_with("cache:"));
        }
    }
    assert_eq!(
        model_installation(mapped_destination)
            .await
            .unwrap()
            .unwrap()
            .files
            .len(),
        4
    );

    #[cfg(feature = "sql")]
    {
        use artim_reader::{Error, sql::Error as SqlError};
        let filter = format!(
            "_artim_size = {}",
            models[0].1.len() + tokenizer_bytes.len()
        );
        let id = reader
            .select_model_id(&format!("SELECT _artim_id FROM models WHERE {filter}"))
            .await
            .unwrap();
        assert_eq!(id, "model:a/b");
        assert_eq!(
            reader
                .select_model_id(&format!("SELECT * FROM models WHERE {filter}"))
                .await
                .unwrap(),
            id
        );
        for (query, count) in [
            ("SELECT _artim_id FROM models", 2),
            ("SELECT _artim_id FROM models WHERE _artim_size = 0", 0),
        ] {
            assert!(
                matches!(reader.select_model_id(query).await, Err(Error::Sql { source: SqlError::ModelSelectionCount { count: n } }) if n == count)
            );
        }
        for query in [
            "SELECT _artim_size FROM models LIMIT 1",
            "SELECT _artim_id, _artim_id FROM models LIMIT 1",
        ] {
            assert!(matches!(
                reader.select_model_id(query).await,
                Err(Error::Sql {
                    source: SqlError::MissingSelectedModelId
                })
            ));
        }
    }
    let mut bytes = std::fs::read(&files_catalog).unwrap();
    bytes[0] ^= 1;
    std::fs::write(files_catalog, bytes).unwrap();
    let fresh = ArtimReader::builder(url)
        .cache_dir(root.path().join("fresh-cache"))
        .open()
        .await
        .unwrap();
    let destination = root.path().join("corrupt-download");
    let error = fresh
        .download_model(models[0].0, &destination)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        artim_reader::Error::Registry {
            source: artim_core::registry::Error::DigestMismatch { .. },
        }
    ));
    assert!(!destination.exists());
    server.abort();
}

#[tokio::test]
async fn queries_static_registry_and_downloads_model_with_mirror_fallback() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let cache_root = directory.path().join("cache");
    let download_root = directory.path().join("model");
    let weights = Arc::new(b"artim model weights over plain HTTP".repeat(4096));
    let config = Arc::new(br#"{"architecture":"artim-demo"}"#.to_vec());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let base_url = format!("http://{address}");

    let blob = BlobRef {
        digests: vec![sha256(&weights), blake3(&weights)],
        size: weights.len() as u64,
        media_type: "application/octet-stream".into(),
        uris: vec!["missing.bin".into(), "weights.bin".into()],
    };
    let model = Model {
        name: "http-demo".into(),
        precision: "int8".into(),
        framework: "burn".into(),
        version: "0.2.0".into(),
        description: "Small HTTP demo model".into(),
        release_notes: "Reduced memory use; requires runtime 0.2+.".into(),
        source: ArtifactSource {
            repository_uri: "https://example.com/original".into(),
            revision: "pinned-revision".into(),
            ..Default::default()
        }
        .into(),
        licenses: vec![LicenseDocument {
            name: "Example license".into(),
            content: b"Example terms\n".to_vec(),
            digest: blake3(b"Example terms\n").into(),
            ..Default::default()
        }],
        files: vec![
            ArtifactFile {
                path: "weights/model.bin".into(),
                blob,
                description: "Quantized model weights".into(),
                ..Default::default()
            },
            ArtifactFile {
                path: "config.json".into(),
                blob: BlobRef {
                    digests: vec![sha256(&config), blake3(&config)],
                    size: config.len() as u64,
                    media_type: "application/json".into(),
                    uris: vec!["config.json".into()],
                },
                description: "Runtime configuration".into(),
                executable: true,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let registry = RegistryWriter::init(&registry_root).await.unwrap();
    registry
        .stage_model(ModelRecord {
            id: "model:http-demo".into(),
            artifact: model.clone(),
            schema: None,
            published_at: None,
        })
        .await
        .unwrap();
    let auxiliary = Model {
        name: "http-demo-aux".into(),
        version: "0.1.0".into(),
        precision: "fp16".into(),
        framework: "burn".into(),
        files: model.files.clone(),
        ..Default::default()
    };
    registry
        .stage_model(ModelRecord {
            id: "model:http-demo-aux".into(),
            artifact: auxiliary,
            schema: None,
            published_at: None,
        })
        .await
        .unwrap();
    registry
        .stage_group(
            "model-group:runtime".into(),
            group_manifest(
                &[
                    ("llm", "model:http-demo"),
                    ("vision", "model:http-demo-aux"),
                ],
                "weights/model.bin",
            ),
        )
        .await
        .unwrap();
    let first = registry.publish().await.unwrap();
    registry
        .stage_model(ModelRecord {
            id: "model:later".into(),
            artifact: Model::default(),
            schema: None,
            published_at: None,
        })
        .await
        .unwrap();
    let latest = registry.publish().await.unwrap();

    let server_root = registry_root.clone();
    let server_weights = Arc::clone(&weights);
    let server_config = Arc::clone(&config);
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let root = server_root.clone();
            let weights = Arc::clone(&server_weights);
            let config = Arc::clone(&server_config);
            tokio::spawn(async move {
                serve(stream, root, weights, config).await.unwrap();
            });
        }
    });

    let events = Arc::new(Mutex::new(Vec::new()));
    let historical = ArtimReader::builder(&base_url)
        .cache_dir(&cache_root)
        .snapshot(&first.snapshot_id)
        .open()
        .await
        .unwrap();
    assert_eq!(historical.snapshot().snapshot_id, first.snapshot_id);
    let manifest = historical
        .model_manifest("http-demo", "0.2.0")
        .await
        .unwrap();
    assert_eq!(manifest.source.unwrap().revision, "pinned-revision");
    assert_eq!(manifest.licenses[0].content, b"Example terms\n");
    let callback_events = Arc::clone(&events);
    let client = ArtimReader::builder(&base_url)
        .cache_dir(&cache_root)
        .on_download_event(move |event| callback_events.lock().unwrap().push(event.clone()))
        .open()
        .await
        .unwrap();
    assert_eq!(client.snapshot().snapshot_id, latest.snapshot_id);
    let versions = client.list_model_versions("http-demo").await.unwrap();
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].version, "0.2.0");
    for (threshold, count) in [("0.2", 1), ("0.2.1", 0)] {
        let filter = ModelVersionFilter::at_least(threshold).unwrap();
        let models = client
            .find_model_versions(Some("http-demo"), Some(&filter))
            .await
            .unwrap();
        assert_eq!(models.len(), count);
    }
    assert_eq!(versions[0].description, "Small HTTP demo model");
    assert_eq!(versions[0].files.len(), 2);
    assert_eq!(versions[0].files[0].path, "weights/model.bin");
    assert_eq!(
        versions[0].release_notes,
        "Reduced memory use; requires runtime 0.2+."
    );

    let partial_size = weights.len() / 3;
    let partial_path = download_root.join("weights/model.bin.artim-part");
    tokio::fs::create_dir_all(partial_path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&partial_path, &weights[..partial_size])
        .await
        .unwrap();
    let config_partial_size = 5;
    tokio::fs::write(
        download_root.join("config.json.artim-part"),
        &config[..config_partial_size],
    )
    .await
    .unwrap();

    let downloaded = client
        .download_model_version("http-demo", "0.2.0", &download_root)
        .await
        .unwrap();
    assert_eq!(downloaded.blobs.len(), 2);
    assert!(downloaded.blobs[0].source_uri.ends_with("/weights.bin"));
    assert_eq!(
        tokio::fs::read(download_root.join("weights/model.bin"))
            .await
            .unwrap(),
        *weights
    );
    assert_eq!(
        tokio::fs::read(download_root.join("config.json"))
            .await
            .unwrap(),
        *config
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_ne!(
            tokio::fs::metadata(download_root.join("config.json"))
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o100,
            0
        );
    }
    {
        let captured = events.lock().unwrap();
        assert!(captured.iter().any(|event| matches!(
            event,
            DownloadEvent::MirrorFailed { path, attempt: 1, .. }
                if path == "weights/model.bin"
        )));
        assert!(captured.iter().any(|event| matches!(
            event,
            DownloadEvent::Resuming {
                path,
                attempt: 2,
                offset,
                ..
            } if path == "weights/model.bin" && *offset == partial_size as u64
        )));
        assert!(captured.iter().any(|event| matches!(
            event,
            DownloadEvent::Progress {
                path,
                downloaded_bytes,
                total_bytes,
                ..
            } if path == "weights/model.bin" && downloaded_bytes == total_bytes
        )));
        assert!(captured.iter().any(|event| matches!(
            event,
            DownloadEvent::Resuming { path, offset, .. }
                if path == "config.json" && *offset == config_partial_size as u64
        )));
        assert!(captured.iter().any(|event| matches!(
            event,
            DownloadEvent::ModelCompleted { object_id, files: 2, .. }
                if object_id == "model:http-demo"
        )));
    }

    let group = client
        .download_model_group("model-group:runtime", directory.path().join("group"))
        .await
        .unwrap();
    assert_eq!(group.len(), 2);
    assert_eq!(group[0].model.object_id, "model:http-demo");
    assert_eq!(group[1].model.object_id, "model:http-demo-aux");
    assert!(
        directory
            .path()
            .join("group/vision/weights/model.bin")
            .is_file()
    );
    server.abort();
}

async fn serve(
    mut stream: TcpStream,
    registry_root: PathBuf,
    weights: Arc<Vec<u8>>,
    config: Arc<Vec<u8>>,
) -> std::io::Result<()> {
    let mut request = vec![0_u8; 16 * 1024];
    let length = stream.read(&mut request).await?;
    let request = String::from_utf8_lossy(&request[..length]);
    let mut lines = request.lines();
    let Some(first) = lines.next() else {
        return Ok(());
    };
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("/").split('?').next().unwrap_or("/");
    let range = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("range")
            .then(|| value.trim().to_owned())
    });

    let bytes = if path == "/weights.bin" {
        (*weights).clone()
    } else if path == "/config.json" {
        (*config).clone()
    } else if path == "/missing.bin" || path.contains("..") {
        return respond(&mut stream, method, "404 Not Found", &[], None).await;
    } else {
        match tokio::fs::read(registry_root.join(path.trim_start_matches('/'))).await {
            Ok(bytes) => bytes,
            Err(_) => return respond(&mut stream, method, "404 Not Found", &[], None).await,
        }
    };

    // Deliberately ignore Range for config.json to verify the reader safely
    // restarts from byte zero when a mirror does not support resuming.
    if path != "/config.json"
        && let Some(range) = range
        && let Some((start, end)) = parse_range(&range, bytes.len())
    {
        return respond(
            &mut stream,
            method,
            "206 Partial Content",
            &bytes[start..=end],
            Some((start, end, bytes.len())),
        )
        .await;
    }
    respond(&mut stream, method, "200 OK", &bytes, None).await
}

fn parse_range(value: &str, length: usize) -> Option<(usize, usize)> {
    let value = value.strip_prefix("bytes=")?;
    let (start, end) = value.split_once('-')?;
    let start: usize = start.parse().ok()?;
    let end: usize = if end.is_empty() {
        length.checked_sub(1)?
    } else {
        end.parse().ok()?
    };
    (start <= end && end < length).then_some((start, end))
}

async fn respond(
    stream: &mut TcpStream,
    method: &str,
    status: &str,
    body: &[u8],
    range: Option<(usize, usize, usize)>,
) -> std::io::Result<()> {
    let mut headers = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n",
        body.len()
    );
    if let Some((start, end, total)) = range {
        headers.push_str(&format!("Content-Range: bytes {start}-{end}/{total}\r\n"));
    }
    headers.push_str("\r\n");
    stream.write_all(headers.as_bytes()).await?;
    if method != "HEAD" {
        stream.write_all(body).await?;
    }
    Ok(())
}
