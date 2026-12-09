use artim_core::{ArtifactFile, BlobRef, Model, ModelRecord};
use artim_core::{blake3, sha256};
use artim_writer::RegistryWriter;

use artim_reader::{ArtimReader, DownloadEvent, Error, INSTALLATION_RECEIPT, model_installation};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

#[derive(Clone, Copy)]
enum BlobBehavior {
    Normal,
    InterruptFirst,
    Corrupt,
    WrongContentRange,
}

struct TestServer {
    base_url: String,
    blob_requests: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<(String, String)>>>,
    task: JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn interrupted_download_is_resumed_by_the_next_call() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let data = Arc::new(b"resumable-artim-model".repeat(32 * 1024));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(
        registry_root,
        Arc::clone(&data),
        BlobBehavior::InterruptFirst,
    )
    .await;
    let events = Arc::new(Mutex::new(Vec::new()));
    let callback_events = Arc::clone(&events);
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .on_download_event(move |event| callback_events.lock().unwrap().push(event.clone()))
        .open()
        .await
        .unwrap();

    let first = reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await;
    assert!(matches!(first, Err(Error::MirrorsFailed { .. })));
    let partial = destination.join("weights/model.bin.artim-part");
    let saved = tokio::fs::metadata(&partial).await.unwrap().len();
    assert!(saved > 0 && saved < data.len() as u64);

    reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap();
    assert_eq!(
        tokio::fs::read(destination.join("weights/model.bin"))
            .await
            .unwrap(),
        *data
    );
    assert!(!tokio::fs::try_exists(partial).await.unwrap());
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 2);
    assert!(events.lock().unwrap().iter().any(|event| matches!(
        event,
        DownloadEvent::Resuming { offset, .. } if *offset == saved
    )));
}

#[tokio::test]
async fn digest_mismatch_never_installs_or_keeps_a_corrupt_partial() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let data = Arc::new(b"expected model bytes".repeat(4096));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, data, BlobBehavior::Corrupt).await;
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    let error = reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::MirrorsFailed { .. }));
    assert!(
        !tokio::fs::try_exists(destination.join("weights/model.bin"))
            .await
            .unwrap()
    );
    assert!(
        !tokio::fs::try_exists(destination.join("weights/model.bin.artim-part"))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn unsafe_external_reference_is_an_explicit_error() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let data = Arc::new(b"model without a URI".to_vec());
    publish_model(&registry_root, blob(&data, vec!["../invalid.bin".into()])).await;
    let server = spawn_server(registry_root, data, BlobBehavior::Normal).await;
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    let error = reader
        .download_model_version("recovery", "1.0.0", directory.path().join("download"))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::MissingHttpMirror));
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn immutable_http_cache_is_reused_by_a_new_reader_process_view() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let cache = directory.path().join("cache");
    let data = Arc::new(b"cacheable model".repeat(1024));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, data, BlobBehavior::Normal).await;

    let first = ArtimReader::builder(&server.base_url)
        .cache_dir(&cache)
        .open()
        .await
        .unwrap();
    assert_eq!(
        first.list_model_versions("recovery").await.unwrap().len(),
        1
    );
    let before = server.requests.lock().unwrap().clone();
    drop(first);

    let second = ArtimReader::builder(&server.base_url)
        .cache_dir(&cache)
        .open()
        .await
        .unwrap();
    assert_eq!(
        second.list_model_versions("recovery").await.unwrap().len(),
        1
    );
    let after = server.requests.lock().unwrap().clone();
    for immutable in before
        .iter()
        .filter(|(method, path)| method == "GET" && path != "/HEAD")
    {
        assert_eq!(
            after.iter().filter(|request| *request == immutable).count(),
            before
                .iter()
                .filter(|request| *request == immutable)
                .count(),
            "immutable request was repeated instead of using disk cache: {immutable:?}"
        );
    }
    assert!(
        after
            .iter()
            .filter(|(method, path)| method == "GET" && path == "/HEAD")
            .count()
            > before
                .iter()
                .filter(|(method, path)| method == "GET" && path == "/HEAD")
                .count()
    );
}

#[tokio::test]
async fn complete_valid_partial_is_installed_without_network_download() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let data = Arc::new(b"already complete".repeat(1024));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, Arc::clone(&data), BlobBehavior::Normal).await;
    tokio::fs::create_dir_all(destination.join("weights"))
        .await
        .unwrap();
    tokio::fs::write(
        destination.join("weights/model.bin.artim-part"),
        data.as_ref(),
    )
    .await
    .unwrap();
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap();
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 0);
    assert_eq!(
        tokio::fs::read(destination.join("weights/model.bin"))
            .await
            .unwrap(),
        *data
    );
}

#[tokio::test]
async fn oversized_partial_is_discarded_before_full_download() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let data = Arc::new(b"correct size".repeat(1024));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, Arc::clone(&data), BlobBehavior::Normal).await;
    tokio::fs::create_dir_all(destination.join("weights"))
        .await
        .unwrap();
    let mut oversized = data.to_vec();
    oversized.extend_from_slice(b"garbage");
    tokio::fs::write(destination.join("weights/model.bin.artim-part"), oversized)
        .await
        .unwrap();
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap();
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 1);
    assert_eq!(
        tokio::fs::read(destination.join("weights/model.bin"))
            .await
            .unwrap(),
        *data
    );
}

#[tokio::test]
async fn corrupt_partial_is_automatically_retried_from_zero_once() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let data = Arc::new(b"recover after corrupt partial".repeat(4096));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, Arc::clone(&data), BlobBehavior::Normal).await;
    let partial = destination.join("weights/model.bin.artim-part");
    tokio::fs::create_dir_all(partial.parent().unwrap())
        .await
        .unwrap();
    let mut corrupt_prefix = data[..data.len() / 3].to_vec();
    corrupt_prefix[0] ^= 1;
    tokio::fs::write(&partial, corrupt_prefix).await.unwrap();
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap();
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 2);
    assert_eq!(
        tokio::fs::read(destination.join("weights/model.bin"))
            .await
            .unwrap(),
        *data
    );
}

#[tokio::test]
async fn mismatched_content_range_is_rejected_without_appending() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let data = Arc::new(b"range validation".repeat(4096));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(
        registry_root,
        Arc::clone(&data),
        BlobBehavior::WrongContentRange,
    )
    .await;
    let partial_size = data.len() / 4;
    let partial = destination.join("weights/model.bin.artim-part");
    tokio::fs::create_dir_all(partial.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&partial, &data[..partial_size])
        .await
        .unwrap();
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    let error = reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::MirrorsFailed { .. }));
    assert_eq!(
        tokio::fs::metadata(&partial).await.unwrap().len(),
        partial_size as u64
    );
    assert!(
        !tokio::fs::try_exists(destination.join("weights/model.bin"))
            .await
            .unwrap()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn download_rejects_preexisting_symlinked_parent_directory() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let outside = directory.path().join("outside");
    let data = Arc::new(b"must stay inside destination".repeat(1024));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, data, BlobBehavior::Normal).await;
    tokio::fs::create_dir_all(&destination).await.unwrap();
    tokio::fs::create_dir_all(&outside).await.unwrap();
    symlink(&outside, destination.join("weights")).unwrap();
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    let error = reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::UnsafeDownloadPath { .. }));
    assert!(std::fs::read_dir(outside).unwrap().next().is_none());
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn registry_bearer_token_is_not_forwarded_to_external_mirror() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let data = Arc::new(b"external mirror".repeat(4096));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mirror_url = format!("http://{}/external.bin", listener.local_addr().unwrap());
    let saw_authorization = Arc::new(Mutex::new(false));
    let observed = Arc::clone(&saw_authorization);
    let mirror_data = Arc::clone(&data);
    let mirror_task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = vec![0_u8; 16 * 1024];
        let length = stream.read(&mut request).await.unwrap();
        let request = String::from_utf8_lossy(&request[..length]);
        *observed.lock().unwrap() = request.lines().any(|line| {
            line.split_once(':')
                .is_some_and(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        });
        respond_bytes(&mut stream, "GET", &mirror_data, None)
            .await
            .unwrap();
    });
    publish_model(&registry_root, blob(&data, vec![mirror_url])).await;
    let registry_server = spawn_server(registry_root, data, BlobBehavior::Normal).await;
    let reader = ArtimReader::builder(&registry_server.base_url)
        .bearer_token("registry-secret")
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();

    reader
        .download_model_version("recovery", "1.0.0", directory.path().join("download"))
        .await
        .unwrap();
    mirror_task.await.unwrap();
    assert!(!*saw_authorization.lock().unwrap());
}

fn blob(data: &[u8], uris: Vec<String>) -> BlobRef {
    BlobRef {
        digests: vec![sha256(data), blake3(data)],
        size: data.len() as u64,
        media_type: "application/octet-stream".into(),
        uris,
    }
}

#[tokio::test]
async fn receipt_tracks_whole_installation_and_retry_reuses_completed_assets() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let destination = directory.path().join("download");
    let shared = Arc::new(br#"{"tokenizer":"shared"}"#.to_vec());
    let late = b"late weight shard";
    let registry = RegistryWriter::init(&registry_root).await.unwrap();
    let tokenizer = ArtifactFile {
        path: "tokenizer.json".into(),
        blob: blob(&shared, vec!["blob.bin".into()]),
        ..Default::default()
    };
    let shard = ArtifactFile {
        path: "weights/shard.bin".into(),
        blob: blob(late, vec!["late.bin".into()]),
        ..Default::default()
    };
    stage_model(&registry, "1.0.0", vec![tokenizer.clone()]).await;
    stage_model(&registry, "2.0.0", vec![tokenizer, shard]).await;
    let snapshot = registry.publish().await.unwrap();
    let server = spawn_server(registry_root.clone(), shared, BlobBehavior::Normal).await;
    let reader = ArtimReader::builder(&server.base_url)
        .cache_dir(directory.path().join("cache"))
        .open()
        .await
        .unwrap();
    assert!(model_installation(&destination).await.unwrap().is_none());
    reader
        .download_model_version("recovery", "1.0.0", &destination)
        .await
        .unwrap();
    let old = model_installation(&destination).await.unwrap().unwrap();
    assert_eq!(old.object_id, "model:recovery@1.0.0");

    let lock = std::fs::OpenOptions::new()
        .write(true)
        .open(destination.join(".artim/install.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    assert!(model_installation(&destination).await.unwrap().is_none());
    assert!(
        reader
            .download_model_version("recovery", "2.0.0", &destination)
            .await
            .is_err()
    );
    drop(lock);
    assert_eq!(model_installation(&destination).await.unwrap(), Some(old));

    let error = reader
        .download_model_version("recovery", "2.0.0", &destination)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::MirrorsFailed { .. }));
    assert!(destination.join("tokenizer.json").is_file());
    assert!(!destination.join(INSTALLATION_RECEIPT).exists());
    assert!(model_installation(&destination).await.unwrap().is_none());

    tokio::fs::write(registry_root.join("late.bin"), late)
        .await
        .unwrap();
    let download = reader
        .download_model_version("recovery", "2.0.0", &destination)
        .await
        .unwrap();
    assert!(
        download.blobs[0]
            .source_uri
            .starts_with("installed:sha256:")
    );
    assert_eq!(server.blob_requests.load(Ordering::SeqCst), 1);
    let receipt = model_installation(&destination).await.unwrap().unwrap();
    assert_eq!(receipt.object_id, "model:recovery@2.0.0");
    assert_eq!(receipt.snapshot_id, snapshot.snapshot_id);
    assert_eq!(receipt.files.len(), 2);
    tokio::fs::remove_file(destination.join("weights/shard.bin"))
        .await
        .unwrap();
    assert!(model_installation(&destination).await.unwrap().is_none());
}

#[tokio::test]
async fn blob_cache_survives_new_readers_and_repairs_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let cache = directory.path().join("cache");
    let data = Arc::new(b"shared weight".repeat(1024));
    publish_model(&registry_root, blob(&data, vec!["blob.bin".into()])).await;
    let server = spawn_server(registry_root, Arc::clone(&data), BlobBehavior::Normal).await;
    let cache_file = cache
        .join("download-blobs/sha256")
        .join(sha256(&data).to_string());
    for attempt in 0..4 {
        let reader = ArtimReader::builder(&server.base_url)
            .cache_dir(&cache)
            .open()
            .await
            .unwrap();
        let dest = directory.path().join(attempt.to_string());
        let model = reader
            .download_model_version("recovery", "1.0.0", &dest)
            .await
            .unwrap();
        assert_eq!(tokio::fs::read(&model.blobs[0].path).await.unwrap(), *data);
        assert_eq!(
            server.blob_requests.load(Ordering::SeqCst),
            if attempt < 2 { 1 } else { 2 }
        );
        if attempt == 0 {
            // Editing an installation must not modify the blob used by later installs.
            tokio::fs::write(&model.blobs[0].path, b"edited")
                .await
                .unwrap();
        } else if attempt == 1 {
            // Corrupt the cache without changing its length to exercise digest verification.
            let mut bytes = data.to_vec();
            bytes[0] ^= 1;
            tokio::fs::write(&cache_file, bytes).await.unwrap();
        }
    }
}

async fn publish_model(root: &Path, blob: BlobRef) {
    let registry = RegistryWriter::init(root).await.unwrap();
    stage_model(
        &registry,
        "1.0.0",
        vec![ArtifactFile {
            path: "weights/model.bin".into(),
            blob,
            ..Default::default()
        }],
    )
    .await;
    registry.publish().await.unwrap();
}

async fn stage_model(registry: &RegistryWriter, version: &str, files: Vec<ArtifactFile>) {
    let model = Model {
        name: "recovery".into(),
        version: version.into(),
        files,
        ..Default::default()
    };
    registry
        .stage_model(ModelRecord {
            id: format!("model:recovery@{version}"),
            artifact: model,
            schema: None,
            published_at: None,
        })
        .await
        .unwrap();
}

async fn spawn_server(
    registry_root: PathBuf,
    data: Arc<Vec<u8>>,
    behavior: BlobBehavior,
) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let blob_requests = Arc::new(AtomicUsize::new(0));
    let request_counter = Arc::clone(&blob_requests);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let request_log = Arc::clone(&requests);
    let task = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let root = registry_root.clone();
            let data = Arc::clone(&data);
            let requests = Arc::clone(&request_counter);
            let request_log = Arc::clone(&request_log);
            tokio::spawn(async move {
                serve(stream, &root, &data, behavior, &requests, &request_log)
                    .await
                    .unwrap();
            });
        }
    });
    TestServer {
        base_url,
        blob_requests,
        requests,
        task,
    }
}

async fn serve(
    mut stream: TcpStream,
    registry_root: &Path,
    data: &[u8],
    behavior: BlobBehavior,
    blob_requests: &AtomicUsize,
    request_log: &Mutex<Vec<(String, String)>>,
) -> std::io::Result<()> {
    let mut request = vec![0_u8; 16 * 1024];
    let length = stream.read(&mut request).await?;
    let request = String::from_utf8_lossy(&request[..length]);
    let mut lines = request.lines();
    let first = lines.next().unwrap_or_default();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let path = parts.next().unwrap_or("/").split('?').next().unwrap_or("/");
    request_log
        .lock()
        .unwrap()
        .push((method.to_owned(), path.to_owned()));
    let range = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("range")
            .then(|| value.trim().to_owned())
    });

    if path == "/blob.bin" {
        let request_number = blob_requests.fetch_add(1, Ordering::SeqCst) + 1;
        if matches!(behavior, BlobBehavior::InterruptFirst) && request_number == 1 {
            let sent = data.len() / 3;
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                data.len()
            );
            stream.write_all(headers.as_bytes()).await?;
            stream.write_all(&data[..sent]).await?;
            stream.shutdown().await?;
            return Ok(());
        }
        let body = if matches!(behavior, BlobBehavior::Corrupt) {
            let mut corrupt = data.to_vec();
            corrupt[0] ^= 1;
            corrupt
        } else {
            data.to_vec()
        };
        if matches!(behavior, BlobBehavior::WrongContentRange)
            && let Some(range) = range.as_deref()
            && let Some((start, end)) = parse_range(range, body.len())
        {
            let response_body = &body[start..=end];
            let headers = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{end}/{}\r\nConnection: close\r\n\r\n",
                response_body.len(),
                start + 1,
                body.len()
            );
            stream.write_all(headers.as_bytes()).await?;
            stream.write_all(response_body).await?;
            return Ok(());
        }
        return respond_bytes(&mut stream, method, &body, range.as_deref()).await;
    }

    let file = registry_root.join(path.trim_start_matches('/'));
    match tokio::fs::read(file).await {
        Ok(bytes) => respond_bytes(&mut stream, method, &bytes, range.as_deref()).await,
        Err(_) => {
            stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
        }
    }
}

async fn respond_bytes(
    stream: &mut TcpStream,
    method: &str,
    bytes: &[u8],
    range: Option<&str>,
) -> std::io::Result<()> {
    if let Some((start, end)) = range.and_then(|value| parse_range(value, bytes.len())) {
        let body = &bytes[start..=end];
        let headers = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
            body.len(),
            bytes.len()
        );
        stream.write_all(headers.as_bytes()).await?;
        if method != "HEAD" {
            stream.write_all(body).await?;
        }
        return Ok(());
    }
    let headers = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
        bytes.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    if method != "HEAD" {
        stream.write_all(bytes).await?;
    }
    Ok(())
}

fn parse_range(value: &str, length: usize) -> Option<(usize, usize)> {
    let value = value.strip_prefix("bytes=")?;
    let (start, end) = value.split_once('-')?;
    let start = start.parse().ok()?;
    let end = if end.is_empty() {
        length.checked_sub(1)?
    } else {
        end.parse().ok()?
    };
    (start <= end && end < length).then_some((start, end))
}
