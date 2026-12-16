use artim_core::Repository;
use artim_sync::UploadProgress;
use artim_sync::{Download, Push, Sync};
use artim_sync::{
    LocalStore, ObjectStore, ReadStore,
    protocol::HEAD,
    store::{CasCondition, Error},
};
use async_trait::async_trait;
use tempfile::tempdir;

struct RejectHead(LocalStore);

#[async_trait]
impl ReadStore for RejectHead {
    async fn get(&self, key: &str) -> Result<Vec<u8>, Error> {
        self.0.get(key).await
    }
    async fn exists(&self, key: &str) -> Result<bool, Error> {
        self.0.exists(key).await
    }
}
#[async_trait]
impl ObjectStore for RejectHead {
    async fn put_immutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.0.put_immutable(key, bytes).await
    }
    async fn put_mutable(&self, key: &str, bytes: &[u8]) -> Result<(), Error> {
        self.0.put_mutable(key, bytes).await
    }
    async fn put_mutable_cas(
        &self,
        key: &str,
        bytes: &[u8],
        expected: &CasCondition,
    ) -> Result<(), Error> {
        if key == HEAD {
            return Err(Error::CasConflict { key: key.into() });
        }
        self.0.put_mutable_cas(key, bytes, expected).await
    }
}

async fn session(repo: &Repository) -> Sync {
    Sync::open(repo.root(), "remote").await.unwrap()
}
async fn plan(repo: &Repository) -> Push {
    session(repo).await.prepare().await.unwrap()
}

#[tokio::test]
async fn rejected_head_and_lost_confirmation_retry_exact_candidate() {
    let dir = tempdir().unwrap();
    let mut repo = Repository::init(dir.path().join("a")).unwrap();
    let remote = LocalStore::new(dir.path().join("remote"));
    let progress = UploadProgress::default();
    repo.add(&b"first"[..], None, Default::default()).unwrap();
    plan(&repo).await.upload(&remote, &progress).await.unwrap();
    let old = remote.get(HEAD).await.unwrap();
    repo.add(&b"second"[..], None, Default::default()).unwrap();
    let candidate = plan(&repo).await;
    let id = candidate.delta().head().snapshot_id.clone();
    assert!(
        candidate
            .upload(&RejectHead(remote.clone()), &progress)
            .await
            .is_err()
    );
    assert_eq!(remote.get(HEAD).await.unwrap(), old);
    let retry = plan(&repo).await;
    assert_eq!(retry.delta().head().snapshot_id, id);
    retry
        .delta()
        .upload(retry.root(), &remote, &progress)
        .await
        .unwrap();
    drop(retry);
    let result = plan(&repo).await.upload(&remote, &progress).await.unwrap();
    assert_eq!(result.snapshot_id, id);
    assert_eq!(result.sequence, 2);
}

#[tokio::test]
async fn sparse_edits_reuse_remote_bytes_and_conflicts_preserve_changes() {
    let dir = tempdir().unwrap();
    let mut a = Repository::init(dir.path().join("a")).unwrap();
    let mut b = Repository::init(dir.path().join("b")).unwrap();
    let remote = LocalStore::new(dir.path().join("remote"));
    let progress = UploadProgress::default();
    let row = a.add(&b"first"[..], None, Default::default()).unwrap();
    plan(&a).await.upload(&remote, &progress).await.unwrap();
    session(&b)
        .await
        .pull(&remote, Download::Metadata)
        .await
        .unwrap();
    b.update(&row.id, None, Some("remote edit"), Default::default())
        .unwrap();
    assert_eq!(
        plan(&b)
            .await
            .upload(&remote, &progress)
            .await
            .unwrap()
            .changed_blobs,
        0
    );
    assert!(!b.blob_path(&row.blake3).unwrap().exists());
    let local = a
        .update(&row.id, None, Some("local edit"), Default::default())
        .unwrap();
    let old = remote.get(HEAD).await.unwrap();
    assert!(plan(&a).await.upload(&remote, &progress).await.is_err());
    assert_eq!(remote.get(HEAD).await.unwrap(), old);
    assert!(matches!(
        session(&a).await.pull(&remote, Download::All).await,
        Err(artim_sync::Error::Dirty)
    ));
    assert_eq!(a.get(&row.id).unwrap(), local);
}

#[tokio::test]
async fn corrupt_download_does_not_replace_sqlite_view() {
    let dir = tempdir().unwrap();
    let mut a = Repository::init(dir.path().join("a")).unwrap();
    let b = Repository::init(dir.path().join("b")).unwrap();
    let remote = LocalStore::new(dir.path().join("remote"));
    let progress = UploadProgress::default();
    a.add(&b"first"[..], None, Default::default()).unwrap();
    plan(&a).await.upload(&remote, &progress).await.unwrap();
    session(&b)
        .await
        .pull(&remote, Download::All)
        .await
        .unwrap();
    let before = b.list().unwrap();
    a.add(&b"second"[..], None, Default::default()).unwrap();
    let push = plan(&a).await;
    let key = artim_sync::protocol::blob_key(&artim_core::blake3(b"second"));
    push.upload(&remote, &progress).await.unwrap();
    std::fs::write(remote.root().join(&key), b"broken").unwrap();
    assert!(
        session(&b)
            .await
            .pull(&remote, Download::All)
            .await
            .is_err()
    );
    assert_eq!(b.list().unwrap(), before);
    std::fs::write(remote.root().join(&key), b"second").unwrap();
    session(&b)
        .await
        .pull(&remote, Download::All)
        .await
        .unwrap();
    assert_eq!(b.list().unwrap(), a.list().unwrap());
}

fn segment(push: &Push) -> (String, Vec<u8>) {
    let mut keys = push
        .delta()
        .files()
        .keys()
        .filter(|k| k.starts_with("segments/"));
    let key = keys.next().unwrap().clone();
    assert!(keys.next().is_none());
    let raw = std::fs::read(push.root().join(&key)).unwrap();
    assert!(raw.ends_with(b"\n"));
    assert_eq!(
        key,
        format!("segments/blake3/{}.jsonl", artim_core::blake3(&raw))
    );
    (key, raw)
}

#[tokio::test]
async fn append_only_file_changes_replay_from_empty_or_earlier_snapshot() {
    let dir = tempdir().unwrap();
    let mut a = Repository::init(dir.path().join("a")).unwrap();
    let b = Repository::init(dir.path().join("b")).unwrap();
    let remote = LocalStore::new(dir.path().join("remote"));
    let progress = UploadProgress::default();
    let first = a.add(&b"shared"[..], None, Default::default()).unwrap();
    let other = a.add(&b"shared"[..], None, Default::default()).unwrap();
    let initial = plan(&a).await;
    let (key, raw) = segment(&initial);
    assert_eq!(raw.iter().filter(|b| **b == b'\n').count(), 2);
    assert_eq!(
        initial
            .upload(&remote, &progress)
            .await
            .unwrap()
            .changed_blobs,
        1
    );
    assert!(!remote.root().join("catalogs").exists());
    let original = remote.get(HEAD).await.unwrap();
    session(&b)
        .await
        .pull(&remote, Download::Metadata)
        .await
        .unwrap();
    a.update(&first.id, None, Some("renamed"), Default::default())
        .unwrap();
    let edit = plan(&a).await;
    let (_, line) = segment(&edit);
    let change: serde_json::Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(change["op"], "put");
    assert_eq!(change["id"], first.id);
    assert_eq!(change["name"], "renamed");
    assert!(change.get("record").is_none());
    assert_eq!(edit.delta().files().len(), 2);
    edit.upload(&remote, &progress).await.unwrap();
    a.remove(&other.id).unwrap();
    let removal = plan(&a).await;
    let (_, line) = segment(&removal);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&line).unwrap(),
        serde_json::json!({"op":"delete","id":other.id})
    );
    removal.upload(&remote, &progress).await.unwrap();
    assert_eq!(remote.get(&key).await.unwrap(), raw);
    assert!(plan(&a).await.delta().files().is_empty());
    let fresh = Repository::init(dir.path().join("fresh")).unwrap();
    for client in [&b, &fresh] {
        let report = session(client)
            .await
            .pull(&remote, Download::All)
            .await
            .unwrap();
        assert_eq!(report.sequence, 3);
        assert_eq!(client.list().unwrap(), a.list().unwrap());
    }
    remote.put_mutable(HEAD, &original).await.unwrap();
    assert!(matches!(
        session(&b).await.pull(&remote, Download::All).await,
        Err(artim_sync::Error::Diverged)
    ));
    assert_eq!(b.list().unwrap(), a.list().unwrap());
}

#[tokio::test]
async fn corrupted_jsonl_does_not_advance_local_state() {
    let dir = tempdir().unwrap();
    let mut a = Repository::init(dir.path().join("a")).unwrap();
    let b = Repository::init(dir.path().join("b")).unwrap();
    let remote = LocalStore::new(dir.path().join("remote"));
    let progress = UploadProgress::default();
    plan(&a).await.upload(&remote, &progress).await.unwrap();
    session(&b)
        .await
        .pull(&remote, Download::Metadata)
        .await
        .unwrap();
    a.add(&b"abc"[..], None, Default::default()).unwrap();
    let next = plan(&a).await;
    let (key, mut raw) = segment(&next);
    next.upload(&remote, &progress).await.unwrap();
    let path = remote.root().join(&key);
    raw.push(b'\n');
    std::fs::write(&path, &raw).unwrap();
    assert!(matches!(
        session(&b).await.pull(&remote, Download::Metadata).await,
        Err(artim_sync::Error::Protocol {
            source: artim_sync::protocol::Error::DigestMismatch { .. }
        })
    ));
    assert!(b.list().unwrap().is_empty());
    raw.pop();
    std::fs::write(path, raw).unwrap();
    session(&b)
        .await
        .pull(&remote, Download::Metadata)
        .await
        .unwrap();
    assert_eq!(a.list().unwrap(), b.list().unwrap());
}

#[test]
fn only_file_log_heads_with_consistent_identity_are_accepted() {
    use artim_sync::protocol::{Error, FileRef, Head};
    let head = Head::new(1, FileRef::new(b"snapshot"));
    let mut wire = serde_json::to_value(&head).unwrap();
    let decode = |value: &serde_json::Value| Head::decode(&serde_json::to_vec(value).unwrap());
    assert_eq!(decode(&wire).unwrap(), head);
    wire["format"] = 3.into();
    assert!(matches!(
        decode(&wire),
        Err(Error::UnsupportedFormat { format: 3 })
    ));
    wire["format"] = 4.into();
    wire["snapshot_id"] = "other".into();
    assert!(matches!(decode(&wire), Err(Error::History { .. })));
}
