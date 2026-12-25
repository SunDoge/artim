use artim::{Metadata, Remote, Repository, UploadEvent, UploadProgress};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[tokio::test]
async fn selective_download_and_incremental_push() -> artim::Result<()> {
    let tmp = tempfile::tempdir().unwrap();
    let src = tmp.path().join("src");
    let dest = tmp.path().join("dest");
    let output = tmp.path().join("output");
    let remote = Remote::new(format!("file://{}", tmp.path().join("log").display()));
    let mut db = Repository::init(&src)?;
    let a = db.add_bytes(b"selected", Metadata::new())?;
    let b = db.add_bytes(b"other", Metadata::new())?;
    let complete = Arc::new(AtomicBool::new(false));
    let done = complete.clone();
    let progress = UploadProgress::new(move |e| {
        if e == UploadEvent::Complete {
            done.store(true, Ordering::Relaxed)
        }
    });
    assert_eq!(
        remote
            .push_with_progress(&src, &progress)
            .await?
            .changed_blobs,
        2
    );
    assert!(complete.load(Ordering::Relaxed));
    assert_eq!(remote.pull_metadata(&dest).await?.changed_blobs, 0);
    let copy = Repository::open(&dest)?;
    assert_eq!(copy.list()?, db.list()?);
    assert!(copy.verify(&a.id).is_err());
    assert_eq!(remote.download(&dest, &a.id, &output).await?, a);
    assert_eq!(std::fs::read(&output).unwrap(), b"selected");
    assert!(copy.verify(&b.id).is_err());
    assert!(remote.download(&dest, &b.id, &output).await.is_err());
    assert_eq!(std::fs::read(&output).unwrap(), b"selected");
    db.rename(&b.id, "second")?;
    assert_eq!(remote.push(&src).await?.changed_blobs, 0);
    remote.pull(&dest).await?;
    assert_eq!(copy.list()?, db.list()?);
    Ok(())
}

#[tokio::test]
async fn artifact_and_file_pulls_have_distinct_scopes() -> artim::Result<()> {
    use artim::Member;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let remote = Remote::new(format!("file://{}", root.join("remote").display()));
    let mut db = Repository::init(root.join("source"))?;
    let a = db.add_bytes(b"abc", Metadata::new())?;
    let b = db.add_bytes(b"def", Metadata::new())?;
    let c = db.add_bytes(b"unused", Metadata::new())?;
    let alias = db.add_bytes(b"abc", Metadata::new())?;
    remote.push(db.root()).await?;
    let item = db.create_artifact(
        Metadata::new(),
        [
            Member::new("part", &a.id),
            Member::new("part", &b.id),
            Member::new("copy", &alias.id),
        ],
    )?;
    let report = remote.push(db.root()).await?;
    assert_eq!(
        (report.sequence, report.changed_blobs, report.artifacts),
        (2, 0, 1)
    );
    let client = root.join("client");
    assert_eq!(remote.pull_metadata(&client).await?.changed_blobs, 0);
    let mut copy = Repository::open(&client)?;
    assert_eq!(copy.artifact(&item.id)?, item);
    assert_eq!(remote.pull_file(&client, &a.id).await?.changed_blobs, 1);
    assert!(copy.verify(&b.id).is_err());
    assert_eq!(
        remote.pull_artifact(&client, &item.id).await?.changed_blobs,
        1
    );
    assert_eq!(copy.verify(&b.id)?, b);
    assert!(copy.verify(&c.id).is_err());
    let fresh = root.join("fresh");
    assert_eq!(
        remote.pull_artifact(&fresh, &item.id).await?.changed_blobs,
        2
    );
    db.update_artifact(
        &item.id,
        Metadata::new(),
        Some(vec![Member::new("only", &a.id)]),
    )?;
    db.remove(&b.id)?;
    assert_eq!(remote.push(db.root()).await?.changed_blobs, 0);
    remote.pull_metadata(&client).await?;
    assert_eq!(copy.inventory()?, db.inventory()?);
    copy.remove_artifact(&item.id)?;
    assert!(remote.pull_metadata(&client).await.is_err());
    db.remove_artifact(&item.id)?;
    remote.push(db.root()).await?;
    remote.pull_metadata(&fresh).await?;
    assert_eq!(Repository::open(&fresh)?.inventory()?, db.inventory()?);
    Ok(())
}
