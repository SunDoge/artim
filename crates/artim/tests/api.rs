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
