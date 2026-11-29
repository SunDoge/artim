use artim_core::{ArtifactFile, Model, ModelRecord, SnapshotReader};
use artim_writer::{GitLfsCheckout, GitLfsPublisher, RegistryWriter};
use std::{fs, path::Path, process::Command};

fn git_lfs_available() -> bool {
    Command::new("git-lfs")
        .arg("version")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn contains_file_named(root: &Path, name: &str) -> bool {
    let Ok(entries) = fs::read_dir(root) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            contains_file_named(&path, name)
        } else {
            entry.file_name() == name
        }
    })
}

#[tokio::test]
async fn publishes_registry_to_local_git_lfs_remote() {
    if !git_lfs_available() {
        eprintln!("skipping Git/LFS integration test: git-lfs is not installed");
        return;
    }

    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let registry = RegistryWriter::init(&registry_root).await.unwrap();
    let blob = registry.store_blob(b"test LFS weights").await.unwrap();
    let blob_key = blob.uris[0].clone();
    registry
        .stage_model(ModelRecord {
            id: "model:1".into(),
            schema: None,
            model: Model {
                files: vec![ArtifactFile {
                    path: "weights.bin".into(),
                    blob,
                    ..Default::default()
                }],
                ..Default::default()
            },
        })
        .await
        .unwrap();
    let snapshot = registry.publish().await.unwrap();

    let remote_path = directory.path().join("remote.git");
    git2::Repository::init_bare(&remote_path).unwrap();
    let remote_url = format!("file://{}", remote_path.display());
    let checkout = directory.path().join("publisher");
    let publication = GitLfsPublisher::new(&registry_root, &checkout, remote_url)
        .publish(&snapshot, None)
        .await
        .unwrap();

    let remote = git2::Repository::open_bare(&remote_path).unwrap();
    let commit_oid = remote.refname_to_id("refs/heads/main").unwrap();
    assert_eq!(publication.commit_oid, commit_oid.to_string());
    let commit = remote.find_commit(commit_oid).unwrap();
    let tree = commit.tree().unwrap();
    let catalog_key = format!(
        "catalogs/models/{}.jsonl",
        snapshot.model_catalog.digest.path()
    );
    let catalog = tree
        .get_path(Path::new(&format!("refnix/{catalog_key}")))
        .unwrap();
    let catalog_blob = remote.find_blob(catalog.id()).unwrap();
    let catalog_row: serde_json::Value = serde_json::from_slice(catalog_blob.content()).unwrap();
    assert_eq!(catalog_row["_refnix_id"], "model:1");
    let blob_path = format!("refnix/{blob_key}");
    let pointer_entry = tree.get_path(Path::new(&blob_path)).unwrap();
    let pointer = remote.find_blob(pointer_entry.id()).unwrap();
    let pointer = std::str::from_utf8(pointer.content()).unwrap();
    assert!(pointer.starts_with("version https://git-lfs.github.com/spec/v1\n"));
    let oid = pointer
        .lines()
        .find_map(|line| line.strip_prefix("oid sha256:"))
        .unwrap();
    assert!(contains_file_named(&remote_path.join("lfs/objects"), oid));

    let reader_root = GitLfsCheckout::new(
        directory.path().join("reader"),
        format!("file://{}", remote_path.display()),
    )
    .sync()
    .await
    .unwrap();
    let reader = SnapshotReader::open_local(reader_root, None).await.unwrap();
    assert_eq!(reader.get("model:1").await.unwrap().unwrap().id, "model:1");
}

#[tokio::test]
async fn rejects_a_stale_expected_parent() {
    if !git_lfs_available() {
        eprintln!("skipping Git/LFS integration test: git-lfs is not installed");
        return;
    }

    let directory = tempfile::tempdir().unwrap();
    let registry_root = directory.path().join("registry");
    let registry = RegistryWriter::init(&registry_root).await.unwrap();
    let snapshot = registry.publish().await.unwrap();
    let remote_path = directory.path().join("remote.git");
    git2::Repository::init_bare(&remote_path).unwrap();
    let remote_url = format!("file://{}", remote_path.display());
    let publisher = GitLfsPublisher::new(
        &registry_root,
        directory.path().join("publisher"),
        remote_url,
    );
    publisher.publish(&snapshot, None).await.unwrap();

    let error = publisher
        .publish(&snapshot, Some("0000000000000000000000000000000000000000"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("remote branch changed"));
}
