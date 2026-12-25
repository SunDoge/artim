use artim_core::{Error, Metadata, Repository};
use rusqlite::Connection;
use serde_json::json;
use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};

fn path(root: &Path, hash: &str) -> PathBuf {
    root.join("blobs").join(&hash[..2]).join(hash)
}

#[test]
fn same_bytes_independent_ids_replacement_and_collection() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut db = Repository::init(root).unwrap();
    let a = db.add(&b"abc"[..], None, Metadata::new()).unwrap();
    assert_eq!(a.name, None);
    assert_eq!(
        a.blake3,
        "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85"
    );
    assert_eq!(
        a.sha256,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(a.size, 3);
    assert_eq!(fs::read(path(root, &a.blake3)).unwrap(), b"abc");
    let b = db.add(&b"abc"[..], Some("check"), Metadata::new()).unwrap();
    assert_ne!(a.id, b.id);
    let sql = Connection::open(root.join("index.sqlite")).unwrap();
    let row = sql
        .query_row("SELECT count(*),blake3,sha256 FROM blobs", [], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap();
    assert_eq!(row, (1, a.blake3.clone(), a.sha256.clone()));
    drop(db);
    let mut db = Repository::open(root).unwrap();
    assert_eq!(db.get(&a.id).unwrap(), a);
    let mut bytes = &b""[..];
    let changed = db
        .update(&a.id, Some(&mut bytes), None, Metadata::new())
        .unwrap();
    assert_eq!(changed.id, a.id);
    assert_eq!(changed.created_at, a.created_at);
    assert_eq!(changed.size, 0);
    assert_ne!(changed.blake3, a.blake3);
    assert_ne!(changed.sha256, a.sha256);
    assert_eq!(db.gc(false).unwrap().blobs, 0);
    assert_eq!(db.verify(&b.id).unwrap(), b);
    db.remove(&b.id).unwrap();
    assert!(matches!(db.get(&b.id), Err(Error::Missing { .. })));
    assert!(db.remove(&b.id).is_err());
    assert_eq!(db.gc(true).unwrap().bytes, 3);
    assert!(path(root, &b.blake3).exists());
    assert_eq!(db.gc(false).unwrap().bytes, 3);
    assert!(!path(root, &b.blake3).exists());
    assert_eq!(db.gc(false).unwrap().blobs, 0);
    assert_eq!(db.verify(&a.id).unwrap(), changed);
    assert_eq!(db.list().unwrap(), [changed]);
}

#[test]
fn metadata_merge_query_and_read_only_access() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Repository::init(dir.path()).unwrap();
    let meta = json!({"kind":"training","old":true,"metrics":{"loss":0.5,"epoch":3}});
    let a = db
        .add(&b"123"[..], None, meta.as_object().unwrap().clone())
        .unwrap();
    let patch = json!({"old":null,"metrics":{"loss":0.02}});
    let new = db
        .update(&a.id, None, Some("new"), patch.as_object().unwrap().clone())
        .unwrap();
    assert_eq!(
        new.metadata,
        json!({"kind":"training","metrics":{"loss":0.02,"epoch":3}})
    );
    assert_eq!(new.blake3, a.blake3);
    assert_eq!(new.sha256, a.sha256);
    let result = db
        .query("SELECT name, size FROM file_index WHERE metadata ->> '$.metrics.loss' < 0.1")
        .unwrap();
    assert_eq!(result.columns, ["name", "size"]);
    assert_eq!(result.rows, vec![vec![json!("new"), json!(3)]]);
    for sql in [
        "DELETE FROM files",
        "PRAGMA user_version=2",
        "ATTACH ':memory:' AS other",
        "SELECT 1; SELECT 2",
        "SELECT load_extension('x')",
    ] {
        assert!(db.query(sql).is_err(), "{sql}");
    }
    assert_eq!(db.get(&a.id).unwrap(), new);
}

#[test]
fn failed_input_and_corrupt_blob_never_replace_files() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("interrupted transfer"))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut db = Repository::init(root).unwrap();
    let data = vec![0x41; 1024 * 1024 + 7];
    let a = db.add(data.as_slice(), None, Metadata::new()).unwrap();
    let output = root.join("output");
    db.export(&a.id, &output).unwrap();
    assert_eq!(fs::read(&output).unwrap(), data);
    fs::write(&output, b"keep").unwrap();
    assert!(db.export(&a.id, &output).is_err());
    assert_eq!(fs::read(&output).unwrap(), b"keep");
    let mut broken = io::Cursor::new(b"partial").chain(Broken);
    assert!(
        db.update(&a.id, Some(&mut broken), Some("ignored"), Metadata::new())
            .is_err()
    );
    assert_eq!(db.get(&a.id).unwrap(), a);
    fs::write(path(root, &a.blake3), vec![0; data.len()]).unwrap();
    assert!(db.verify(&a.id).is_err());
    assert!(db.add(data.as_slice(), None, Metadata::new()).is_err());
    assert_eq!(db.list().unwrap().len(), 1);
    assert!(db.export(&a.id, root.join("bad")).is_err());
    assert!(!root.join("bad").exists());
}

#[test]
fn never_reinitialize_or_claim_foreign_storage() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    assert!(Repository::open(root).is_err());
    assert!(!root.join("index.sqlite").exists());
    fs::write(root.join("HEAD"), b"untouched").unwrap();
    assert!(Repository::init(root).is_err());
    assert_eq!(fs::read(root.join("HEAD")).unwrap(), b"untouched");
    let local = root.join("local");
    Repository::init(&local).unwrap();
    assert!(Repository::init(&local).is_err());
    Connection::open(local.join("index.sqlite"))
        .unwrap()
        .execute_batch("PRAGMA user_version=99")
        .unwrap();
    assert!(matches!(Repository::open(local), Err(Error::Format { .. })));
}

#[test]
fn gc_handles_uncommitted_blob_and_ignores_unrelated_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut db = Repository::init(root).unwrap();
    let sql = Connection::open(root.join("index.sqlite")).unwrap();
    sql.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON files BEGIN SELECT RAISE(ABORT,'injected failure'); END;").unwrap();
    assert!(db.add(&b"orphan"[..], None, Metadata::new()).is_err());
    assert!(db.list().unwrap().is_empty());
    let hash = blake3::hash(b"orphan").to_string();
    let blob = path(root, &hash);
    let other = blob.with_file_name("notes");
    fs::write(&other, b"not managed").unwrap();
    assert!(blob.is_file());
    assert_eq!(db.gc(false).unwrap().blobs, 1);
    assert!(!blob.exists());
    assert_eq!(fs::read(other).unwrap(), b"not managed");
}

#[test]
fn independent_writers_share_content() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let db = Repository::init(root).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut writer = Repository::open(root).unwrap();
                writer.add(&b"shared"[..], None, Metadata::new()).unwrap()
            });
        }
    });
    let files = db.list().unwrap();
    assert_eq!(files.len(), 4);
    for f in files {
        db.verify(&f.id).unwrap();
    }
    assert_eq!(
        db.query("SELECT count(*) FROM blobs").unwrap().rows,
        vec![vec![json!(1)]]
    );
}

#[test]
fn convenience_import_edit_and_query() -> artim_core::Result<()> {
    use artim_core::params;
    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Checkpoint {
        step: u32,
        kind: String,
    }
    let tmp = tempfile::tempdir().unwrap();
    let input = tmp.path().join("weights.bin");
    fs::write(&input, b"abc").unwrap();
    let root = tmp.path().join("repo");
    let mut repo = Repository::open_or_init(&root)?;
    let meta = Checkpoint {
        step: 1,
        kind: "train".into(),
    };
    let first = repo.add_file(&input, &meta)?;
    assert_eq!(first.name, None);
    assert_eq!(first.metadata_as::<Checkpoint>()?, meta);
    let second = repo.add_bytes(b"abc", json!({"step":2}))?;
    assert_eq!(first.blake3, second.blake3);
    repo.patch_metadata(&first.id, json!({"step":3}))?;
    repo.rename(&first.id, "latest")?;
    fs::write(&input, b"xyz").unwrap();
    let updated = repo.replace_file(&first.id, &input)?;
    assert_eq!(updated.name.as_deref(), Some("latest"));
    assert_eq!(updated.metadata_as::<Checkpoint>()?.step, 3);
    assert_ne!(updated.blake3, first.blake3);
    drop(repo);
    let mut repo = Repository::open_or_init(root)?;
    let files = repo.query_files(
        "SELECT * FROM file_index WHERE metadata ->> 'kind' = ? AND metadata ->> 'step' >= ?",
        params!["train", 3],
    )?;
    assert_eq!(files, [updated]);
    let count = repo.query_params("SELECT COUNT(*) FROM files WHERE name = ?", ["' OR 1=1 --"])?;
    assert_eq!(count.rows[0][0], 0);
    assert!(repo.query_files("DELETE FROM files", []).is_err());
    assert!(
        repo.query_params("SELECT ?; DELETE FROM files", [1])
            .is_err()
    );
    assert!(repo.add_bytes(b"bad", json!([1, 2])).is_err());
    assert!(repo.patch_metadata(&first.id, 42).is_err());
    assert_eq!(repo.list()?.len(), 2);
    Ok(())
}

#[test]
fn open_or_init_preserves_invalid_index() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("index.sqlite");
    fs::write(&path, b"not a database").unwrap();
    assert!(Repository::open_or_init(tmp.path()).is_err());
    assert_eq!(fs::read(path).unwrap(), b"not a database");
}

#[test]
fn artifacts_are_peer_collections_with_shared_members() -> artim_core::Result<()> {
    use artim_core::Member;
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = Repository::init(tmp.path())?;
    let a = repo.add_bytes(b"a", json!({}))?;
    let b = repo.add_bytes(b"b", json!({}))?;
    let ma = Member::new("shard", &a.id);
    let mb = Member::new("shard", &b.id);
    let item = repo.create_artifact(json!({"step":1}), [ma.clone(), mb.clone()])?;
    let other = repo.create_artifact(json!({"step":2}), [ma.clone()])?;
    assert_eq!(repo.get(&a.id)?, a);
    assert_eq!(repo.artifacts()?.len(), 2);
    let found = repo.query_artifacts(
        "SELECT * FROM artifact_index WHERE metadata ->> 'step' >= ?",
        [2],
    )?;
    assert_eq!(found.as_slice(), std::slice::from_ref(&other));
    assert_eq!(
        repo.query("SELECT count(*) FROM artifact_files WHERE role='shard'")?
            .rows[0][0],
        3
    );
    assert!(repo.create_artifact(json!({}), []).is_err());
    assert!(
        repo.create_artifact(json!({}), [ma.clone(), ma.clone()])
            .is_err()
    );
    assert!(
        repo.update_artifact(
            &item.id,
            json!({"step":3}),
            Some(vec![Member::new("shard", "missing")])
        )
        .is_err()
    );
    assert_eq!(repo.artifact(&item.id)?, item);
    let edited = repo.update_artifact(&item.id, json!({"step":3}), Some(vec![mb]))?;
    assert_eq!(edited.metadata["step"], 3);
    assert_eq!(edited.created_at, item.created_at);
    assert!(matches!(repo.remove(&a.id), Err(Error::InUse { .. })));
    repo.remove_artifact(&other.id)?;
    assert_eq!(repo.get(&a.id)?, a);
    repo.remove(&a.id)?;
    assert_eq!(repo.get(&b.id)?, b);
    Ok(())
}

#[test]
fn migrate_previous_links_to_artifact_members() -> artim_core::Result<()> {
    let tmp = tempfile::tempdir().unwrap();
    let mut repo = Repository::init(tmp.path())?;
    let a = repo.add_bytes(b"a", json!({"step":7}))?;
    let b = repo.add_bytes(b"b", json!({}))?;
    drop(repo);
    let db = Connection::open(tmp.path().join("index.sqlite"))?;
    db.execute_batch("DROP VIEW artifact_index; DROP TABLE artifact_files; DROP TABLE artifacts;
        CREATE TABLE file_dependencies(file_id TEXT,role TEXT,dependency_id TEXT); PRAGMA user_version=2;")?;
    db.execute(
        "INSERT INTO file_dependencies VALUES(?,'config',?)",
        [&a.id, &b.id],
    )?;
    drop(db);
    let repo = Repository::open(tmp.path())?;
    let items = repo.artifacts()?;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].metadata, a.metadata);
    assert_eq!(items[0].files.len(), 2);
    assert_eq!(items[0].files[0].file_id, b.id);
    assert_eq!(repo.get(&a.id)?, a);
    assert_eq!(repo.get(&b.id)?, b);
    assert!(!repo.schema()?.tables.contains_key("file_dependencies"));
    Ok(())
}
