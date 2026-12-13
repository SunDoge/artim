use artim_core::{
    Artifact, ArtifactFile, ArtifactRecord, LocalStore, ObjectStore, ReadStore,
    registry::{CatalogReader, CatalogTable, FileRef, load_verified},
};
use artim_writer::RegistryWriter;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu, ensure};
use std::{path::Path, time::Instant};

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(transparent)]
    Store { source: artim_core::store::Error },
    #[snafu(transparent)]
    Registry { source: artim_core::registry::Error },
    #[snafu(transparent)]
    Writer { source: artim_writer::Error },
    #[snafu(transparent)]
    Reader { source: artim_reader::Error },
    #[snafu(transparent)]
    Sql { source: rusqlite::Error },
    #[snafu(transparent)]
    Json { source: serde_json::Error },
    #[snafu(transparent)]
    Io { source: std::io::Error },
    #[snafu(display("decode segment {key}: {source}"))]
    Decode { key: String, source: std::io::Error },
    #[snafu(display("invalid JSONL segment {key}"))]
    Invalid { key: String },
}
type Result<T> = std::result::Result<T, Error>;

#[derive(Default, Serialize, Deserialize, Clone)]
struct Manifest {
    artifacts: Vec<FileRef>,
    files: Vec<FileRef>,
}

fn segment(r: &FileRef) -> String {
    format!("segments/{}.jsonl.zst", r.digest.path())
}
fn manifest(r: &FileRef) -> String {
    format!("snapshots/{}.json", r.digest.path())
}

async fn upload(store: &LocalStore, bytes: &[u8]) -> Result<FileRef> {
    let encoded = zstd::bulk::compress(bytes, 3)?;
    let r = FileRef::new(&encoded);
    store.put_immutable(&segment(&r), &encoded).await?;
    Ok(r)
}

// Publish only in the lab's separate temporary metadata store.
async fn publish(store: &LocalStore, m: &Manifest) -> Result<FileRef> {
    let bytes = serde_json::to_vec(m)?;
    let r = FileRef::new(&bytes);
    store.put_immutable(&manifest(&r), &bytes).await?;
    load_verified(store, &manifest(&r), &r).await?;
    for part in m.artifacts.iter().chain(&m.files) {
        load_verified(store, &segment(part), part).await?;
    }
    store.put_mutable("HEAD", &serde_json::to_vec(&r)?).await?;
    Ok(r)
}

fn cache(path: &Path) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.execute_batch(include_str!("schema.sql"))?;
    Ok(db)
}

#[derive(Default, Debug)]
struct Traffic {
    gets: usize,
    bytes: usize,
}

async fn open(
    path: &Path,
    store: &dyn ReadStore,
    files: bool,
    pinned: Option<&FileRef>,
) -> Result<(Connection, Traffic)> {
    let mut db = cache(path)?;
    let traffic = sync(&mut db, store, files, pinned).await?;
    Ok((db, traffic))
}

async fn sync(
    db: &mut Connection,
    store: &dyn ReadStore,
    files: bool,
    pinned: Option<&FileRef>,
) -> Result<Traffic> {
    let mut traffic = Traffic::default();
    let head = match pinned {
        Some(r) => r.clone(),
        None => {
            let bytes = store.get("HEAD").await?;
            traffic.gets += 1;
            traffic.bytes += bytes.len();
            serde_json::from_slice(&bytes)?
        }
    };
    let id = head.digest.to_string();
    let cached: Option<Vec<u8>> = db
        .query_row("SELECT body FROM snapshots WHERE id=?1", [&id], |r| {
            r.get(0)
        })
        .optional()?;
    let body = match cached {
        Some(bytes) if FileRef::new(&bytes) == head => bytes,
        _ => {
            let bytes = load_verified(store, &manifest(&head), &head).await?;
            traffic.gets += 1;
            traffic.bytes += bytes.len();
            bytes
        }
    };
    let m: Manifest = serde_json::from_slice(&body)?;
    // One independent cache per registry. Only local, disposable DB state changes.
    let tx = db.transaction()?;
    tx.execute(
        "INSERT OR IGNORE INTO snapshots VALUES (?,?)",
        params![id, body],
    )?;
    tx.execute("DELETE FROM active", [])?;
    for (table, refs) in [("artifacts", m.artifacts), ("files", m.files)] {
        if table == "files" && !files {
            continue;
        }
        for r in refs {
            let digest = r.digest.to_string();
            tx.execute("INSERT INTO active VALUES (?,?)", [table, &digest])?;
            if tx.execute(
                "INSERT OR IGNORE INTO imported VALUES (?,?)",
                [table, &digest],
            )? == 0
            {
                continue;
            }
            let key = segment(&r);
            let bytes = load_verified(store, &key, &r).await?;
            traffic.gets += 1;
            traffic.bytes += bytes.len();
            let raw =
                zstd::bulk::decompress(&bytes, 32 << 20).context(DecodeSnafu { key: &key })?;
            let text =
                std::str::from_utf8(&raw).map_err(|_| Error::Invalid { key: key.clone() })?;
            ensure!(text.ends_with('\n'), InvalidSnafu { key });
            let mut insert = tx.prepare_cached("INSERT INTO records(t,d,doc) VALUES (?,?,?)")?;
            for line in text.lines() {
                insert.execute([table, &digest, line])?;
            }
        }
    }
    tx.commit()?;
    Ok(traffic)
}

const QUERY: &str = "SELECT _artim_id FROM artifacts WHERE width = 960 AND format = 'onnx'";

fn select(db: &Connection) -> Result<Vec<String>> {
    let mut stmt = db.prepare_cached(QUERY)?;
    let mut rows = stmt
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    rows.sort();
    Ok(rows)
}

async fn glue(store: &LocalStore) -> Result<Vec<String>> {
    let result = artim_reader::sql::execute_store(store, None, QUERY).await?;
    let mut rows: Vec<_> = result["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r[0].as_str().unwrap().to_owned())
        .collect();
    rows.sort();
    Ok(rows)
}

async fn stage(writer: &RegistryWriter, start: usize, n: usize) -> Result<()> {
    let blob = writer.store_blob(b"shared fixture").await?;
    for i in start..start + n {
        let mut artifact = Artifact {
            name: "demo".into(),
            version: format!("1.0.{i}"),
            files: vec![ArtifactFile {
                path: "demo.bin".into(),
                blob: blob.clone(),
                ..Default::default()
            }],
            ..Default::default()
        };
        artifact
            .metadata
            .insert("width".into(), (if i % 10 == 0 { 960 } else { 640 }).into());
        artifact.metadata.insert("format".into(), "onnx".into());
        writer
            .stage_artifact(ArtifactRecord {
                id: format!("model:demo@1.0.{i}"),
                artifact,
                published_at: None,
                schema: None,
            })
            .await?;
    }
    writer.publish().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let root = tmp.path();
    let writer = RegistryWriter::init(root.join("v2")).await?;
    let source = LocalStore::new(root.join("v2"));
    let remote = LocalStore::new(root.join("lab"));
    let path = root.join("cache.sqlite");
    let mut previous = [Vec::new(), Vec::new()];
    let mut m = Manifest::default();
    let mut first = None;
    for (start, n) in [(0, 1000), (1000, 100)] {
        stage(&writer, start, n).await?;
        let catalogs = CatalogReader::open(&source, None).await?;
        for ((table, parts), old) in [
            (CatalogTable::Models, &mut m.artifacts),
            (CatalogTable::ModelFiles, &mut m.files),
        ]
        .into_iter()
        .zip(&mut previous)
        {
            let bytes = catalogs.load(table).await?;
            let delta = bytes
                .strip_prefix(old.as_slice())
                .expect("append-only fixture");
            for chunk in delta
                .split_inclusive(|&b| b == b'\n')
                .collect::<Vec<_>>()
                .chunks(250)
            {
                parts.push(upload(&remote, &chunk.concat()).await?);
            }
            *old = bytes;
        }
        let head = publish(&remote, &m).await?;
        println!(
            "one zstd artifact catalog bytes={}",
            zstd::bulk::compress(&previous[0], 3)?.len()
        );
        first.get_or_insert(head);
        println!(
            "rows={} v2 artifact bytes={} file bytes={}",
            start + n,
            previous[0].len(),
            previous[1].len()
        );
        for label in ["sync", "reopen"] {
            let now = Instant::now();
            let (db, traffic) = open(&path, &remote, false, None).await?;
            let rows = select(&db)?;
            println!("{label} + query {:?} {traffic:?}", now.elapsed());
            assert_eq!(rows.len(), (start + n) / 10);
        }
    }
    let (mut db, _) = open(&path, &remote, false, None).await?;
    let expected = glue(&source).await?;
    assert_eq!(select(&db)?, expected);
    let now = Instant::now();
    for _ in 0..20 {
        assert_eq!(glue(&source).await?, expected);
    }
    println!(
        "GlueSQL v2 local incl. store reads {:?}",
        now.elapsed() / 20
    );
    let now = Instant::now();
    for _ in 0..20 {
        assert_eq!(select(&db)?, expected);
    }
    println!("SQLite cached {:?}", now.elapsed() / 20);
    db.execute_batch("DROP INDEX dimensions")?;
    let now = Instant::now();
    for _ in 0..20 {
        assert_eq!(select(&db)?, expected);
    }
    println!("SQLite no dimensions index {:?}", now.elapsed() / 20);
    db.execute_batch("CREATE INDEX dimensions ON records(t,d,width,format)")?;
    println!("lazy files {:?}", sync(&mut db, &remote, true, None).await?);
    let count: i64 = db.query_row(
        "SELECT count(*) FROM artifacts JOIN artifact_files ON _artim_id=artifact_id",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(count, 1100);
    println!("SQLite bytes={}", path.metadata()?.len());
    println!(
        "historical {:?}",
        sync(&mut db, &remote, false, first.as_ref()).await?
    );
    assert_eq!(select(&db)?.len(), 100);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &[u8] = b"{\"_artim_id\":\"a\",\"width\":960,\"format\":\"onnx\"}\n";
    const B: &[u8] =
        b"{\"_artim_id\":\"b\",\"width\":960,\"format\":\"onnx\",\"extra\":{\"epoch\":7}}\n";

    #[tokio::test]
    async fn incremental_reopen_and_independent_snapshots() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let store = LocalStore::new(tmp.path().join("remote"));
        let path = tmp.path().join("cache.sqlite");
        let mut m = Manifest {
            artifacts: vec![upload(&store, A).await?],
            files: vec![upload(&store, b"{\"model_id\":\"a\",\"path\":\"x\"}\n").await?],
        };
        let first = publish(&store, &m).await?;
        let (a, t) = open(&path, &store, false, None).await?;
        assert_eq!(t.gets, 3);
        m.artifacts.push(upload(&store, B).await?);
        publish(&store, &m).await?;
        let (mut b, t) = open(&path, &store, false, None).await?;
        assert_eq!(t.gets, 3);
        assert_eq!(select(&b)?, ["a", "b"]);
        assert_eq!(select(&a)?, ["a"]);
        assert_eq!(
            b.query_row(
                "SELECT json_extract(metadata,'$.extra.epoch') FROM artifacts WHERE _artim_id='b'",
                [],
                |r| r.get::<_, i64>(0)
            )?,
            7
        );
        assert_eq!(sync(&mut b, &store, true, None).await?.gets, 2);
        assert_eq!(open(&path, &store, true, None).await?.1.gets, 1);
        assert_eq!(sync(&mut b, &store, false, Some(&first)).await?.gets, 0);
        assert_eq!(select(&b)?, ["a"]);
        Ok(())
    }

    #[tokio::test]
    async fn corruption_rolls_back_entire_import() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let store = LocalStore::new(tmp.path().join("remote"));
        let mut m = Manifest {
            artifacts: vec![upload(&store, A).await?],
            files: vec![],
        };
        publish(&store, &m).await?;
        let (mut db, _) = open(&tmp.path().join("cache.sqlite"), &store, false, None).await?;
        m.artifacts.push(upload(&store, B).await?);
        let bad = upload(&store, b"{\"_artim_id\":\"c\"}\n").await?;
        m.artifacts.push(bad.clone());
        publish(&store, &m).await?;
        // Fault injection only in this test's disposable directory.
        std::fs::write(store.root().join(segment(&bad)), b"corrupt")?;
        assert!(matches!(
            sync(&mut db, &store, false, None).await,
            Err(Error::Registry {
                source: artim_core::registry::Error::DigestMismatch { .. }
            })
        ));
        assert_eq!(select(&db)?, ["a"]);
        assert_eq!(
            db.query_row("SELECT count(*) FROM records", [], |r| r.get::<_, i64>(0))?,
            1
        );
        assert!(publish(&store, &m).await.is_err());
        Ok(())
    }
}
