//! Local writer outbox. Only the derived catalog segments are published.
use rusqlite::{Connection, params};
use snafu::{ResultExt, Snafu, ensure};
use std::path::{Path, PathBuf};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("writer database {}: {source}", path.display()))]
    Sqlite {
        path: PathBuf,
        source: rusqlite::Error,
    },
    #[snafu(display("unsupported writer schema {version} at {}",path.display()))]
    Version { path: PathBuf, version: i64 },
    #[snafu(display("writer database task: {source}"))]
    Task { source: tokio::task::JoinError },
    #[snafu(display("corrupt staged record {digest} in {}",path.display()))]
    Corrupt { path: PathBuf, digest: String },
}

type Result<T> = std::result::Result<T, Error>;

async fn run<T: Send + 'static>(
    root: &Path,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
) -> Result<T> {
    let path = root.join("staging/writer.sqlite");
    tokio::task::spawn_blocking(move || {
        let mut db = Connection::open(&path).context(SqliteSnafu { path: &path })?;
        let version = db
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .context(SqliteSnafu { path: &path })?;
        ensure!(matches!(version, 0 | 1), VersionSnafu { path, version });
        if version == 0 {
            let tx = db.transaction().context(SqliteSnafu { path: &path })?;
            tx.execute_batch(include_str!("../migrations/001-staging.sql"))
                .context(SqliteSnafu { path: &path })?;
            tx.commit().context(SqliteSnafu { path: &path })?;
        }
        f(&db).context(SqliteSnafu { path })
    })
    .await
    .context(TaskSnafu)?
}

pub async fn insert(root: &Path, id: String, bytes: Vec<u8>) -> Result<()> {
    run(root, move |db| {
        db.execute(
            "INSERT INTO pending(digest,record) VALUES (?,?)
                    ON CONFLICT(digest) DO UPDATE SET publishing=NULL",
            params![id, bytes],
        )?;
        Ok(())
    })
    .await
}

pub async fn records(root: &Path, head: Option<String>) -> Result<Vec<(String, Vec<u8>)>> {
    let rows = run(root, move |db| {
        // A crash after HEAD but before cleanup must not replay a removal.
        if let Some(id) = head {
            db.execute("DELETE FROM pending WHERE publishing=?", [id])?;
        }
        let mut stmt = db.prepare("SELECT digest,record FROM pending ORDER BY digest")?;
        stmt.query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()
    })
    .await?;
    for (digest, bytes) in &rows {
        ensure!(
            artim_core::blake3(bytes).to_string() == *digest,
            CorruptSnafu {
                path: root.join("staging/writer.sqlite"),
                digest
            }
        );
    }
    Ok(rows)
}

pub async fn mark(root: &Path, snapshot: String) -> Result<()> {
    run(root, move |db| {
        db.execute("UPDATE pending SET publishing=?", [snapshot])?;
        Ok(())
    })
    .await
}

pub async fn clear(root: &Path) -> Result<()> {
    run(root, |db| {
        db.execute("DELETE FROM pending", [])?;
        Ok(())
    })
    .await
}
