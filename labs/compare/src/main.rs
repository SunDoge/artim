mod fixture;

use snafu::Snafu;
use std::time::Instant;

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(transparent)]
    Store { source: artim_core::store::Error },
    #[snafu(transparent)]
    Registry { source: artim_core::registry::Error },
    #[snafu(transparent)]
    Io { source: std::io::Error },
    #[snafu(transparent)]
    Json { source: serde_json::Error },
    #[cfg(feature = "glue")]
    #[snafu(transparent)]
    Glue { source: artim_reader::Error },
    #[cfg(feature = "sqlite")]
    #[snafu(transparent)]
    Sqlite { source: rusqlite::Error },
    #[cfg(feature = "duck")]
    #[snafu(transparent)]
    Duck { source: duckdb::Error },
}
type Result<T> = std::result::Result<T, Error>;

fn id(i: usize) -> String {
    format!("model:demo@1.0.{i}")
}

#[cfg(any(feature = "sqlite", feature = "duck"))]
fn parts(n: usize) -> Vec<String> {
    (0..n.div_ceil(10_000))
        .map(|i| format!("part{i}.jsonl.zst"))
        .collect()
}

#[cfg(feature = "sqlite")]
fn sqlite(n: usize, mode: &str, phase: &str) -> Result<rusqlite::Connection> {
    let mut db = rusqlite::Connection::open(if mode == "scan" {
        "scan.sqlite"
    } else {
        "cache.sqlite"
    })?;
    if matches!(phase, "warm" | "repeat" | "verify") {
        return Ok(db);
    }
    let tx = db.transaction()?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS artifacts(
        doc TEXT NOT NULL CHECK(json_valid(doc)),
        _artim_id TEXT GENERATED ALWAYS AS (doc->>'_artim_id') UNIQUE,
        width AS (doc->>'width'), format AS (doc->>'format'));",
    )?;
    if mode == "sqlite" {
        tx.execute_batch(
            "CREATE INDEX IF NOT EXISTS dimensions ON artifacts(width,format,_artim_id);",
        )?;
    }
    let files = if phase == "append" {
        vec!["delta.jsonl.zst".into()]
    } else {
        parts(n)
    };
    for path in files {
        let data = zstd::bulk::decompress(&std::fs::read(path)?, 32 << 20)?;
        let mut stmt = tx.prepare("INSERT INTO artifacts(doc) VALUES (?)")?;
        for line in std::str::from_utf8(&data).expect("fixture UTF-8").lines() {
            stmt.execute([line])?;
        }
    }
    tx.commit()?;
    Ok(db)
}

#[cfg(feature = "duck")]
fn duck(n: usize, mode: &str, phase: &str) -> Result<duckdb::Connection> {
    let direct = mode == "direct";
    let config = duckdb::Config::default()
        .threads(4)?
        .with("autoinstall_known_extensions", "false")?;
    let db = if direct {
        duckdb::Connection::open_in_memory_with_flags(config)?
    } else {
        duckdb::Connection::open_with_flags("cache.duckdb", config)?
    };
    let paths = parts(n)
        .iter()
        .map(|p| format!("'{p}'"))
        .collect::<Vec<_>>()
        .join(",");
    // Only fixed, locally generated filenames are interpolated here.
    let base = format!("read_json_auto([{paths}], format='newline_delimited', union_by_name=true)");
    let delta = "read_json_auto('delta.jsonl.zst', format='newline_delimited')";
    if direct {
        let extra = if matches!(phase, "append" | "verify") {
            format!(" UNION ALL BY NAME SELECT * FROM {delta}")
        } else {
            String::new()
        };
        db.execute_batch(&format!(
            "CREATE VIEW artifacts AS SELECT * FROM {base}{extra}"
        ))?;
    } else if phase == "init" {
        db.execute_batch(&format!("CREATE TABLE artifacts AS SELECT * FROM {base}"))?;
    } else if phase == "append" {
        db.execute_batch(&format!(
            "BEGIN; ALTER TABLE artifacts ADD COLUMN new_field VARCHAR;
            INSERT INTO artifacts BY NAME SELECT * FROM {delta}; COMMIT;"
        ))?;
    }
    Ok(db)
}

#[cfg(any(feature = "sqlite", feature = "duck"))]
macro_rules! fetch {
    ($db:expr,$sql:expr) => {{
        let mut stmt = $db.prepare_cached($sql)?;
        let rows = stmt
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        rows
    }};
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let (mode, phase, n) = (
        args[1].as_str(),
        args[2].as_str(),
        args[3].parse::<usize>().unwrap(),
    );
    if mode == "fixture" {
        return fixture::generate(n).await;
    }
    let start = Instant::now();
    let total = if matches!(phase, "append" | "verify") {
        n + 100
    } else {
        n
    };
    #[cfg(feature = "sqlite")]
    let sqlite_db = if matches!(mode, "sqlite" | "scan") {
        Some(sqlite(n, mode, phase)?)
    } else {
        None
    };
    #[cfg(feature = "duck")]
    let duck_db = if matches!(mode, "direct" | "persist") {
        Some(duck(n, mode, phase)?)
    } else {
        None
    };
    let store = artim_core::LocalStore::new(if matches!(phase, "append" | "verify") {
        "new"
    } else {
        "old"
    });
    let setup = start.elapsed();
    let mut times = Vec::new();
    let mut expected = (0..total).step_by(20).map(id).collect::<Vec<_>>();
    expected.sort_unstable();
    for _ in 0..if phase == "repeat" { 11 } else { 1 } {
        #[cfg(any(feature = "sqlite", feature = "duck", feature = "glue"))]
        let sql = "SELECT _artim_id FROM artifacts WHERE width = 960 AND format = 'onnx'";
        let now = Instant::now();
        let mut rows: Vec<String> = match mode {
            #[cfg(feature = "sqlite")]
            "sqlite" | "scan" => fetch!(sqlite_db.as_ref().unwrap(), sql),
            #[cfg(feature = "duck")]
            "direct" | "persist" => fetch!(duck_db.as_ref().unwrap(), sql),
            #[cfg(feature = "glue")]
            "glue" => {
                let data = artim_reader::sql::execute_store(&store, None, sql).await?;
                data["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v[0].as_str().unwrap().to_owned())
                    .collect()
            }
            "native" => {
                use artim_core::registry::{ArtifactRow, CatalogReader, CatalogTable};
                let raw = CatalogReader::open(&store, None)
                    .await?
                    .load(CatalogTable::Models)
                    .await?;
                let mut ids = vec![];
                for line in raw.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
                    let r: ArtifactRow = serde_json::from_slice(line)?;
                    if r.artifact.metadata["width"] == 960
                        && r.artifact.metadata["format"] == "onnx"
                    {
                        ids.push(r.id);
                    }
                }
                ids
            }
            _ => panic!("build the corresponding engine feature"),
        };
        rows.sort_unstable();
        times.push(now.elapsed().as_secs_f64() * 1000.);
        assert_eq!(rows, expected);
    }
    // Reading this process's high-water mark avoids counting the Python parent.
    let status = std::fs::read_to_string("/proc/self/status")?;
    let rss = status
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap();
    println!(
        "{} {} {}",
        rss,
        setup.as_secs_f64() * 1000.,
        times
            .iter()
            .map(f64::to_string)
            .collect::<Vec<_>>()
            .join(" ")
    );
    #[cfg(any(feature = "sqlite", feature = "duck"))]
    if phase == "repeat" {
        // No index on the nested field. Use the exact same integer aggregate.
        let sum = (0..n as i64).sum::<i64>();
        let mut samples = Vec::new();
        for _ in 0..6 {
            let t = Instant::now();
            let value: i64 = match mode {
                #[cfg(feature = "sqlite")]
                "sqlite" | "scan" => sqlite_db
                    .as_ref()
                    .unwrap()
                    .prepare_cached(
                        "SELECT sum(json_extract(doc,'$.metrics.epoch')) FROM artifacts",
                    )?
                    .query_row([], |r| r.get(0))?,
                #[cfg(feature = "duck")]
                "direct" | "persist" => duck_db
                    .as_ref()
                    .unwrap()
                    .prepare_cached("SELECT CAST(sum(metrics.epoch) AS BIGINT) FROM artifacts")?
                    .query_row([], |r| r.get(0))?,
                _ => return Ok(()),
            };
            samples.push(t.elapsed().as_secs_f64() * 1000.);
            assert_eq!(value, sum);
        }
        println!(
            "{}",
            samples
                .iter()
                .skip(1)
                .map(f64::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        );
    }
    if phase == "verify" {
        #[cfg(feature = "sqlite")]
        if let Some(db) = sqlite_db {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM artifacts WHERE doc->>'new_field'='added'
                 AND json_extract(doc,'$.metrics.epoch') IS NOT NULL",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(count, 100);
        }
        #[cfg(feature = "duck")]
        if let Some(db) = duck_db {
            let count: i64 = db.query_row(
                "SELECT count(*) FROM artifacts
                 WHERE new_field='added' AND metrics.epoch IS NOT NULL",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(count, 100);
        }
    }
    Ok(())
}
