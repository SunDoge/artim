use gluesql::prelude::{Glue, JsonStorage, Payload};
use serde_json::json;
use snafu::{ResultExt, Snafu};
use std::{
    fs::{self, File},
    hint::black_box,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const QUERY: &str = "SELECT version FROM models
    WHERE name = 'yolox' AND release_seq >= 10 AND input_width = 960
        AND input_height = 960 AND format = 'onnx'
    ORDER BY release_seq DESC LIMIT 5";

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(display("{operation} {}: {source}", path.display()))]
    Io {
        operation: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    #[snafu(display("Open GlueSQL storage at {}: {source}", path.display()))]
    OpenStorage {
        path: PathBuf,
        source: gluesql::core::error::Error,
    },
    #[snafu(display("Run query `{sql}`: {source}"))]
    Query {
        sql: String,
        source: gluesql::core::error::Error,
    },
}

fn write_rows(file: File, releases: std::ops::RangeInclusive<usize>) -> io::Result<()> {
    let mut writer = BufWriter::new(file);
    for release in releases {
        let mut row = json!({
            "id": format!("model:yolox@1.{release}.0"),
            "name": "yolox",
            "version": format!("1.{release}.0"),
            "release_seq": release,
            "input_width": if release.is_multiple_of(2) { 960 } else { 640 },
            "input_height": 960,
            "format": if release.is_multiple_of(3) { "safetensors" } else { "onnx" },
            "total_size": 4_000_000 + release * 1000,
        });
        if release >= 101 {
            row["supports_dynamic_batch"] = json!(true);
        }
        writeln!(writer, "{row}")?;
    }
    writer.flush()
}

fn create_catalog(dir: &Path, count: usize) -> Result<PathBuf, Error> {
    fs::create_dir(dir).context(IoSnafu {
        operation: "Create snapshot directory",
        path: dir,
    })?;
    let path = dir.join("models.jsonl");
    File::create_new(&path)
        .and_then(|file| write_rows(file, 1..=count))
        .context(IoSnafu {
            operation: "Write snapshot catalog",
            path: &path,
        })?;
    Ok(path)
}

fn open(dir: &Path) -> Result<Glue<JsonStorage>, Error> {
    let storage = JsonStorage::new(dir).context(OpenStorageSnafu { path: dir })?;
    Ok(Glue::new(storage))
}

fn select(glue: &mut Glue<JsonStorage>, sql: &str) -> Result<Vec<Payload>, Error> {
    glue.execute(sql).context(QuerySnafu { sql })
}

fn benchmark(root: &Path, count: usize, samples: usize) -> Result<(), Error> {
    let dir = root.join(count.to_string());
    let path = create_catalog(&dir, count)?;
    let bytes = fs::metadata(&path)
        .context(IoSnafu {
            operation: "Read catalog size",
            path,
        })?
        .len();

    let start = Instant::now();
    let mut glue = open(&dir)?;
    let result = select(&mut glue, QUERY)?;
    let first = start.elapsed();
    assert!(matches!(&result[..], [Payload::Select { rows, .. }] if rows.len() == 5));

    let mut warm = Vec::with_capacity(samples);
    for _ in 0..samples {
        let start = Instant::now();
        black_box(select(&mut glue, QUERY)?);
        warm.push(start.elapsed());
    }
    warm.sort_unstable();
    println!(
        "{count:>5} versions | {bytes:>7} bytes | open + first query {:>8.3} ms | warm p50 {:>8.3} ms | warm p95 {:>8.3} ms ({samples} samples)",
        first.as_secs_f64() * 1000.0,
        warm[samples.div_ceil(2) - 1].as_secs_f64() * 1000.0,
        warm[(samples * 95).div_ceil(100) - 1].as_secs_f64() * 1000.0,
    );
    Ok(())
}

fn main() -> Result<(), Error> {
    let root = tempfile::tempdir().context(IoSnafu {
        operation: "Create benchmark scratch directory under",
        path: std::env::temp_dir(),
    })?;
    println!("{QUERY}");
    benchmark(root.path(), 100, 200)?;
    benchmark(root.path(), 10_000, 200)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use gluesql::prelude::Value;
    use std::fs::OpenOptions;

    fn rows(glue: &mut Glue<JsonStorage>, sql: &str) -> Vec<Vec<Value>> {
        match select(glue, sql).unwrap().pop().unwrap() {
            Payload::Select { rows, .. } => rows,
            payload => panic!("expected selected rows, got {payload:?}"),
        }
    }

    #[test]
    fn scans_versions_and_keeps_snapshots_isolated() {
        let root = tempfile::tempdir().unwrap();
        let old_dir = root.path().join("old");
        let old_path = create_catalog(&old_dir, 100).unwrap();
        let old_bytes = fs::read(&old_path).unwrap();
        let mut old = open(&old_dir).unwrap();
        let expected = [100, 98, 94, 92, 88].map(|n| vec![Value::Str(format!("1.{n}.0"))]);
        assert_eq!(rows(&mut old, QUERY), expected);
        assert_eq!(
            rows(
                &mut old,
                "SELECT version FROM models WHERE release_seq >= 98 AND input_width = 960 AND input_height = 960 AND format = 'onnx' ORDER BY release_seq"
            ),
            [98, 100].map(|n| vec![Value::Str(format!("1.{n}.0"))])
        );

        let new_dir = root.path().join("new");
        fs::create_dir(&new_dir).unwrap();
        let new_path = new_dir.join("models.jsonl");
        fs::copy(&old_path, &new_path).unwrap();
        write_rows(
            OpenOptions::new().append(true).open(&new_path).unwrap(),
            101..=104,
        )
        .unwrap();
        let new_bytes = fs::read(&new_path).unwrap();
        assert!(new_bytes.starts_with(&old_bytes));

        let mut new = open(&new_dir).unwrap();
        assert_eq!(rows(&mut old, QUERY), expected);
        assert_eq!(
            rows(&mut new, QUERY),
            [104, 100, 98, 94, 92].map(|n| vec![Value::Str(format!("1.{n}.0"))])
        );
        assert_eq!(
            rows(
                &mut new,
                "SELECT supports_dynamic_batch FROM models WHERE release_seq >= 100 ORDER BY release_seq LIMIT 2"
            ),
            [vec![Value::Null], vec![Value::Bool(true)]]
        );
        assert_eq!(
            rows(
                &mut old,
                "SELECT version FROM models WHERE release_seq <= 10 ORDER BY version DESC LIMIT 1"
            ),
            [vec![Value::Str("1.9.0".to_owned())]]
        );
        assert_eq!(fs::read(old_path).unwrap(), old_bytes);
        assert_eq!(fs::read(new_path).unwrap(), new_bytes);
    }
}
