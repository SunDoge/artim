# /// script
# requires-python = ">=3.11"
# dependencies = ["pylance==14.0.3", "pyarrow==26.0.1"]
# ///
"""Run with uv run --no-project experiments/lance_metadata.py."""

import argparse
from collections import Counter
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import tempfile
from threading import Lock, Thread
from time import perf_counter
import tomllib
from urllib.parse import parse_qs, unquote, urlsplit
from urllib.request import urlopen
from xml.sax.saxutils import escape

import lance
from lance.indices import IndexConfig
import pyarrow as pa


def inventory(root):
    return {
        str(path.relative_to(root)): (path.stat().st_size, sha256(path.read_bytes()).digest())
        for path in root.rglob("*")
        if path.is_file()
    }


def delta(old, new):
    changed = [size for path, (size, digest) in new.items() if old.get(path) != (size, digest)]
    return {"files": len(changed), "bytes": sum(changed)}


def arrow_table(rows):
    return pa.table({
        "name": [row["name"] for row in rows],
        "version": [row["version"] for row in rows],
        "document": pa.array([json.dumps(row) for row in rows], type=pa.json_()),
    })


def sqlite_snapshot(connection, path):
    connection.commit()
    connection.execute("VACUUM INTO ?", (str(path),))


class ReadOnlyServer(ThreadingHTTPServer):
    def __init__(self, root):
        super().__init__(("127.0.0.1", 0), Handler)
        self.root = root
        self.requests = []
        self.lock = Lock()

    def reset(self):
        with self.lock:
            self.requests.clear()

    def stats(self):
        with self.lock:
            return {
                "requests": len(self.requests),
                "methods": dict(Counter(method for method, _, _, _ in self.requests)),
                "statuses": dict(Counter(status for _, _, status, _ in self.requests)),
                "body_bytes": sum(size for _, _, _, size in self.requests),
            }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def handle_file(self, with_body):
        parsed = urlsplit(self.path)
        key = unquote(parsed.path).lstrip("/")
        query = parse_qs(parsed.query)
        if key.rstrip("/") == "bucket" and "list-type" in query:
            prefix = query.get("prefix", [""])[0]
            entries = []
            for file in sorted(self.server.root.rglob("*")):
                if file.is_file():
                    name = str(file.relative_to(self.server.root))
                    if name.startswith(prefix):
                        entries.append(
                            f"<Contents><Key>{escape(name)}</Key><Size>{file.stat().st_size}</Size>"
                            "<LastModified>2025-01-01T00:00:00.000Z</LastModified></Contents>"
                        )
            body = (
                '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                "<Name>bucket</Name><IsTruncated>false</IsTruncated>"
                f"{''.join(entries)}</ListBucketResult>"
            ).encode()
            self.respond(200, body, with_body)
            return
        file = (self.server.root / key.removeprefix("bucket/")).resolve()
        if not file.is_relative_to(self.server.root) or not file.is_file():
            self.respond(404, b"", with_body)
            return
        size = file.stat().st_size
        lo, hi = 0, size - 1
        content_range = None
        if header := self.headers.get("Range"):
            start, end = header.removeprefix("bytes=").split("-", 1)
            lo = int(start) if start else max(0, size - int(end))
            hi = min(hi, int(end)) if start and end else hi
            if lo > hi:
                self.respond(416, b"", with_body)
                return
            content_range = f"bytes {lo}-{hi}/{size}"
        with file.open("rb") as stream:
            stream.seek(lo)
            data = stream.read(hi - lo + 1) if with_body else b""
        self.respond(206 if content_range else 200, data, with_body, hi - lo + 1, content_range)

    def respond(self, status, data, with_body, length=None, content_range=None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(data) if length is None else length))
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("ETag", '"lance-experiment"')
        self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
        if content_range:
            self.send_header("Content-Range", content_range)
        self.end_headers()
        with self.server.lock:
            self.server.requests.append((self.command, self.path, status, len(data) if with_body else 0))
        if with_body:
            self.wfile.write(data)

    def do_GET(self):
        self.handle_file(True)

    def do_HEAD(self):
        self.handle_file(False)


def timed(server, query):
    server.reset()
    start = perf_counter()
    assert query() == 1
    return {"ms": round(1000 * (perf_counter() - start), 2), **server.stats()}


def benchmark(root, initial, added, server):
    root.mkdir()
    dataset_dir = root / "models.lance"
    dataset = lance.write_dataset(arrow_table(initial), dataset_dir)
    dataset.create_scalar_index("version", "BTREE")
    dataset.create_scalar_index("document", IndexConfig(
        index_type="json", parameters={"target_index_type": "btree", "path": "input_width"},
    ))
    baseline = inventory(dataset_dir)
    baseline_version = dataset.version
    appended = lance.write_dataset(arrow_table([added]), dataset_dir, mode="append")
    after_append = inventory(dataset_dir)
    assert all(after_append[key] == value for key, value in baseline.items() if key.startswith("data/"))
    assert lance.dataset(dataset_dir, version=baseline_version).count_rows() == len(initial)
    append_version = appended.version
    appended.optimize.optimize_indices(num_indices_to_merge=0)
    after_index_update = inventory(dataset_dir)

    sqlite = sqlite3.connect(":memory:")
    sqlite.execute("CREATE TABLE models(version TEXT PRIMARY KEY, document TEXT)")
    sqlite.execute("CREATE INDEX model_width ON models(json_extract(document, '$.input_width'))")
    sqlite.executemany("INSERT INTO models VALUES (?, ?)",
                       [(row["version"], json.dumps(row)) for row in initial])
    sqlite_snapshot(sqlite, root / "v1.sqlite")
    sqlite.execute("INSERT INTO models VALUES (?, ?)", (added["version"], json.dumps(added)))
    sqlite_snapshot(sqlite, root / "v2.sqlite")
    sqlite.close()

    endpoint = f"http://127.0.0.1:{server.server_port}"
    options = {
        "aws_endpoint": endpoint, "aws_region": "us-east-1",
        "aws_allow_http": "true", "aws_skip_signature": "true",
    }
    remote = f"s3://bucket/{root.name}/models.lance"
    expected_documents = {row["version"]: row for row in [*initial, added]}
    width_filter = "json_get_int(document, 'input_width') = 960"
    width_plan = dataset.scanner(columns=["version"], filter=width_filter).explain_plan()
    width_count = dataset.to_table(columns=["version"], filter=width_filter).num_rows
    assert width_count == sum(row["input_width"] == 960 for row in initial)

    def cold_lance(version):
        table = lance.dataset(remote, version=append_version, storage_options=options).to_table(
            columns=["version", "document"], filter=f"version = '{version}'",
        )
        assert table["version"].to_pylist() == [version]
        assert json.loads(table["document"][0].as_py()) == expected_documents[version]
        return table.num_rows

    def cold_sqlite(version):
        with urlopen(f"{endpoint}/{root.name}/v2.sqlite") as response:
            data = response.read()
        cache = root / "cold-cache.sqlite"
        cache.write_bytes(data)
        with sqlite3.connect(f"{cache.as_uri()}?mode=ro&immutable=1", uri=True) as connection:
            rows = connection.execute("SELECT version, document FROM models WHERE version = ?", (version,)).fetchall()
        assert [row[0] for row in rows] == [version]
        assert json.loads(rows[0][1]) == expected_documents[version]
        return len(rows)

    try:
        lance.dataset(f"{endpoint}/{root.name}/models.lance", version=appended.version).count_rows()
        plain_http = "ok"
    except Exception as error:
        plain_http = str(error).splitlines()[0]

    return {
        "rows": [len(initial), len(initial) + 1],
        "lance_initial_bytes": sum(size for size, _ in baseline.values()),
        "lance_append": delta(baseline, after_append),
        "lance_append_with_index_update": delta(baseline, after_index_update),
        "sqlite_initial_bytes": (root / "v1.sqlite").stat().st_size,
        "sqlite_publish_bytes": (root / "v2.sqlite").stat().st_size,
        "lance_json_path_used_index": "ScalarIndex" in width_plan,
        "lance_json_path_plan": width_plan,
        "plain_http": plain_http,
        "cold_existing": {
            "lance": timed(server, lambda: cold_lance(initial[0]["version"])),
            "sqlite": timed(server, lambda: cold_sqlite(initial[0]["version"])),
        },
        "cold_appended": {
            "lance": timed(server, lambda: cold_lance(added["version"])),
            "sqlite": timed(server, lambda: cold_sqlite(added["version"])),
        },
    }


def mixed_json(root):
    docs = [{"x": 960}, {"x": "960"}, {"x": False}]
    table = pa.table({
        "id": pa.array(range(len(docs)), pa.int64()),
        "document": pa.array([json.dumps(doc) for doc in docs], type=pa.json_()),
    })
    dataset = lance.write_dataset(table, root)
    try:
        dataset.create_scalar_index("document", IndexConfig(
            index_type="json", parameters={"target_index_type": "btree", "path": "x"},
        ))
        index = "created"
    except Exception as error:
        index = str(error).splitlines()[0]
    matches = {}
    for kind, literal in [("int", "960"), ("string", "'960'"), ("bool", "false")]:
        try:
            matches[kind] = dataset.to_table(
                columns=["id"], filter=f"json_get_{kind}(document, 'x') = {literal}"
            )["id"].to_pylist()
        except Exception as error:
            matches[kind] = str(error).splitlines()[0]
    return {"index": index, "matches": matches}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10_000)
    args = parser.parse_args()
    if args.rows < 1:
        parser.error("--rows must be positive")
    manifest = Path(__file__).resolve().parents[1] / "examples/yolox-manga-text-detection/artim.toml"
    nano, tiny = tomllib.loads(manifest.read_text())["models"]
    initial = [
        {**nano, "version": f"test-{index}", "input_width": 640 if index % 3 else 960}
        for index in range(args.rows)
    ]
    with tempfile.TemporaryDirectory(prefix="artim-lance-") as directory:
        root = Path(directory)
        with ReadOnlyServer(root) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                print(json.dumps({
                    "versions": {"lance": lance.__version__, "sqlite": sqlite3.sqlite_version},
                    "yolox": benchmark(root / "yolox", [nano], tiny, server),
                    "synthetic": benchmark(root / "synthetic", initial, tiny, server),
                    "mixed_json_types": mixed_json(root / "mixed.lance"),
                }, indent=2))
            finally:
                server.shutdown()


if __name__ == "__main__":
    main()
