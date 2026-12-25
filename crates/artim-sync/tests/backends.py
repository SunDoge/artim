"""Offline CLI round trips. Only local HTTP listeners and synthetic credentials."""

import base64
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

CLI = Path(sys.argv[1]).resolve()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, data=b"", status=200):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.server.requests.append((self.command, self.path))
        self.send_response(status)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("ETag", self.etag(data))
        self.send_header("Last-Modified", "Mon, 01 Jan 2024 00:00:00 GMT")
        self.send_header("X-Repo-Commit", self.server.rev)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    @staticmethod
    def etag(data):
        return '"' + hashlib.sha256(data).hexdigest() + '"'

    def body(self):
        return self.rfile.read(int(self.headers.get("Content-Length", 0)))

    def do_GET(self):
        server = self.server
        url = urlsplit(self.path)
        path = unquote(url.path)
        if path.startswith("/api/models/"):
            return self.reply(
                {
                    "id": "unit/files",
                    "sha": server.rev,
                    "siblings": [{"rfilename": k} for k in server.files],
                }
            )
        if path.endswith("/commits"):
            return self.reply({"Commit": [{"Id": server.rev}]})
        if path.endswith("/repo/files"):
            return self.reply({"Files": [{"Path": k} for k in server.files]})
        if path.endswith("/repo"):
            q = parse_qs(url.query)
            assert q["Revision"] == [server.rev]
            key = q["FilePath"][0]
        elif "/resolve/" in path:
            rev, key = path.split("/resolve/")[1].split("/", 1)
            assert rev == server.rev
        else:
            key = path
        if key not in server.files:
            return self.reply(b"<Error><Code>NoSuchKey</Code></Error>", 404)
        if "/blobs/" in key and self.command == "GET":
            server.reads += 1
        return self.reply(server.files[key])

    do_HEAD = do_GET

    def do_PUT(self):
        key = unquote(urlsplit(self.path).path)
        data = self.body()
        query = parse_qs(urlsplit(self.path).query)
        if "partNumber" in query:
            server = self.server
            assert query["uploadId"] == ["upload-1"]
            number = int(query["partNumber"][0])
            server.sent.append(number)
            if number == 3 and not server.interrupted.is_set():
                server.interrupted.set()
                server.restart.wait(30)
                return
            server.parts[number] = data
            return self.reply()
        if key.startswith("/upload/"):
            oid = key.split("/")[-1]
            assert hashlib.sha256(data).hexdigest() == oid
            self.server.lfs[oid] = data
        else:
            files = self.server.files
            if key in files and self.headers.get("If-None-Match") == "*":
                return self.reply(b"", 412)
            if "If-Match" in self.headers and self.headers["If-Match"] != self.etag(
                files[key]
            ):
                return self.reply(b"", 412)
            if key.endswith("/HEAD"):
                assert "If-None-Match" in self.headers or "If-Match" in self.headers
            if "/blobs/" in key:
                self.server.writes += 1
            files[key] = data
        return self.reply()

    def do_POST(self):
        server = self.server
        data = self.body()
        url = urlsplit(self.path)
        if "uploads" in url.query:
            server.started += 1
            return self.reply(
                b"<InitiateMultipartUploadResult><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>"
            )
        if "uploadId" in url.query:
            assert data.count(b"<PartNumber>") == 3
            server.files[unquote(url.path)] = b"".join(
                server.parts[i] for i in range(1, 4)
            )
            server.writes += 1
            return self.reply(
                b'<CompleteMultipartUploadResult><ETag>"done"</ETag></CompleteMultipartUploadResult>'
            )
        if "/preupload/" in self.path:
            return self.reply(
                {
                    "files": [
                        {"path": f["path"], "uploadMode": "regular"}
                        for f in json.loads(data)["files"]
                    ]
                }
            )
        if self.path.endswith("/objects/batch"):
            objects = json.loads(data)["objects"]
            server.batches.append(len(objects))
            for obj in objects:
                obj["actions"] = {
                    "upload": {"href": server.url + "/upload/" + obj["oid"]}
                }
            return self.reply({"objects": objects})
        if "/commit/" not in self.path:
            return self.reply(b"", 404)
        if self.path.startswith("/api/models/"):
            header, *actions = [json.loads(line)["value"] for line in data.splitlines()]
            assert header["parentCommit"] == server.rev
            assert len(actions) <= 64
        else:
            actions = json.loads(data)["actions"]
        for action in actions:
            key = action["path"]
            if "/blobs/" in key:
                server.writes += 1
            if key.endswith("/HEAD"):
                assert len(actions) == 1
            if action.get("type") == "lfs":
                server.files[key] = server.lfs[action["sha256"]]
            else:
                server.files[key] = base64.b64decode(action["content"])
        server.rev = f"{int(server.rev, 16) + 1:040x}"
        return self.reply({"commitOid": server.rev, "commit_id": server.rev})


def test_remote(remote, server, root):
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(root),
        "HF_ENDPOINT": server.url,
        "ARTIM_MS_ENDPOINT": server.url,
        "HF_TOKEN": "test",
        "MODELSCOPE_API_TOKEN": "test",
        "AWS_ENDPOINT_URL": server.url,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "NO_PROXY": "127.0.0.1",
    }

    def run(repo, *args, data=None):
        return (
            subprocess.check_output(
                [CLI, "--registry", root / repo, *args],
                input=data,
                env=env,
                cwd=root,
                timeout=20,
            )
            .decode()
            .strip()
        )

    run("a", "init")
    id1 = run("a", "add", "-", data=b"original")
    id2 = run("a", "add", "-", data=b"original")

    def push():
        return json.loads(run("a", "push", remote, "--json"))

    first = push()
    assert server.writes == 1
    server.requests.clear()
    assert push()["snapshot_id"] == first["snapshot_id"]
    if remote.startswith("s3://"):
        assert len(server.requests) == 1 and server.requests[0][1].endswith("/HEAD")
    assert len(server.requests) == 1
    print(remote, "no-op requests", len(server.requests))
    if not remote.startswith("s3://"):
        # An unrelated commit invalidates the fast path but leaves HEAD intact.
        server.rev = f"{int(server.rev, 16) + 1:040x}"
        server.requests.clear()
        assert push()["snapshot_id"] == first["snapshot_id"]
        assert len(server.requests) > 1
    run("a", "update", id1, "--metadata", '{"step":20}')
    assert push()["changed_blobs"] == 0
    assert server.writes == 1
    run("a", "update", id1, "--file", "-", data=b"replacement")
    assert push()["changed_blobs"] == 1
    assert server.writes == 2
    server.reads = 0
    run("b", "pull", remote, "--metadata-only")
    assert server.reads == 0
    run("b", "pull", remote, "--id", id1)
    assert server.reads == 1
    run("b", "get", id1, root / "copy")
    assert (root / "copy").read_bytes() == b"replacement"
    run("b", "pull", remote)
    run("b", "pull", remote)
    assert server.reads == 2
    assert run("a", "list", "--json") == run("b", "list", "--json")
    group = run("a", "bundle", f"part={id1}", f"part={id2}")
    assert push()["changed_blobs"] == 0
    report = json.loads(run("c", "pull", remote, "--id", group, "--json"))
    assert report["changed_blobs"] == 2 and report["artifacts"] == 1
    assert run("c", "artifacts", "--json") == run("a", "artifacts", "--json")
    run("a", "remove", group)
    run("a", "remove", id1)
    assert push()["changed_blobs"] == 0
    run("b", "pull", remote)
    assert run("a", "list", "--json") == run("b", "list", "--json")
    assert server.writes == 2
    if remote.startswith("hf://"):
        for i in range(70):
            run("a", "add", "-", data=str(i).encode())
        batch = push()
        assert batch["changed_blobs"] == 70
        assert push()["snapshot_id"] == batch["snapshot_id"]
        assert server.writes == 72
    if remote.startswith("ms://"):
        for i in range(8):
            run("a", "add", "-", data=str(i).encode())
        assert push()["changed_blobs"] == 8
        assert server.batches == [1, 1, 8]
        assert server.writes == 10
    if remote.startswith("s3://"):
        server.sent = []
        server.parts = {}
        server.started = 0
        server.interrupted = threading.Event()
        server.restart = threading.Event()
        source = root / "large"
        with source.open("wb") as output:
            output.truncate(32 * 1024 * 1024 + 31)
        run("a", "add", source)
        old = next(
            value for key, value in server.files.items() if key.endswith("/HEAD")
        )
        with subprocess.Popen(
            [CLI, "--registry", root / "a", "push", remote], env=env, cwd=root
        ) as proc:
            try:
                assert server.interrupted.wait(30)
            finally:
                proc.kill()
                proc.wait()
                server.restart.set()
        assert (
            next(value for key, value in server.files.items() if key.endswith("/HEAD"))
            == old
        )
        checkpoint = next((root / "a" / ".artim-sync").glob("*/s3/parts/*.json"))
        acknowledged = json.loads(checkpoint.read_text())["parts"]
        assert acknowledged
        assert push()["changed_blobs"] == 1
        assert server.started == 1 and server.writes == 3
        assert all(server.sent.count(int(i) + 1) == 1 for i in acknowledged)
        assert not checkpoint.exists()
        assert not list((root / "a" / ".artim-sync").glob("*/exports/*"))
        print("S3 resumed", server.sent)
    print(remote, "OK", server.writes, "blob writes")


for target in ["hf://unit/files", "ms://unit/files", "s3://unit/files"]:
    with (
        tempfile.TemporaryDirectory() as tmp,
        ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server,
    ):
        server.url = f"http://127.0.0.1:{server.server_port}"
        server.rev = "1" * 40
        server.files = {}
        server.lfs = {}
        server.batches = []
        server.requests = []
        server.reads = server.writes = 0
        thread = threading.Thread(target=server.serve_forever, args=(0.02,))
        thread.start()
        try:
            test_remote(target, server, Path(tmp))
        finally:
            server.shutdown()
            thread.join()
