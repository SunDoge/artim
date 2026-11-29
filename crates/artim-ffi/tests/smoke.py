"""Exercise the shared library over its C ABI. See the Artim README."""

import ctypes
import hashlib
import json
import shutil
import subprocess
import sys
import tempfile
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread, get_ident


class Result(ctypes.Structure):
    _fields_ = [("code", ctypes.c_int32), ("json", ctypes.c_void_p)]


Text = ctypes.c_char_p
Handle = ctypes.c_void_p
OutHandle = ctypes.POINTER(Handle)
Progress = ctypes.CFUNCTYPE(None, Text, ctypes.c_void_p)


def encode(value):
    return json.dumps(value).encode()


def load(path):
    lib = ctypes.CDLL(str(path.resolve()))
    lib.artim_string_free.argtypes = [ctypes.c_void_p]
    lib.artim_string_free.restype = None
    for func in (lib.artim_abi_version, lib.artim_abi_features):
        func.argtypes = []
        func.restype = ctypes.c_uint32

    signatures = {
        "reader_open": [Text, Text, Progress, ctypes.c_void_p, OutHandle],
        "reader_close": [Handle],
        "reader_models": [Handle, Text],
        "reader_groups": [Handle],
        "reader_plan": [Handle, Text],
        "reader_pull_model": [Handle, Text, Text],
        "reader_pull_group": [Handle, Text, Text],
        "writer_open": [Text, OutHandle],
        "writer_close": [Handle],
        "writer_store_blob": [Handle, Text],
        "writer_stage_model": [Handle, Text],
        "writer_stage_group": [Handle, Text, Text],
        "writer_publish": [Handle],
        "writer_publish_to": [Handle, Text, Text],
    }
    if lib.artim_abi_features() & 2:
        signatures["reader_sql"] = [Handle, Text]
    for name, args in signatures.items():
        fn = getattr(lib, f"artim_{name}")
        fn.argtypes = args
        fn.restype = Result
    return lib


def call(lib, name, *args, status=0):
    result = getattr(lib, f"artim_{name}")(*args)
    try:
        value = json.loads(ctypes.string_at(result.json))
        assert result.code == status, (name, result.code, value)
        return value
    finally:
        lib.artim_string_free(result.json)


class Server(ThreadingHTTPServer):
    def __init__(self, directory):
        super().__init__(("127.0.0.1", 0), partial(Handler, directory=directory))
        self.requested = []


class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        requested_range = self.headers.get("Range")
        self.server.requested.append((self.path, requested_range))
        if requested_range is None:
            super().do_GET()
            return
        data = Path(self.translate_path(self.path)).read_bytes()
        assert requested_range.startswith("bytes=")
        start, end = requested_range.removeprefix("bytes=").split("-")
        start = int(start)
        end = int(end) if end else len(data) - 1
        self.send_response(206)
        self.send_header("Content-Length", str(end - start + 1))
        self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
        self.end_headers()
        self.wfile.write(data[start : end + 1])

    def log_message(self, *_):
        pass


def stage(lib, writer, identifier, version, name, blob):
    assert call(
        lib,
        "writer_stage_model",
        writer,
        encode(
            {
                "id": identifier,
                "model": {
                    "name": "demo",
                    "version": version,
                    "custom_field": 42,
                    "files": [{"path": name, "blob": blob}],
                },
            }
        ),
    )


def check_git(lib, writer, snapshot, root):
    if not shutil.which("git") or not shutil.which("git-lfs"):
        print("Skipped local Git/LFS ABI test. Install git and git-lfs to enable it.")
        return
    remote = root / "remote.git"
    subprocess.run(["git", "init", "--bare", "--quiet", str(remote)], check=True)
    target = encode(
        {
            "backend": "git_lfs",
            "remote": remote.as_uri(),
            "checkout": str(root / "checkout"),
        }
    )
    assert (
        "no longer current"
        in call(lib, "writer_publish_to", writer, b"stale-snapshot", target, status=2)[
            "message"
        ]
    )
    receipt = call(lib, "writer_publish_to", writer, snapshot.encode(), target)
    revision = subprocess.check_output(
        ["git", "-C", str(remote), "rev-parse", "refs/heads/main"], text=True
    ).strip()
    assert receipt["revision"] == revision
    assert receipt["snapshot_id"] == snapshot
    assert receipt["backend"] == "git_lfs"


def exercise(lib, root):
    writer = Handle()
    reader = Handle()
    registry = root / "registry"
    source = root / "model.bin"
    data = b"small, repeatable artifact for ABI testing" * 1000
    source.write_bytes(data)
    call(lib, "writer_open", str(registry).encode(), ctypes.byref(writer))
    try:
        assert call(lib, "writer_stage_model", writer, b"{", status=1)["message"]
        blob = call(lib, "writer_store_blob", writer, str(source).encode())
        assert blob["size"] == len(data)
        stage(lib, writer, "model:q4", "1.0", "model.bin", blob)
        call(
            lib,
            "writer_stage_group",
            writer,
            b"group:q4",
            encode(
                {
                    "mode": "text",
                    "runtime": {"name": "demo"},
                    "members": [
                        {
                            "name": "llm",
                            "model_id": "model:q4",
                            "entrypoint": "model.bin",
                        }
                    ],
                }
            ),
        )
        first = call(lib, "writer_publish", writer)
        assert call(lib, "writer_publish", writer) == first
        (registry / "tokenizer.json").write_bytes(b"{}")
        stage(
            lib,
            writer,
            "model:new",
            "2.0",
            "tokenizer.json",
            {
                "size": 2,
                "digests": ["sha256:" + hashlib.sha256(b"{}").hexdigest()],
                "uris": ["tokenizer.json"],
            },
        )
        second = call(lib, "writer_publish", writer)
        assert second["sequence"] == first["sequence"] + 1
        check_git(lib, writer, second["snapshot_id"], root)
        if not lib.artim_abi_features() & 4:
            call(
                lib,
                "writer_publish_to",
                writer,
                b"id",
                b'{"backend":"huggingface"}',
                status=3,
            )
    finally:
        call(lib, "writer_close", writer)

    events = []
    callback_checks = []

    @Progress
    def progress(event, context):
        events.append(json.loads(event))
        if not callback_checks:
            callback_checks.append((get_ident(), context))
            callback_checks.append(call(lib, "reader_groups", reader, status=2))

    with Server(registry) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}".encode()
            call(
                lib,
                "reader_open",
                b"\xff",
                None,
                Progress(),
                None,
                ctypes.byref(reader),
                status=1,
            )
            assert not reader
            opened = call(
                lib,
                "reader_open",
                url,
                encode(
                    {
                        "cache_dir": str(root / "cache"),
                        "snapshot_id": first["snapshot_id"],
                    }
                ),
                progress,
                ctypes.c_void_p(42),
                ctypes.byref(reader),
            )
            assert opened["snapshot_id"] == first["snapshot_id"]
            records = call(lib, "reader_models", reader, b'{"min_version":"1.0"}')
            assert len(records) == 1 and records[0]["model"]["custom_field"] == 42
            assert not call(lib, "reader_models", reader, b'{"version":"2.0"}')
            call(
                lib,
                "reader_models",
                reader,
                b'{"version":"1","min_version":"2"}',
                status=1,
            )
            if lib.artim_abi_features() & 2:
                rows = call(
                    lib, "reader_sql", reader, b"SELECT custom_field FROM models"
                )
                assert rows == {"columns": ["custom_field"], "rows": [[42]]}, rows
            groups = call(lib, "reader_groups", reader)
            assert len(groups) == 1 and groups[0]["group_id"] == "group:q4"
            plan = call(lib, "reader_plan", reader, b"group:q4")
            assert plan["components"][0]["entrypoint"] == "llm/model.bin"
            assert plan["total_bytes"] == len(data)
            assert not any(path.startswith("/blobs/") for path, _ in server.requested)

            destination = root / "installed"
            (destination / "llm").mkdir(parents=True)
            (destination / "llm/model.bin.refnix-part").write_bytes(data[:21])
            call(
                lib, "reader_pull_group", reader, b"group:q4", str(destination).encode()
            )
            assert (destination / "llm/model.bin").read_bytes() == data
            assert events[0]["event"] == "model_started"
            assert events[-1]["event"] == "model_completed"
            assert any(
                event["event"] == "resuming" and event["offset"] == 21
                for event in events
            )
            assert any(
                request_range == "bytes=21-" for _, request_range in server.requested
            )
            assert callback_checks[0] == (get_ident(), 42)
            assert "callback" in callback_checks[1]["message"]
            before = len(server.requested)
            call(
                lib,
                "reader_pull_model",
                reader,
                b"model:q4",
                str(root / "cached").encode(),
            )
            assert len(server.requested) == before
            call(lib, "reader_close", reader)
            reader = Handle()
            latest = call(
                lib, "reader_open", url, None, Progress(), None, ctypes.byref(reader)
            )
            assert latest["snapshot_id"] == second["snapshot_id"]
            external = root / "external"
            call(lib, "reader_pull_model", reader, b"model:new", str(external).encode())
            assert (external / "tokenizer.json").read_bytes() == b"{}"
        finally:
            if reader:
                call(lib, "reader_close", reader)
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    library = load(Path(sys.argv[1]))
    assert library.artim_abi_version() == 1
    with tempfile.TemporaryDirectory(prefix="artim-ffi-") as directory:
        exercise(library, Path(directory))
    print("Artim FFI smoke test passed")
