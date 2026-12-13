"""Opt-in HF import and local publication only. Run with the path to an Artim CLI."""

import csv
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import tomllib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

ROOT = Path(__file__).resolve().parents[2]
CLI = Path(sys.argv[1]).resolve()
ANIMA = "circlestone-labs/Anima@1bb9a04f43992ebb2ad28bcdb79bf14fc6ddf101"
GGUF = "Qwen/Qwen3-8B-GGUF@7c41481f57cb95916b40956ab2f0b139b296d974"
QWEN = "Qwen/Qwen3-32B@9216db5781bf21249d130ec9da846c4624c16137"


def cases():
    for quant in ("Q4_K_M", "Q8_0"):
        yield (
            "gguf",
            quant,
            {
                "source": f"hf://{GGUF}",
                "object_id": f"model:qwen3-8b@{quant}",
                "format": "gguf",
                "precision": quant,
                "files": [f"Qwen3-8B-{quant}.gguf"],
            },
        )
    for version in ("1.0", "1.1", "1.2"):
        yield (
            "anima",
            version,
            {
                "source": f"hf://{ANIMA}",
                "name": "Anima-Turbo",
                "version": version,
                "framework": "comfyui",
                "precision": "bf16",
                "strip_prefix": "split_files",
                "files": [
                    f"split_files/diffusion_models/anima-turbo-v{version}.safetensors",
                    "split_files/text_encoders/qwen_3_06b_base.safetensors",
                    "split_files/vae/qwen_image_vae.safetensors",
                ],
            },
        )
    with (ROOT / "examples/all-minilm-l6-v2/artim.toml").open("rb") as stream:
        for item in tomllib.load(stream)["models"]:
            yield "minilm", item["format"] + "-" + item["precision"], item
    yield (
        "qwen32",
        "bf16",
        {
            "source": f"hf://{QWEN}",
            "object_id": "model:qwen3-32b@bf16",
            "format": "safetensors",
            "precision": "bf16",
            "framework": "transformers",
            "files": [f"model-{i:05}-of-00017.safetensors" for i in range(1, 18)]
            + [
                "config.json",
                "generation_config.json",
                "model.safetensors.index.json",
                "merges.txt",
                "tokenizer.json",
                "tokenizer_config.json",
                "vocab.json",
            ],
        },
    )

    yield (
        "deepseek-v3",
        "shards-only",
        {
            "source": "hf://deepseek-ai/DeepSeek-V3@e815299b0bcbac849fa540c768ef21845365c9eb",
            "object_id": "model:deepseek-v3@shards",
            "format": "safetensors",
            "files": [f"model-{i:05}-of-000163.safetensors" for i in range(1, 164)],
        },
    )


def verify_listing(repo, expected_ids):
    """Measure a fresh CLI process against the published files, excluding headers."""
    requests = []

    class Handler(SimpleHTTPRequestHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(repo), **kwargs)

        def log_message(self, *_args):
            pass

        def do_GET(self):
            requests.append(self.path)
            super().do_GET()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            env = dict(
                os.environ,
                NO_PROXY="127.0.0.1",
                no_proxy="127.0.0.1",
                TMPDIR=str(repo.parent),
            )
            url = f"http://127.0.0.1:{server.server_port}"
            listing = subprocess.check_output(
                [CLI, "--registry", url, "list", "--json"], cwd=repo.parent, env=env
            )
            records = json.loads(listing)["records"]
            assert sorted(r["id"] for r in records) == sorted(expected_ids)
            cold = requests.copy()
            requests.clear()
            warm = subprocess.check_output(
                [CLI, "--registry", url, "list", "--json"], cwd=repo.parent, env=env
            )
            assert json.loads(warm) == json.loads(listing)
            assert requests == ["/HEAD"]
            requests[:] = cold
        finally:
            server.shutdown()
            thread.join()
    assert requests[0] == "/HEAD" and requests[1].startswith("/snapshots/")
    assert len(requests) == 3 and all(
        key.startswith("/catalogs/models/") for key in requests[2:]
    )
    return len(requests), sum(
        (repo / path.lstrip("/")).stat().st_size for path in requests
    )


def measure(root):
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "repo",
            "variant",
            "files",
            "shared",
            "artifact_bytes",
            "file_bytes",
            "zstd_bytes",
            "snapshot_bytes",
            "head_bytes",
            "list_gets",
            "list_bytes",
        ]
    )
    known = {}
    ids = {}
    file_count = {}
    for name, label, item in cases():
        if sys.argv[2:] and name not in sys.argv[2:]:
            continue
        repo = root / name

        def run(*args, repo=repo):
            return subprocess.check_output([CLI, "--registry", repo, *args], cwd=root)

        if not repo.exists():
            subprocess.run(
                [CLI, "init", repo], cwd=root, check=True, stdout=subprocess.DEVNULL
            )
            known[name] = set()
            ids[name] = []
            file_count[name] = 0
        before = set(repo.rglob("*.jsonl*"))
        manifest = root / "experiment.toml"
        manifest.write_text(
            "schema = 1\n[[artifacts]]\n"
            + "".join(f"{key} = {json.dumps(value)}\n" for key, value in item.items())
        )
        run("import", manifest)
        db = sqlite3.connect(repo / "staging/writer.sqlite")
        record = json.loads(db.execute("select record from pending").fetchone()[0])[
            "record"
        ]
        db.close()
        ids[name].append(record["id"])
        file_count[name] += len(item["files"])
        digests = {f["blob"]["digests"][0] for f in record["artifact"]["files"]}
        shared = len(digests & known[name])
        known[name].update(digests)
        run("publish")
        head = (repo / "HEAD").read_bytes()
        snapshot = json.loads(head)["snapshot"]
        delta = set(repo.rglob("*.jsonl*")) - before
        assert len(delta) == 2
        sizes = {}
        packed = 0
        for path in delta:
            if path.suffix == ".zst":
                raw = subprocess.check_output(["zstd", "-dcq", path])
                packed += path.stat().st_size
            else:
                raw = path.read_bytes()
                packed += len(
                    subprocess.check_output(["zstd", "-3q", "--no-check", "-c", path])
                )
            sizes[path.parent.parent.name] = len(raw)
        count = json.loads(run("sql", "SELECT count(*) FROM artifact_files"))["rows"][
            0
        ][0]
        assert count == file_count[name]
        assert not list((repo / "blobs").rglob("*"))
        writer.writerow(
            [
                name,
                label,
                len(item["files"]),
                shared,
                sizes["models"],
                sizes["model-files"],
                packed,
                snapshot["size"],
                len(head),
                *verify_listing(repo, ids[name]),
            ]
        )
        sys.stdout.flush()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        measure(Path(work))
