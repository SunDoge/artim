"""Opt-in Hugging Face pull and CPU inference test.

Build the default CLI with `cargo build --release -p artim-cli`.
Run with Python containing numpy, onnxruntime, safetensors, torch, and
transformers. Use --proxy to route Hugging Face requests through a proxy.
The test downloads about 92 MB and uses a temporary registry and install tree.
"""

import argparse
import json
import os
import re
import subprocess
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread

import numpy as np
import onnxruntime as ort
import torch
from onnxruntime.capi.onnxruntime_pybind11_state import Fail, RuntimeException
from transformers import AutoModel, AutoTokenizer

MANIFEST = """
[[models]]
source = "hf://onnx-community/all-MiniLM-L6-v2-ONNX@aff7a1dc4e8a1ea593e6ea21e95c22ef0a25966f"
object_id = "model:external-onnx-test"
format = "onnx"
files = [
  "onnx/model.onnx", "onnx/model.onnx_data", "config.json", "tokenizer.json",
  "tokenizer_config.json", "special_tokens_map.json", "vocab.txt",
]

[[models]]
source = "hf://bumblebee-testing/tiny-random-GPT2Model-sharded@4fca22a84867aacca5dcf7317144782ea1807e1a"
object_id = "model:sharded-safetensors-test"
format = "safetensors"
files = [
  "config.json", "model.safetensors.index.json", "model-00001-of-00003.safetensors",
  "model-00002-of-00003.safetensors", "model-00003-of-00003.safetensors",
]
"""


class RangeHandler(SimpleHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        requested_range = self.headers.get("Range")
        if requested_range is None:
            return super().do_GET()

        match = re.fullmatch(r"bytes=(\d+)-(\d+)", requested_range)
        if match is None:
            self.send_error(416)
            return
        start, end = map(int, match.groups())
        path = Path(self.translate_path(self.path))
        if not path.is_file():
            self.send_error(404)
            return
        size = path.stat().st_size
        if not 0 <= start <= end < size:
            self.send_error(416)
            return

        with path.open("rb") as file:
            file.seek(start)
            body = file.read(end - start + 1)
        self.send_response(206)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        self.wfile.write(body)


@contextmanager
def serve(directory):
    handler = partial(RangeHandler, directory=directory)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def without_file(path):
    parked = path.with_suffix(".omitted")
    path.rename(parked)
    try:
        yield
    finally:
        parked.rename(path)


def check_onnx(directory):
    graph = directory / "onnx/model.onnx"
    weights = directory / "onnx/model.onnx_data"
    options = ort.SessionOptions()
    options.intra_op_num_threads = 2
    options.log_severity_level = 4

    def open_model():
        return ort.InferenceSession(
            str(graph), options, providers=["CPUExecutionProvider"]
        )

    tokenizer = AutoTokenizer.from_pretrained(directory, local_files_only=True)
    tokens = tokenizer("Test the downloaded model bundle.", return_tensors="np")
    session = open_model()
    inputs = {input_.name: tokens[input_.name] for input_ in session.get_inputs()}
    (output, *_) = session.run(None, inputs)
    assert output.shape == (*tokens["input_ids"].shape, 384), output.shape
    assert np.isfinite(output).all()
    with without_file(weights):
        try:
            open_model()
        except (Fail, RuntimeException) as error:
            assert weights.name in str(error), error
        else:
            raise AssertionError("ONNX loaded without the external data file")
    print(
        f"ONNX Runtime CPU: {output.shape}, missing external weights rejected",
        flush=True,
    )


def check_safetensors(directory):
    index = json.loads((directory / "model.safetensors.index.json").read_text())
    shards = sorted(set(index["weight_map"].values()))
    assert len(shards) == 3 and all((directory / shard).is_file() for shard in shards)
    torch.set_num_threads(2)
    model, info = AutoModel.from_pretrained(
        directory, local_files_only=True, use_safetensors=True, output_loading_info=True
    )
    assert not info["missing_keys"] and not info["mismatched_keys"], info
    with torch.inference_mode():
        output = model(torch.tensor([[1, 2, 3]])).last_hidden_state
    assert tuple(output.shape) == (1, 3, model.config.hidden_size), output.shape
    assert torch.isfinite(output).all()
    with without_file(directory / shards[0]):
        try:
            AutoModel.from_pretrained(
                directory, local_files_only=True, use_safetensors=True
            )
        except OSError as error:
            assert shards[0] in str(error), error
        else:
            raise AssertionError(
                "Transformers loaded without a shard referenced by the index"
            )
    print(
        f"Transformers CPU: {tuple(output.shape)}, missing shard rejected", flush=True
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artim", type=Path, default=Path("target/release/artim"))
    parser.add_argument("--proxy")
    args = parser.parse_args()
    cli = args.artim.resolve()
    env = os.environ.copy()
    if args.proxy:
        env.update(HTTP_PROXY=args.proxy, HTTPS_PROXY=args.proxy)
    env["NO_PROXY"] = ",".join(
        filter(None, [env.get("NO_PROXY"), "127.0.0.1", "localhost"])
    )

    def run(*argv):
        subprocess.run([cli, *argv], check=True, env=env, timeout=180)

    with TemporaryDirectory(prefix="artim-hf-bundles-") as temp:
        root = Path(temp)
        registry, manifest = root / "registry", root / "artim.toml"
        manifest.write_text(MANIFEST, encoding="utf-8")
        run("--registry", registry, "init")
        proxy_flag = ["--proxy", args.proxy] if args.proxy else []
        run(
            "--registry",
            registry,
            "import",
            manifest,
            "--cache",
            root / "hf-cache",
            *proxy_flag,
        )
        run("--registry", registry, "publish")
        with serve(registry) as url:
            for kind, check in [
                ("onnx", check_onnx),
                ("safetensors", check_safetensors),
            ]:
                output = root / kind
                run(
                    "pull",
                    "--from",
                    url,
                    "--cache",
                    root / "reader-cache",
                    "--output",
                    output,
                    "--sql",
                    f"SELECT _refnix_id FROM models WHERE format = '{kind}'",
                )
                check(output)


if __name__ == "__main__":
    main()
