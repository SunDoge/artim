"""Smoke-test a native CLI build and package the binary with its license."""

import argparse
import json
import os
import subprocess
import tarfile
import tempfile
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

ROOT = Path(__file__).resolve().parents[2]


def smoke_test(binary, version):
    with tempfile.TemporaryDirectory(prefix="artim-release-") as temporary:
        workdir = Path(temporary)
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("ARTIM_")
        }

        def run(*args):
            return subprocess.check_output(
                [binary, *args], cwd=workdir, env=env, text=True
            )

        if run("--version").strip() != f"artim {version}":
            raise ValueError(f"{binary} does not report Artim {version}")
        if "name: artim" not in run("skills").splitlines():
            raise ValueError("the built-in agent skill is missing")

        registry = ["--registry", "registry", "local"]
        run(*registry, "init")
        (workdir / "example").write_bytes(b"artim")
        file_id = run(*registry, "add", "example").strip()
        remote = "file://" + str(workdir / "remote")
        snapshot = json.loads(run(*registry, "push", remote, "--json"))
        if snapshot["sequence"] != 1 or snapshot["changed_blobs"] != 1:
            raise ValueError("the CLI did not publish the initial file snapshot")
        run("--registry", "copy", "local", "pull", remote)
        run("--registry", "copy", "local", "get", file_id, "output")
        if (workdir / "output").read_bytes() != b"artim":
            raise ValueError("the CLI did not restore the published file")


def archive_cli(binary, version, target, destination):
    destination.mkdir(parents=True, exist_ok=True)
    license_file = ROOT / "LICENSE"
    name = f"artim-v{version}-{target}"
    if binary.suffix == ".exe":
        archive = destination / f"{name}.zip"
        with ZipFile(archive, mode="w", compression=ZIP_DEFLATED) as package:
            package.write(binary, arcname=binary.name)
            package.write(license_file, arcname=license_file.name)
    else:
        archive = destination / f"{name}.tar.gz"
        with tarfile.open(archive, mode="w:gz") as package:
            package.add(binary, arcname=binary.name)
            package.add(license_file, arcname=license_file.name)
    return archive


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", help="Rust target triple")
    parser.add_argument("version", help="Artim version from the workspace manifest")
    args = parser.parse_args()
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    executable = "artim.exe" if "-windows-" in args.target else "artim"
    binary = target_dir / args.target / "release" / executable
    smoke_test(binary, args.version)
    print(archive_cli(binary, args.version, args.target, ROOT / "dist"))


if __name__ == "__main__":
    main()
