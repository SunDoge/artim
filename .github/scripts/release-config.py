"""Generate a release-plz config for shared tags that predate new crates."""

import re
import subprocess
import sys
import tomllib
from pathlib import Path


def git(*args):
    return subprocess.check_output(["git", *args], text=True)


def config():
    base = Path("release-plz.toml").read_text()
    tags = git("tag", "--merged", "HEAD", "--sort=-version:refname").splitlines()
    latest = next((t for t in tags if re.fullmatch(r"v\d+\.\d+\.\d+", t)), None)
    if not latest:
        return base

    # In git_only mode a shared tag is otherwise treated as a release of
    # every current member, including crates absent from that tag.
    previous = tomllib.loads(git("show", f"{latest}:Cargo.toml"))["workspace"]
    released = {
        tomllib.loads(git("show", f"{latest}:{path}/Cargo.toml"))["package"]["name"]
        for path in previous["members"]
    }
    current = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]
    for path in current["members"]:
        name = tomllib.loads((Path(path) / "Cargo.toml").read_text())["package"]["name"]
        if name not in released:
            # Internal crates inherit git_tag_enable = false. Only change
            # tag lookup until the next shared tag contains this package.
            base += f'\n[[package]]\nname = "{name}"\n'
            base += 'git_tag_name = "{{ package }}-v{{ version }}"\n'
    return base


if __name__ == "__main__":
    Path(sys.argv[1]).write_text(config())
