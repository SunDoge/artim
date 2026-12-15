#!/usr/bin/env bash
# Keep the comparison pinned to the pre-SQLite reader and format 2 writer.
set -euo pipefail
cd "$(dirname "$0")"
if [[ ! -d .baseline ]]; then
    root=$(git rev-parse --show-toplevel)
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    git -C "$root" archive 46a134330e8cfa636b74fdc16f5a7ae6cf2008fc Cargo.toml Cargo.lock crates | tar -x -C "$tmp"
    mv "$tmp" .baseline
fi
