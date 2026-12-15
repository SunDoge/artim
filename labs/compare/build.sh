#!/usr/bin/env bash
set -eu
cd "$(dirname "$0")"
export CXX=clang++ CXXFLAGS=-O2
mkdir -p target/bin
for engine in "$@" ; do
    features="$engine"
    if [[ "$engine" == native ]]; then features=""; fi
    /usr/bin/time -f "$engine %e seconds" cargo build -j14 --locked --release --features "$features"
    cp "${CARGO_TARGET_DIR:-target}/release/artim-compare" "target/bin/$engine"
    stat --printf='%n %s bytes\n' "target/bin/$engine"
done
