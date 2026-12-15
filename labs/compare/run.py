"""Linux process benchmark. Use fresh disposable working directories only."""

import csv
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter_ns

BIN = Path(__file__).resolve().parent / "target/bin"
ENGINES = ("native", "glue", "scan", "sqlite", "direct", "persist")


def run(root, engine, phase, n):
    binary = BIN / {"scan": "sqlite", "direct": "duck", "persist": "duck"}.get(
        engine, engine
    )
    start = perf_counter_ns()
    output = subprocess.check_output([binary, engine, phase, str(n)], cwd=root)
    elapsed = (perf_counter_ns() - start) / 1e6
    timings, *extra = output.splitlines()
    rss, setup, first, *repeats = map(float, timings.split())
    nested = median(map(float, extra[0].split())) if extra else None
    return elapsed, rss / 1024, setup, first, repeats, nested


def bench(root, n, engine):
    init, rss, setup, first, _, _ = run(root, engine, "init", n)
    warm = median(run(root, engine, "warm", n)[0] for _ in range(5))
    repeated, nested = run(root, engine, "repeat", n)[4:]
    append, _, delta_setup, delta_query, _, _ = run(root, engine, "append", n)
    if engine not in ("native", "glue"):
        run(root, engine, "verify", n)
    cache = {
        "scan": "scan.sqlite",
        "sqlite": "cache.sqlite",
        "persist": "cache.duckdb",
    }.get(engine)
    size = (root / cache).stat().st_size if cache else 0
    values = [
        init,
        setup,
        first,
        warm,
        median(repeated),
        delta_setup,
        delta_query,
        append,
        rss,
        size / 1024,
    ]
    return [
        n,
        engine,
        *[round(v, 4) for v in values],
        round(nested, 4) if nested is not None else "",
    ]


if __name__ == "__main__":
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "rows",
            "engine",
            "init_ms",
            "setup_ms",
            "first_ms",
            "reopen_ms",
            "repeat_ms",
            "delta_setup_ms",
            "delta_query_ms",
            "append_ms",
            "init_rss_mib",
            "db_kib",
            "nested_ms",
        ]
    )
    for n in (100, 1000, 10000, 100000):
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(
                [BIN / "native", "fixture", "init", str(n)], cwd=tmp, check=True
            )
            for engine in sys.argv[1:] or ENGINES:
                writer.writerow(bench(Path(tmp), n, engine))
                sys.stdout.flush()
