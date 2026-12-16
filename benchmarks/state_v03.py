"""Pipeline state on disk: v0.2 pickle file vs v0.3 Parquet directory.

1,000,000-row export, vectorized pipeline after one run. Times save and load
(median of 3) and total size on disk. Writes results/v0.3/state.json.
"""
from __future__ import annotations

import json
import shutil
import statistics
import sys
import tempfile
import time
import warnings
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave import Pipeline, Stage  # noqa: E402
from examples.logistics import clean, cost_share, make_shipments, route_stats  # noqa: E402

STAGES = [Stage("clean", clean), Stage("route_stats", route_stats), Stage("cost_share", cost_share)]


def size(p: Path) -> int:
    return p.stat().st_size if p.is_file() else sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def main():
    tmp = Path(tempfile.mkdtemp())
    f = tmp / "e.csv"
    make_shipments(1_000_000, n_routes=2000, seed=7).to_csv(f, index=False)
    p = Pipeline(STAGES)
    p.run_file(f)
    res = {}
    for name, path in (("pickle file (v0.2)", tmp / "s.pkl"), ("parquet directory (v0.3)", tmp / "sdir")):
        saves, loads = [], []
        for _ in range(3):
            if path.exists():
                shutil.rmtree(path) if path.is_dir() else path.unlink()
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                t = time.perf_counter(); p.save(path); saves.append(time.perf_counter() - t)
                q = Pipeline(STAGES)
                t = time.perf_counter(); ok = q.load(path, allow_pickle=True) if path.is_dir() else q.load(path)
                loads.append(time.perf_counter() - t)
            assert ok
        res[name] = {"save_s": statistics.median(saves), "load_s": statistics.median(loads),
                     "mb": size(path) / 1e6, "keeps_chunk_index": q.chunks is not None}
        print(name, res[name])
    out = Path(__file__).resolve().parents[1] / "results" / "v0.3" / "state.json"
    out.write_text(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
