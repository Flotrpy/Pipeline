"""Wall-clock: Cleave incremental refresh vs full recompute.

Two pipelines over the same synthetic logistics export:
  vectorized  clean -> route_stats -> cost_share         (cheap pandas ops)
  per-row     clean_heavy -> route_stats -> cost_share   (adds per-row Python address cleanup)
Each refresh changes a fraction of rows (1/3 updates, 1/3 deletes, 1/3 inserts),
spread over all routes ("random") or confined to 20 of 2000 routes ("localized").
Every Cleave output is compared with a full recompute (bag equality).
"""
from __future__ import annotations

import json
import os
import platform
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave import Pipeline, Stage, Table, bag_equal, full_run  # noqa: E402
from cleave.bag import HASH_BACKEND  # noqa: E402
from examples.logistics import clean, clean_heavy, cost_share, make_shipments, mutate, route_stats  # noqa: E402

N = int(os.environ.get("CLEAVE_BENCH_ROWS", 1_000_000))
REPS = int(os.environ.get("CLEAVE_BENCH_REPS", 3))
FRACS = [0.0001, 0.001, 0.01, 0.1]
PIPES = {
    "vectorized": [Stage("clean", clean), Stage("route_stats", route_stats), Stage("cost_share", cost_share)],
    "per-row": [Stage("clean", clean_heavy), Stage("route_stats", route_stats), Stage("cost_share", cost_share)],
}


def _ver(mod: str) -> str:
    try:
        return __import__(mod).__version__
    except ImportError:
        return "not installed"


def cpu_name() -> str:
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor()


def main():
    base = make_shipments(N, n_routes=2000, seed=7)
    rows, first = [], []
    seed = 100
    for pname, stages in PIPES.items():
        p = Pipeline(stages)
        t0 = time.perf_counter(); full_run(stages, base); t_full0 = time.perf_counter() - t0
        rep = p.run(base)
        first.append({"pipeline": pname, "full_s": t_full0, "cleave_first_run_s": rep.seconds,
                      "certificates": [c.describe() for c in p.certs]})
        print(pname, "first run", round(t_full0, 3), round(rep.seconds, 3), [c.describe() for c in p.certs])
        cur = base
        for spread in ("random", "localized"):
            routes = [f"R{i}" for i in range(20)] if spread == "localized" else None
            for frac in FRACS:
                for r in range(REPS):
                    seed += 1
                    cur = mutate(cur, frac, seed=seed, routes=routes)
                    rep = p.run(cur)
                    t0 = time.perf_counter(); ref = full_run(stages, cur); t_full = time.perf_counter() - t0
                    ok = bag_equal(Table.of(ref), Table.of(p.output))
                    rows.append({
                        "pipeline": pname, "spread": spread, "frac": frac, "rep": r,
                        "source_delta": rep.source_delta, "cleave_s": rep.seconds, "full_s": t_full,
                        "equal": ok,
                        "stages": [{"name": s.name, "mode": s.mode, "recomputed": s.rows_recomputed,
                                    "delta_out": s.delta_out, "seconds": s.seconds} for s in rep.stages],
                    })
                    print(f"{pname:10} {spread:9} {frac:<7} rep{r} delta={rep.source_delta:<7} "
                          f"cleave={rep.seconds:.3f}s full={t_full:.3f}s equal={ok}")
    meta = {"rows": N, "routes": 2000, "reps": REPS, "python": sys.version.split()[0],
            "pandas": pd.__version__, "numpy": np.__version__, "hash_backend": HASH_BACKEND,
            "pyarrow": _ver("pyarrow"), "cpu": cpu_name(),
            "cpus": os.cpu_count(), "platform": platform.platform()}
    out = Path(__file__).resolve().parents[1] / "results" / "runtime.json"
    out.write_text(json.dumps({"meta": meta, "first_run": first, "rows": rows}, indent=1))
    print(json.dumps(meta))


if __name__ == "__main__":
    main()
