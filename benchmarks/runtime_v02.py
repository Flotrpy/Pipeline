"""v0.2 refresh benchmark: Cleave v0.1 behaviour vs v0.2 vs full recompute.

Usage: python benchmarks/runtime_v02.py <vectorized|per-row|aggregate>
Writes results/v0.2/runtime_<pipeline>.json.

  v0.1  probe without merge search, no cost model, no delta probing
  v0.2-nodp  merge search and learned cost model, no delta probing
  v0.2  merge search, learned cost model, delta probing on every refresh
Both Cleave pipelines see exactly the same sequence of exports. Each output
is compared with a full recompute: exactly (bag equality) and after rounding
floats to 6 decimals ("close"), since merged sums can differ in the last bits;
and stage by stage ("stagewise": each stored output vs its transform applied to
its own stored input).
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
from cleave.pipeline import _close  # noqa: E402
from examples.logistics import (clean, clean_heavy, cost_share, make_shipments, mutate,  # noqa: E402
                                route_stats, route_totals)

N = int(os.environ.get("CLEAVE_BENCH_ROWS", 1_000_000))
REPS = int(os.environ.get("CLEAVE_BENCH_REPS", 3))
FRACS = [0.0001, 0.001, 0.01, 0.1]
PIPES = {
    "vectorized": [Stage("clean", clean), Stage("route_stats", route_stats), Stage("cost_share", cost_share)],
    "per-row": [Stage("clean", clean_heavy), Stage("route_stats", route_stats), Stage("cost_share", cost_share)],
    "aggregate": [Stage("clean", clean_heavy), Stage("route_totals", route_totals), Stage("cost_share", cost_share)],
}
VARIANTS = {
    "v0.1": dict(cost_model=False, delta_probe=0.0, probe_kwargs={"merge": False}),
    "v0.2-nodp": dict(delta_probe=0.0),
    "v0.2": dict(delta_probe=1.0),     # explicit: the default became "adaptive" in v0.3
}


def _ver(mod):
    try:
        return __import__(mod).__version__
    except ImportError:
        return "not installed"


def cpu_name():
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor()


def stagewise_close(p, stages, source) -> bool:
    """Each stage's stored output equals its transform applied to its actual
    stored input (floats rounded to 6 decimals). End-to-end differences that
    remain when this holds come from float summation order, not from a delta rule."""
    inp = source
    for st, out in zip(stages, p.outs):
        if not _close(Table.of(st.fn(inp)), out):
            return False
        inp = out.df
    return True


def stage_rows(rep):
    return [{"name": s.name, "cert": s.certificate, "mode": s.mode, "recomputed": s.rows_recomputed,
             "seconds": s.seconds, "delta_probe_seconds": s.delta_probe_seconds,
             "delta_probe_ok": s.delta_probe_ok} for s in rep.stages]


def main(pname: str):
    stages = PIPES[pname]
    base = make_shipments(N, n_routes=2000, seed=7)
    pipes = {v: Pipeline(stages, **kw) for v, kw in VARIANTS.items()}
    first = {}
    t0 = time.perf_counter(); full_run(stages, base); first["full_s"] = time.perf_counter() - t0
    for v, p in pipes.items():
        rep = p.run(base)
        first[v] = {"seconds": rep.seconds, "certificates": [c.describe() for c in p.certs]}
    print(pname, json.dumps(first))
    rows, seed, cur = [], 1000, base
    for spread in ("random", "localized", "append"):
        routes = [f"R{i}" for i in range(20)] if spread == "localized" else None
        for frac in FRACS:
            for r in range(REPS):
                seed += 1
                cur = mutate(cur, frac, seed=seed, routes=routes, append_only=(spread == "append"))
                t0 = time.perf_counter(); ref = Table.of(full_run(stages, cur)); t_full = time.perf_counter() - t0
                row = {"pipeline": pname, "spread": spread, "frac": frac, "rep": r, "full_s": t_full}
                for v, p in pipes.items():
                    rep = p.run(cur)
                    out = Table.of(p.output)
                    row[v] = {"seconds": rep.seconds, "source_delta": rep.source_delta,
                              "exact": bag_equal(ref, out), "close": _close(ref, out),
                              "stagewise": stagewise_close(p, stages, cur), "stages": stage_rows(rep)}
                rows.append(row)
                print(f"{pname:10} {spread:9} {frac:<7} rep{r} full={t_full:.3f} "
                      f"v0.1={row['v0.1']['seconds']:.3f}({row['v0.1']['exact']:d}{row['v0.1']['close']:d}{row['v0.1']['stagewise']:d}) "
                      f"nodp={row['v0.2-nodp']['seconds']:.3f}({row['v0.2-nodp']['exact']:d}{row['v0.2-nodp']['close']:d}{row['v0.2-nodp']['stagewise']:d}) "
                      f"v0.2={row['v0.2']['seconds']:.3f}({row['v0.2']['exact']:d}{row['v0.2']['close']:d}{row['v0.2']['stagewise']:d}) "
                      f"modes={[s['mode'] for s in row['v0.2']['stages']]}", flush=True)
    meta = {"rows": N, "routes": 2000, "reps": REPS, "python": sys.version.split()[0],
            "pandas": pd.__version__, "numpy": np.__version__, "polars": _ver("polars"),
            "pyarrow": _ver("pyarrow"), "hash_backend": HASH_BACKEND, "cpu": cpu_name(),
            "cpus": os.cpu_count(), "platform": platform.platform(), "variants": {k: str(v) for k, v in VARIANTS.items()}}
    out = Path(__file__).resolve().parents[1] / "results" / "v0.2" / f"runtime_{pname}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"meta": meta, "first_run": first, "rows": rows}, indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
