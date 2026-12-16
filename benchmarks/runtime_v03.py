"""v0.3 refresh benchmark from CSV exports on disk.

Usage: python benchmarks/runtime_v03.py <vectorized|per-row>
Writes results/v0.3/runtime_<pipeline>.json.

Each refresh writes the next export to a CSV file (not timed), then times:
  full      pandas.read_csv + every stage from scratch
  v0.2      pandas.read_csv + Pipeline.run (row hashing of the whole export;
            v0.2 settings: delta probing on every refresh)
  v0.3      Pipeline.run_file (content-defined chunks; unchanged chunks are
            never parsed or hashed; adaptive delta probing)
  changes   Pipeline.run_changes with the exact inserted/deleted rows, as a
            change-data-capture feed would deliver them (computing that feed
            is not timed)
v0.3 and changes outputs are checked against the full recompute (exactly, with
floats rounded to 6 decimals, and the same without the cost_rank column, which
separates float-tie rank flips from real errors) and stage by stage.
"""
from __future__ import annotations

import json
import os
import platform
import sys
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave import Pipeline, Stage, Table, bag_equal, diff, full_run  # noqa: E402
from cleave.bag import HASH_BACKEND  # noqa: E402
from cleave.pipeline import _close  # noqa: E402
from examples.logistics import clean, clean_heavy, cost_share, make_shipments, mutate, route_stats  # noqa: E402

N = int(os.environ.get("CLEAVE_BENCH_ROWS", 1_000_000))
REPS = int(os.environ.get("CLEAVE_BENCH_REPS", 3))
FRACS = [0.0001, 0.001, 0.01, 0.1]
PIPES = {
    "vectorized": [Stage("clean", clean), Stage("route_stats", route_stats), Stage("cost_share", cost_share)],
    "per-row": [Stage("clean", clean_heavy), Stage("route_stats", route_stats), Stage("cost_share", cost_share)],
}


def _ver(m):
    try:
        return __import__(m).__version__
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


def close_without_rank(ref: pd.DataFrame, out: pd.DataFrame) -> bool:
    """Equal after dropping cost_rank: separates float-tie rank flips from real errors."""
    drop = lambda d: d.drop(columns=["cost_rank"], errors="ignore")  # noqa: E731
    return _close(Table.of(drop(ref)), Table.of(drop(out)))


def stagewise(p, stages, source):
    inp = source
    for st, out in zip(stages, p.outs):
        if not _close(Table.of(st.fn(inp)), out):
            return False
        inp = out.df
    return True


def main(pname):
    stages = PIPES[pname]
    tmp = Path(tempfile.mkdtemp())
    f = tmp / "export.csv"
    base = make_shipments(N, n_routes=2000, seed=7)
    base.to_csv(f, index=False)
    p2 = Pipeline(stages, delta_probe=1.0)
    p3 = Pipeline(stages)
    pc = Pipeline(stages)
    t0 = time.perf_counter(); full_run(stages, pd.read_csv(f)); first_full = time.perf_counter() - t0
    t0 = time.perf_counter(); p2.run(pd.read_csv(f)); first_v2 = time.perf_counter() - t0
    first_v3 = p3.run_file(f).seconds
    src_df = pd.read_csv(f)
    pc.run(src_df)
    prev = Table.of(src_df)
    first = {"full_s": first_full, "v0.2_s": first_v2, "v0.3_s": first_v3,
             "certificates": [c.describe() for c in p3.certs], "csv_mb": f.stat().st_size / 1e6}
    print(pname, json.dumps(first), flush=True)
    rows, seed, cur = [], 5000, base
    for spread in ("random", "append"):
        for frac in FRACS:
            for r in range(REPS):
                seed += 1
                cur = mutate(cur, frac, seed=seed, append_only=(spread == "append"))
                cur.to_csv(f, index=False)
                t0 = time.perf_counter(); src = pd.read_csv(f); ref = full_run(stages, src)
                t_full = time.perf_counter() - t0
                reft = Table.of(ref)
                t0 = time.perf_counter(); p2.run(pd.read_csv(f)); t_v2 = time.perf_counter() - t0
                rep3 = p3.run_file(f)
                new = Table.of(src)
                ins, dele = diff(prev, new)            # the "CDC feed" (not timed)
                prev = new
                repc = pc.run_changes(ins.df, dele.df)
                row = {"pipeline": pname, "spread": spread, "frac": frac, "rep": r, "full_s": t_full,
                       "v0.2_s": t_v2, "v0.3_s": rep3.seconds, "changes_s": repc.seconds,
                       "v0.3_source_s": rep3.source_seconds, "chunks_parsed": rep3.chunks_parsed,
                       "chunks_total": rep3.chunks_total, "source_delta": rep3.source_delta,
                       "v0.3_modes": [s.mode for s in rep3.stages],
                       "v0.3_delta_probe_s": sum(s.delta_probe_seconds for s in rep3.stages),
                       "v0.3_exact": bag_equal(reft, Table.of(p3.output)),
                       "v0.3_close": _close(reft, Table.of(p3.output)),
                       "v0.3_stagewise": stagewise(p3, stages, src),
                       "v0.3_close_without_rank": close_without_rank(ref, p3.output),
                       "changes_close": _close(reft, Table.of(pc.output)),
                       "changes_close_without_rank": close_without_rank(ref, pc.output)}
                rows.append(row)
                print(f"{pname:10} {spread:7} {frac:<7} rep{r} full={t_full:.3f} v0.2={t_v2:.3f} "
                      f"v0.3={rep3.seconds:.3f} (src {rep3.source_seconds:.3f}, "
                      f"{rep3.chunks_parsed}/{rep3.chunks_total}) changes={repc.seconds:.3f} "
                      f"ok={row['v0.3_exact']:d}{row['v0.3_close']:d}{row['v0.3_close_without_rank']:d}{row['v0.3_stagewise']:d}"
                      f"/{row['changes_close']:d}{row['changes_close_without_rank']:d} "
                      f"modes={row['v0.3_modes']}", flush=True)
    meta = {"rows": N, "routes": 2000, "reps": REPS, "python": sys.version.split()[0],
            "pandas": pd.__version__, "numpy": np.__version__, "polars": _ver("polars"),
            "pyarrow": _ver("pyarrow"), "hash_backend": HASH_BACKEND, "cpu": cpu_name(),
            "cpus": os.cpu_count(), "platform": platform.platform()}
    out = Path(__file__).resolve().parents[1] / "results" / "v0.3" / f"runtime_{pname}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"meta": meta, "first_run": first, "rows": rows}, indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
