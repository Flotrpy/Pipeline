"""v0.4 refresh benchmark with a dimension table.

Pipeline: clean -> enrich (join with a 2,000-row route dimension) -> region totals.
The fact export is a 1,000,000-row CSV read with run_file; the route table is
passed as a side table. Each refresh is one of:
  rates k       k routes get a new rate per km (the fact file is unchanged)
  facts x%      x% of fact rows change (scattered), routes unchanged
  both          0.1% of facts and 20 routes
Variants (all see the same sequence):
  full          read_csv + every stage from scratch
  inner         Cleave with an inner-join enrich step (probed BILINEAR)
  left          Cleave with a left-join enrich step (probed LEFT)
  opaque        Cleave with the inner join declared global: what treating a
                two-input step as a black box with no algebra would cost
Writes results/v0.4/runtime.json.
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
from cleave import Pipeline, Stage, Table, bag_equal, full_run  # noqa: E402
from cleave.bag import HASH_BACKEND  # noqa: E402
from cleave.pipeline import _close  # noqa: E402
from examples.logistics import (change_rates, clean, enrich, enrich_left, make_routes,  # noqa: E402
                                make_shipments, mutate, region_totals)

N = int(os.environ.get("CLEAVE_BENCH_ROWS", 1_000_000))
REPS = int(os.environ.get("CLEAVE_BENCH_REPS", 3))
INNER = [Stage("clean", clean), Stage("enrich", enrich, side="routes"), Stage("regions", region_totals)]
LEFT_ = [Stage("clean", clean), Stage("enrich", enrich_left, side="routes"), Stage("regions", region_totals)]
OPAQUE = [Stage("clean", clean), Stage("enrich", enrich, side="routes", kind="global"),
          Stage("regions", region_totals)]
STEPS = [("rates", 1, 0.0), ("rates", 20, 0.0), ("rates", 200, 0.0),
         ("facts", 0, 0.0001), ("facts", 0, 0.01), ("both", 20, 0.001)]


def _ver(m):
    try:
        return __import__(m).__version__
    except ImportError:
        return "not installed"


def main():
    tmp = Path(tempfile.mkdtemp())
    f = tmp / "facts.csv"
    raw = make_shipments(N, n_routes=2000, seed=7)
    raw.to_csv(f, index=False)
    routes = make_routes(2000, seed=3)
    pipes = {"inner": (Pipeline(INNER), INNER), "left": (Pipeline(LEFT_), LEFT_),
             "opaque": (Pipeline(OPAQUE), OPAQUE)}
    first = {}
    for v, (p, st) in pipes.items():
        first[v] = {"seconds": p.run_file(f, sides={"routes": routes}).seconds,
                    "certificates": [c.describe() for c in p.certs]}
    print(json.dumps(first), flush=True)
    rows, seed, cur, rt = [], 9000, raw, routes
    for kind, k, frac in STEPS:
        for r in range(REPS):
            seed += 1
            if k:
                rt = change_rates(rt, k, seed=seed)
            if frac:
                cur = mutate(cur, frac, seed=seed)
                cur.to_csv(f, index=False)
            row = {"step": kind, "routes_changed": k, "facts_frac": frac, "rep": r}
            for name, st in (("full_inner", INNER), ("full_left", LEFT_)):
                t0 = time.perf_counter(); ref = full_run(st, pd.read_csv(f), {"routes": rt})
                row[name + "_s"] = time.perf_counter() - t0
                row[name + "_ref"] = ref
            for v, (p, st) in pipes.items():
                rep = p.run_file(f, sides={"routes": rt})
                ref = row["full_left_ref"] if v == "left" else row["full_inner_ref"]
                e = rep.stages[1]
                row[v] = {"seconds": rep.seconds, "enrich_mode": e.mode, "enrich_rows": e.rows_recomputed,
                          "enrich_s": e.seconds, "exact": bag_equal(Table.of(ref), Table.of(p.output)),
                          "close": _close(Table.of(ref), Table.of(p.output))}
            row.pop("full_inner_ref"); row.pop("full_left_ref")
            rows.append(row)
            print(f"{kind:5} k={k:<3} facts={frac:<6} rep{r} full={row['full_inner_s']:.3f} "
                  + " ".join(f"{v}={row[v]['seconds']:.3f}[{row[v]['enrich_mode']},{row[v]['enrich_rows']},"
                             f"{row[v]['exact']:d}{row[v]['close']:d}]" for v in pipes), flush=True)
    meta = {"rows": N, "routes": 2000, "reps": REPS, "python": sys.version.split()[0], "pandas": pd.__version__,
            "numpy": np.__version__, "polars": _ver("polars"), "pyarrow": _ver("pyarrow"),
            "hash_backend": HASH_BACKEND, "cpus": os.cpu_count(), "platform": platform.platform()}
    out = Path(__file__).resolve().parents[1] / "results" / "v0.4" / "runtime.json"
    out.write_text(json.dumps({"meta": meta, "first_run": first, "rows": rows}, indent=1))


if __name__ == "__main__":
    main()
