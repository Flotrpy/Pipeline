"""How fast is a wrong certificate caught, and at what cost?

Three single-stage scenarios over 200,000 cleaned shipments. Each refresh
appends 200 new shipments; the probe is fooled on purpose at the start.

  corrections   keep the latest version of each shipment. The initial data has
                only version 1, so the probe sees identical duplicates and finds
                a merge (max/first). From refresh 4, each refresh also appends 50
                corrections (version 2, new cost and status): merge is now wrong.
  projection    drop duplicates of (route, weight_kg), probed WITHOUT duplicate
                injection, so it is wrongly classed row-local. New rows sometimes
                repeat an existing (route, weight_kg) pair.
  size switch   the transform filters only when the table has more than LIMIT
                rows. Probes and deltas are small, so it looks row-local; the
                table crosses LIMIT at refresh 4.

Configurations: none, audit 0.1, delta probe on every refresh, both. Audit
configurations are repeated over 10 seeds. "Wrong" means the output differs
from the transform applied to the current source (floats rounded to 6 places).
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave import Pipeline, Stage, Table  # noqa: E402
from cleave.pipeline import _close  # noqa: E402
from examples.logistics import clean, make_shipments  # noqa: E402

REFRESHES, NEW_ROWS, CORRECTIONS, BREAK_AT = 12, 200, 50, 4


def base_data():
    return clean(make_shipments(200_000, n_routes=2000, seed=11)).assign(version=1)


def latest_version(d):
    return d.sort_values(["shipment_id", "version"]).drop_duplicates("shipment_id", keep="last")


def projection_dedup(d):
    return d[["route", "weight_kg"]].drop_duplicates()


def make_size_switch(limit):
    def size_switch(d):
        return d if len(d) <= limit else d[d.weight_kg < 400]
    return size_switch


def sequence(base, scenario, seed=0):
    """Yield the source table for refresh 1..REFRESHES."""
    rng = np.random.default_rng(seed)
    cur, next_id = base, int(base.shipment_id.max()) + 1
    for r in range(1, REFRESHES + 1):
        new = base.iloc[rng.choice(len(base), NEW_ROWS)].copy()
        new["shipment_id"] = np.arange(next_id, next_id + NEW_ROWS)
        next_id += NEW_ROWS
        if scenario == "projection":   # about a quarter of new rows repeat an existing pair
            keep = rng.random(NEW_ROWS) < 0.75
            new.loc[keep, "weight_kg"] = np.round(rng.uniform(1000, 9000, keep.sum()), 2)
        parts = [cur, new]
        if scenario == "corrections" and r >= BREAK_AT:
            fix = base.iloc[rng.choice(len(base), CORRECTIONS, replace=False)].copy()
            fix["version"] = 2
            fix["cost_usd"] = np.round(fix["cost_usd"] * rng.uniform(0.5, 1.5, CORRECTIONS), 2)
            fix["status"] = "returned"
            parts.append(fix)
        cur = pd.concat(parts, ignore_index=True)
        yield cur


def run(scenario, audit, dprobe, seed):
    base = base_data()
    if scenario == "corrections":
        f, pk = latest_version, {}
    elif scenario == "projection":
        f, pk = projection_dedup, {"augment": False}
    else:
        f, pk = make_size_switch(len(base) + (BREAK_AT - 1) * NEW_ROWS + NEW_ROWS // 2), {}
    p = Pipeline([Stage(scenario, f)], audit_rate=audit, delta_probe=dprobe, seed=seed, probe_kwargs=pk)
    p.run(base)
    initial = p.certs[0].describe()
    wrong, first_detect, secs, events = 0, None, 0.0, []
    for r, cur in enumerate(sequence(base, scenario), start=1):
        rep = p.run(cur)
        secs += rep.seconds
        s = rep.stages[0]
        if (s.delta_probe_ok is False or s.audit_ok is False) and first_detect is None:
            first_detect = r
            events.append(f"run {r}: {'delta probe' if s.delta_probe_ok is False else 'audit'} -> {p.certs[0].describe()}")
        if not _close(Table.of(f(cur)), Table.of(p.output)):
            wrong += 1
    return {"scenario": scenario, "audit": audit, "delta_probe": dprobe, "seed": seed,
            "initial_certificate": initial, "final_certificate": p.certs[0].describe(),
            "wrong_refreshes": wrong, "first_detection": first_detect, "seconds": secs, "events": events}


def main():
    rows = []
    for scenario in ("corrections", "projection", "size switch"):
        for audit, dprobe in ((0.0, 0.0), (0.1, 0.0), (0.0, 1.0), (0.1, 1.0)):
            seeds = range(10) if audit > 0 else range(1)
            for seed in seeds:
                t = time.perf_counter()
                res = run(scenario, audit, dprobe, seed)
                rows.append(res)
                print(f"{scenario:12} audit={audit} dprobe={dprobe} seed={seed} {res['initial_certificate']:>28} "
                      f"-> {res['final_certificate']:<28} wrong={res['wrong_refreshes']:>2} "
                      f"detect={res['first_detection']} refresh_s={res['seconds']:.2f} "
                      f"({time.perf_counter() - t:.0f}s)", flush=True)
    meta = {"pandas": pd.__version__, "numpy": np.__version__, "python": sys.version.split()[0],
            "base_rows": len(base_data()), "refreshes": REFRESHES, "new_rows": NEW_ROWS,
            "corrections": CORRECTIONS, "break_at": BREAK_AT}
    out = Path(__file__).resolve().parents[1] / "results" / "v0.2" / "detection.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"meta": meta, "rows": rows}, indent=1))


if __name__ == "__main__":
    main()
