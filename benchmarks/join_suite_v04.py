"""How often does the two-input probe pick the right class and join key?

11 transforms f(main, side) with hand-labelled ground truth, probed with and
without duplicate injection, 5 seeds each. Outcomes:
  exact         right class and right co-key (or rightly none)
  conservative  a valid but coarser answer (LEFT for a bilinear step, no key where one exists)
  unsafe        an answer that lets incremental results go wrong (BILINEAR for a step that is
                not right-linear, LEFT/BILINEAR for a non-linear step, or a wrong co-key)
Writes results/v0.4/join_suite.json.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave.join import BILINEAR, LEFT, probe_join  # noqa: E402
from cleave.probe import GLOBAL  # noqa: E402
from examples.logistics import clean, enrich, enrich_left, make_routes, make_shipments  # noqa: E402

FACT = clean(make_shipments(20_000, n_routes=1100, seed=42))
ROUTES = make_routes(1000)
RENAMED = ROUTES.rename(columns={"route": "route_id"})
CARRIERS = pd.DataFrame({"carrier": [f"C{i}" for i in range(20)], "fuel_surcharge": np.round(np.linspace(0.02, 0.2, 20), 3)})
RANK = {GLOBAL: 0, LEFT: 1, BILINEAR: 2}

T = [  # name, truth class, truth co-key (main col, side col) or None, side table, f
    ("inner join", BILINEAR, ("route", "route"), ROUTES, enrich),
    ("inner join, plain merge", BILINEAR, ("route", "route"), ROUTES, lambda a, b: a.merge(b, on="route")),
    ("inner join on renamed key", BILINEAR, ("route", "route_id"), RENAMED,
     lambda a, b: a.merge(b, left_on="route", right_on="route_id")),
    ("inner join with small table", BILINEAR, ("carrier", "carrier"), CARRIERS,
     lambda a, b: a.merge(b, on="carrier").assign(total=lambda d: d.cost_usd * (1 + d.fuel_surcharge))),
    ("left join", LEFT, ("route", "route"), ROUTES, enrich_left),
    ("semi-join", LEFT, ("route", "route"), ROUTES, lambda a, b: a[a.route.isin(b.route)]),
    ("anti-join", LEFT, ("route", "route"), ROUTES, lambda a, b: a[~a.route.isin(b.route)]),
    ("dedup side, then join", LEFT, ("route", "route"), ROUTES,
     lambda a, b: a.merge(b.drop_duplicates("route"), on="route")),
    ("whole-side statistic", LEFT, None, ROUTES, lambda a, b: a.assign(avg_rate=b.rate_per_km.mean())),
    ("join, then normalize", GLOBAL, None, ROUTES,
     lambda a, b: enrich(a, b).assign(share=lambda d: d.est_cost / d.est_cost.sum())),
    ("join, then sum per route", GLOBAL, None, ROUTES,
     lambda a, b: enrich(a, b).groupby("route", as_index=False)["est_cost"].sum()),
]


def outcome(truth, tkey, cert):
    if RANK[cert.kind] > RANK[truth]:
        return "unsafe"
    got = (cert.key[0], cert.side_key[0]) if cert.key else None
    if cert.kind != GLOBAL and got is not None and got != tkey:
        return "unsafe"
    if cert.kind != truth or (truth != GLOBAL and got != tkey):
        return "conservative"
    return "exact"


def main(seeds=5):
    rows = []
    for augment in (False, True):
        for name, truth, tkey, side, f in T:
            for seed in range(seeds):
                t0 = time.perf_counter()
                c = probe_join(f, FACT, side, augment=augment, seed=seed)
                rows.append({"augment": augment, "transform": name, "truth": truth, "seed": seed,
                             "got": c.describe(), "outcome": outcome(truth, tkey, c),
                             "checks": c.checks_run, "seconds": round(time.perf_counter() - t0, 4)})
    r = pd.DataFrame(rows)
    meta = {"pandas": pd.__version__, "numpy": np.__version__, "python": sys.version.split()[0],
            "main_rows": len(FACT), "side_rows": len(ROUTES), "seeds": seeds, "transforms": len(T)}
    out = Path(__file__).resolve().parents[1] / "results" / "v0.4" / "join_suite.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"meta": meta, "rows": rows}, indent=1))
    print(meta)
    print(r.groupby(["augment", "outcome"]).size().unstack(fill_value=0))
    print(r[r.outcome != "exact"].groupby(["augment", "transform", "got", "outcome"]).size().to_string())
    print("median probe seconds:", r.groupby("augment")["seconds"].median().to_dict())


if __name__ == "__main__":
    main()
