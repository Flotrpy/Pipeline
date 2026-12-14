"""How often does split probing pick the right refresh class?

26 transforms with a hand-labelled ground truth, probed with and without
augmentation over several seeds. Outcomes:
  exact         the finest valid class (and for KEY, the true grouping)
  conservative  a valid but coarser class: correct results, less speed-up
  unsafe        a class that is not valid: incremental results can be wrong
Key validity is checked against the data: KEY(k) is valid for a transform
grouped by G iff k is a function of G on this dataset (e.g. route -> region).
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave import GLOBAL, KEY, ROW, probe  # noqa: E402
from examples.logistics import clean, make_shipments  # noqa: E402

CARRIERS = pd.DataFrame({"carrier": [f"C{i}" for i in range(20)], "carrier_name": [f"Carrier {i}" for i in range(20)]})

T = []  # (name, truth_kind, grouping G or None, fn)


def t(name, kind, group=None):
    def deco(fn):
        T.append((name, kind, group, fn))
        return fn
    return deco


# ---- row-local
t("filter", ROW)(lambda d: d[d.weight_kg > 50])
t("derive column", ROW)(lambda d: d.assign(c2=d.cost_usd * 1.1))
t("string upper", ROW)(lambda d: d.assign(carrier=d.carrier.str.upper()))
t("project columns", ROW)(lambda d: d[["route", "cost_usd"]])
t("np.where flag", ROW)(lambda d: d.assign(heavy=np.where(d.weight_kg > 100, "y", "n")))
t("rename", ROW)(lambda d: d.rename(columns={"cost_usd": "cost"}))
t("one-to-many rows", ROW)(lambda d: pd.concat([d.assign(leg=1), d.assign(leg=2)]))
t("join static dimension", ROW)(lambda d: d.merge(CARRIERS, on="carrier"))
# ---- key-local
t("groupby sum", KEY, ("route",))(lambda d: d.groupby("route", as_index=False)["cost_usd"].sum())
t("groupby transform mean", KEY, ("route",))(lambda d: d.assign(m=d.groupby("route")["cost_usd"].transform("mean")))
t("rank within key", KEY, ("route",))(lambda d: d.assign(r=d.groupby("route")["cost_usd"].rank(method="min")))
t("top-3 per key", KEY, ("route",))(lambda d: d.sort_values(["cost_usd", "shipment_id"]).groupby("route").head(3))
t("groupby filter", KEY, ("route",))(lambda d: d.groupby("route").filter(lambda g: len(g) >= 10))
t("groupby two columns", KEY, ("route", "carrier"))(lambda d: d.groupby(["route", "carrier"], as_index=False).size())
t("first row per key", KEY, ("route",))(lambda d: d.sort_values("shipment_id").drop_duplicates("route"))
t("drop_duplicates all columns", KEY, "ALL")(lambda d: d.drop_duplicates())
t("share within carrier", KEY, ("carrier",))(lambda d: d.assign(s=d.cost_usd / d.groupby("carrier")["cost_usd"].transform("sum")))
t("cumsum within key", KEY, ("route",))(lambda d: d.sort_values("shipment_id").assign(cs=lambda x: x.groupby("route")["cost_usd"].cumsum()))
t("count per region", KEY, ("region",))(lambda d: d.groupby("region", as_index=False).size())
t("dedup on carrier", KEY, ("carrier",))(lambda d: d.sort_values("shipment_id").drop_duplicates("carrier"))
# ---- global
t("center on global mean", GLOBAL)(lambda d: d.assign(c=d.cost_usd - d.cost_usd.mean()))
t("global rank", GLOBAL)(lambda d: d.assign(r=d.cost_usd.rank(method="min")))
t("global top-N", GLOBAL)(lambda d: d.sort_values(["cost_usd", "shipment_id"]).head(1000))
t("random sample", GLOBAL)(lambda d: d.sample(frac=0.5))
t("quantile filter", GLOBAL)(lambda d: d[d.cost_usd > d.cost_usd.quantile(0.9)])
t("row count column", GLOBAL)(lambda d: d.assign(n=len(d)))


def is_valid(df, truth, group, cert):
    """Is the certificate's class correct for this transform on this data?"""
    if cert.kind == GLOBAL:
        return True
    if truth == GLOBAL:
        return False
    if cert.kind == ROW:
        return truth == ROW
    if truth == ROW or group == "ALL":
        return True
    k = list(cert.key)
    return bool((df.groupby(list(group))[k].nunique() <= 1).all().all())


def outcome(df, truth, group, cert):
    if not is_valid(df, truth, group, cert):
        return "unsafe"
    if cert.kind != truth:
        return "conservative"
    if truth == KEY and group != "ALL" and tuple(cert.key) != tuple(group):
        # a valid key equal in granularity to G is still exact
        g_n = len(df[list(group)].drop_duplicates())
        k_n = len(df[list(cert.key)].drop_duplicates())
        return "exact" if k_n == g_n else "conservative"
    return "exact"


def main(seeds=5, n=20_000):
    df = clean(make_shipments(n, n_routes=500, seed=42))
    df["region"] = "G" + (df["route"].str[1:].astype(int) // 50).astype(str)
    rows = []
    for augment in (False, True):
        for name, truth, group, fn in T:
            for seed in range(seeds):
                t0 = time.perf_counter()
                cert = probe(fn, df, augment=augment, seed=seed)
                rows.append({
                    "augment": augment, "transform": name, "truth": truth, "seed": seed,
                    "got": cert.describe(), "outcome": outcome(df, truth, group, cert),
                    "checks": cert.checks_run, "seconds": round(time.perf_counter() - t0, 4),
                    "order_sensitive": cert.order_sensitive,
                })
    out = Path(__file__).resolve().parents[1] / "results" / "probe_suite.json"
    meta = {"pandas": pd.__version__, "numpy": np.__version__, "python": sys.version.split()[0],
            "rows": len(df), "seeds": seeds, "transforms": len(T)}
    out.write_text(json.dumps({"meta": meta, "rows": rows}, indent=1))
    r = pd.DataFrame(rows)
    print(meta)
    print(r.groupby(["augment", "outcome"]).size().unstack(fill_value=0))
    bad = r[r.outcome != "exact"].groupby(["augment", "transform", "got", "outcome"]).size()
    print(bad.to_string())
    print("median probe seconds:", r.groupby("augment")["seconds"].median().to_dict())


if __name__ == "__main__":
    main()
