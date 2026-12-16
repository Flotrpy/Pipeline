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
from cleave import GLOBAL, KEY, MERGE, ROW, probe  # noqa: E402
from examples.logistics import clean, make_shipments  # noqa: E402

CARRIERS = pd.DataFrame({"carrier": [f"C{i}" for i in range(20)], "carrier_name": [f"Carrier {i}" for i in range(20)]})

VERSION = sys.argv[1] if len(sys.argv) > 1 else "v0.1"
V2 = VERSION == "v0.2"
T = []  # (name, truth_kind, grouping G or None, expected combiners or None, fn)


def t(name, kind, group=None, v2=None, comb=None, only_v2=False):
    """Register a transform. `v2` is its truth once the merge class exists."""
    def deco(fn):
        if only_v2 and not V2:
            return fn
        k = (v2 or kind) if V2 else kind
        T.append((name, k, group, comb if V2 else None, fn))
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
t("groupby sum", KEY, ("route",), v2=MERGE, comb={"cost_usd": "sum"})(lambda d: d.groupby("route", as_index=False)["cost_usd"].sum())
t("groupby transform mean", KEY, ("route",))(lambda d: d.assign(m=d.groupby("route")["cost_usd"].transform("mean")))
t("rank within key", KEY, ("route",))(lambda d: d.assign(r=d.groupby("route")["cost_usd"].rank(method="min")))
t("top-3 per key", KEY, ("route",))(lambda d: d.sort_values(["cost_usd", "shipment_id"]).groupby("route").head(3))
t("groupby filter", KEY, ("route",))(lambda d: d.groupby("route").filter(lambda g: len(g) >= 10))
t("groupby two columns", KEY, ("route", "carrier"), v2=MERGE, comb={"size": "sum"})(lambda d: d.groupby(["route", "carrier"], as_index=False).size())
t("first row per key", KEY, ("route",))(lambda d: d.sort_values("shipment_id").drop_duplicates("route"))
t("drop_duplicates all columns", KEY, "ALL", v2=MERGE)(lambda d: d.drop_duplicates())
t("share within carrier", KEY, ("carrier",))(lambda d: d.assign(s=d.cost_usd / d.groupby("carrier")["cost_usd"].transform("sum")))
t("cumsum within key", KEY, ("route",))(lambda d: d.sort_values("shipment_id").assign(cs=lambda x: x.groupby("route")["cost_usd"].cumsum()))
t("count per region", KEY, ("region",), v2=MERGE, comb={"size": "sum"})(lambda d: d.groupby("region", as_index=False).size())
t("dedup on carrier", KEY, ("carrier",))(lambda d: d.sort_values("shipment_id").drop_duplicates("carrier"))
# ---- aggregations added with the merge class (v0.2 suite only)
t("count, sum and mean per key", KEY, ("route",), v2=MERGE, only_v2=True,
  comb={"n": "sum", "total": "sum", "avg": "wmean:n"})(
    lambda d: d.groupby("route", as_index=False).agg(n=("cost_usd", "size"), total=("cost_usd", "sum"),
                                                     avg=("cost_usd", "mean")))
t("max per key", KEY, ("route",), v2=MERGE, only_v2=True, comb={"weight_kg": "max"})(
    lambda d: d.groupby("route", as_index=False)["weight_kg"].max())
t("any late per key", KEY, ("route",), v2=MERGE, only_v2=True, comb={"late": "max"})(
    lambda d: d.groupby("route", as_index=False)["late"].any())
t("mean per key (no count)", KEY, ("route",), only_v2=True)(
    lambda d: d.groupby("route", as_index=False)["cost_usd"].mean())
t("distinct carriers per key", KEY, ("route",), only_v2=True)(
    lambda d: d.groupby("route", as_index=False)["carrier"].nunique())
t("global totals", GLOBAL, None, v2=MERGE, only_v2=True, comb={"n": "sum", "total": "sum"})(
    lambda d: pd.DataFrame({"n": [len(d)], "total": [d.cost_usd.sum()]}))
t("global mean (no count)", GLOBAL, only_v2=True)(lambda d: pd.DataFrame({"m": [d.cost_usd.mean()]}))
# ---- global
t("center on global mean", GLOBAL)(lambda d: d.assign(c=d.cost_usd - d.cost_usd.mean()))
t("global rank", GLOBAL)(lambda d: d.assign(r=d.cost_usd.rank(method="min")))
t("global top-N", GLOBAL)(lambda d: d.sort_values(["cost_usd", "shipment_id"]).head(1000))
t("random sample", GLOBAL)(lambda d: d.sample(frac=0.5))
t("quantile filter", GLOBAL)(lambda d: d[d.cost_usd > d.cost_usd.quantile(0.9)])
t("row count column", GLOBAL)(lambda d: d.assign(n=len(d)))


def _key_ok(df, group, key) -> bool:
    if group == "ALL" or not key and group is None:
        return True
    if group is None:          # a keyed answer for a global aggregate
        return False
    if not key:                # merging everything into one group: valid only if the truth is global
        return False
    return bool((df.groupby(list(group))[list(key)].nunique() <= 1).all().all())


def is_valid(df, truth, group, comb, cert):
    """Is the certificate's class correct for this transform on this data?"""
    if cert.kind == GLOBAL:
        return True
    if cert.kind == ROW:
        return truth == ROW
    if cert.kind == MERGE:
        if truth != MERGE or not _key_ok(df, group, cert.key):
            return False
        return comb is None or cert.combiners == comb
    # KEY
    if truth == GLOBAL or (truth == MERGE and group is None):
        return False
    return truth == ROW or _key_ok(df, group, cert.key)


def outcome(df, truth, group, comb, cert):
    if not is_valid(df, truth, group, comb, cert):
        return "unsafe"
    if cert.kind != truth:
        return "conservative"
    if truth in (KEY, MERGE) and group not in ("ALL", None) and tuple(cert.key) != tuple(group):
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
        for name, truth, group, comb, fn in T:
            for seed in range(seeds):
                t0 = time.perf_counter()
                cert = probe(fn, df, augment=augment, merge=V2, seed=seed)
                rows.append({
                    "augment": augment, "transform": name, "truth": truth, "seed": seed,
                    "got": cert.describe(), "outcome": outcome(df, truth, group, comb, cert),
                    "checks": cert.checks_run, "seconds": round(time.perf_counter() - t0, 4),
                    "order_sensitive": cert.order_sensitive,
                })
    root = Path(__file__).resolve().parents[1] / "results"
    out = root / "v0.2" / "probe_suite.json" if V2 else root / "probe_suite.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    meta = {"pandas": pd.__version__, "numpy": np.__version__, "python": sys.version.split()[0],
            "rows": len(df), "seeds": seeds, "transforms": len(T), "version": VERSION}
    out.write_text(json.dumps({"meta": meta, "rows": rows}, indent=1))
    r = pd.DataFrame(rows)
    print(meta)
    print(r.groupby(["augment", "outcome"]).size().unstack(fill_value=0))
    bad = r[r.outcome != "exact"].groupby(["augment", "transform", "got", "outcome"]).size()
    print(bad.to_string())
    print("median probe seconds:", r.groupby("augment")["seconds"].median().to_dict())


if __name__ == "__main__":
    main()
