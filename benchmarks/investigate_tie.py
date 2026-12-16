"""Reproduces the one mismatch in results/runtime_v0.json (per-row, random, 10%, rep 0).

Replays the same refresh sequence and prints the routes whose rank differs from a full
recompute, with the raw float totals that cause it."""
import sys; from pathlib import Path; sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import pandas as pd, numpy as np
from cleave import *; from cleave.bag import diff
from examples.logistics import *
stages=[Stage("clean", clean_heavy), Stage("route_stats", route_stats), Stage("cost_share", cost_share)]
base = make_shipments(1_000_000, n_routes=2000, seed=7)
p = Pipeline(stages); p.run(base); cur=base
seed = 100 + 24
for frac in [0.0001,0.001,0.01,0.1]:
    for r in range(3):
        seed += 1; cur = mutate(cur, frac, seed=seed)
        if frac == 0.1 and r == 0:
            rep = p.run(cur); print(rep.summary())
            for i in range(3):
                ref = Table.of(full_run(stages[:i+1], cur)); a,b = diff(ref, p.outs[i]); print(i, len(a), len(b))
                if len(a):
                    pd.set_option("display.width",250); pd.set_option("display.max_columns",30)
                    print(a.df.head(3).to_string()); print(b.df.head(3).to_string())
                    if i>0:
                        m=a.df.merge(b.df,on="route")
                        for c in a.df.columns:
                            if c!="route" and a.df[c].dtype.kind=="f": print(c, (m[c+"_x"]-m[c+"_y"]).abs().max())
            r2=full_run(stages[:2],cur); o=p.outs[1].df
            print(r2[r2.total_cost.round(2)==92157.43][["route","total_cost"]].to_string()); print(repr(r2[r2.total_cost.round(2)==92157.43].total_cost.tolist())); print(repr(o[o.total_cost.round(2)==92157.43].total_cost.tolist()), o[o.total_cost.round(2)==92157.43].route.tolist())
            sys.exit()
        p.run(cur)
