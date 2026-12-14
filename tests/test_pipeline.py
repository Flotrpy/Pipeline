import numpy as np
import pandas as pd

from cleave import Pipeline, Stage, Table, bag_equal, full_run
from examples.logistics import clean, cost_share, make_shipments, mutate, route_stats

STAGES = [Stage("clean", clean), Stage("route_stats", route_stats), Stage("cost_share", cost_share)]


def test_incremental_equals_full_recompute():
    df = make_shipments(20_000, n_routes=300)
    p = Pipeline(STAGES)
    p.run(df)
    assert [c.describe() for c in p.certs] == ["row", "key(route)", "global"]
    cur = df
    for i, frac in enumerate([0.0005, 0.01, 0.2, 0.0]):
        cur = mutate(cur, frac, seed=i + 1) if frac else cur
        p.run(cur)
        assert bag_equal(Table.of(full_run(STAGES, cur)), Table.of(p.output))


def test_no_change_skips_every_stage():
    df = make_shipments(5_000, n_routes=50)
    p = Pipeline(STAGES)
    p.run(df)
    rep = p.run(df.sample(frac=1.0, random_state=0))   # same bag, new order
    assert [s.mode for s in rep.stages] == ["skip", "skip", "skip"]


def test_audit_demotes_wrong_certificate():
    rng = np.random.default_rng(0)
    df = pd.DataFrame({"id": np.arange(2000), "v": rng.permutation(2000) * 7})
    stages = [Stage("dedup", lambda d: d[["v"]].drop_duplicates())]
    p = Pipeline(stages, audit_rate=1.0, probe_kwargs={"augment": False})
    p.run(df)
    assert p.certs[0].kind == "row"                         # wrong, sample had no duplicate v
    cur = pd.concat([df, pd.DataFrame({"id": [5000], "v": [int(df.v.iloc[0])]})], ignore_index=True)
    rep = p.run(cur)
    assert rep.stages[0].audit_ok is False
    assert p.certs[0].kind == "global"
    assert bag_equal(Table.of(full_run(stages, cur)), Table.of(p.output))


def test_code_change_triggers_reprobe(tmp_path):
    df = make_shipments(3_000, n_routes=30)
    p = Pipeline([Stage("s", lambda d: d[d.weight_kg > 0])])
    p.run(df)
    p.save(tmp_path / "state.pkl")
    q = Pipeline([Stage("s", lambda d: d.assign(w2=d.weight_kg * 2))])
    q.load(tmp_path / "state.pkl")
    rep = q.run(df)
    assert rep.stages[0].note == "probed"
    assert bag_equal(Table.of(df.assign(w2=df.weight_kg * 2)), Table.of(q.output))
