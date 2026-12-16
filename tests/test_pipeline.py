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
    p = Pipeline(stages, audit_rate=1.0, probe_kwargs={"augment": False}, delta_probe=False)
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


def _route_totals(d):
    return d.groupby("route", as_index=False).agg(
        shipments=("cost_usd", "size"), total_cost=("cost_usd", "sum"),
        avg_cost=("cost_usd", "mean"), max_transit_h=("transit_h", "max"))


def test_merge_stage_matches_full_with_updates_and_deletes():
    stages = [Stage("clean", clean), Stage("totals", _route_totals), Stage("share", cost_share)]
    df = make_shipments(20_000, n_routes=200)
    p = Pipeline(stages, cost_model=False)
    p.run(df)
    assert p.certs[1].kind == "merge" and p.certs[1].key == ("route",)
    cur = df
    for i, frac in enumerate([0.001, 0.02, 0.2]):
        cur = mutate(cur, frac, seed=i + 1)
        p.run(cur)
        ref = Table.of(full_run(stages, cur))
        assert bag_equal(ref, Table.of(p.output)) or _close_enough(ref, p.output)


def test_merge_append_only_uses_merge_path():
    stages = [Stage("clean", clean), Stage("totals", _route_totals)]
    df = make_shipments(20_000, n_routes=200)
    p = Pipeline(stages, cost_model=False)
    p.run(df)
    extra = make_shipments(300, n_routes=200, seed=9).assign(shipment_id=lambda d: d.shipment_id + 10**6)
    rep = p.run(pd.concat([df, extra], ignore_index=True))
    assert rep.stages[1].mode == "merge"
    assert rep.stages[1].rows_recomputed == rep.stages[1].delta_in      # never touched old groups' rows
    ref = Table.of(full_run(stages, pd.concat([df, extra], ignore_index=True)))
    assert _close_enough(ref, p.output)


def _close_enough(ref, out):
    from cleave.pipeline import _close
    return _close(ref, Table.of(out))


def test_delta_probe_catches_wrong_row_certificate_without_audit():
    df = pd.DataFrame({"id": np.arange(2000), "v": np.random.default_rng(0).permutation(2000) * 7})
    stages = [Stage("dedup", lambda d: d[["v"]].drop_duplicates())]
    p = Pipeline(stages, audit_rate=0.0, probe_kwargs={"augment": False})
    p.run(df)
    assert p.certs[0].kind == "row"
    cur = pd.concat([df, pd.DataFrame({"id": [5000], "v": [int(df.v.iloc[0])]})], ignore_index=True)
    rep = p.run(cur)
    assert rep.stages[0].delta_probe_ok is False and rep.stages[0].mode == "reprobed"
    assert p.certs[0].kind != "row"
    assert bag_equal(Table.of(full_run(stages, cur)), Table.of(p.output))


def test_cost_model_switches_to_full_when_cheaper():
    df = make_shipments(30_000, n_routes=50)
    stages = [Stage("clean", clean), Stage("route_stats", route_stats)]
    p = Pipeline(stages)
    p.run(df)
    rep = p.run(mutate(df, 0.05, seed=3))       # touches every route: key work ~2x a full run
    assert rep.stages[1].mode == "full(cost)"


def test_first_combiner_with_deletions_stays_correct():
    """A key-constant column changing value must not keep the stored value."""
    rng = np.random.default_rng(0)
    d = pd.DataFrame({"route": rng.integers(0, 50, 3000).astype(str), "x": rng.random(3000).round(3)})
    d["region"] = "G" + (d.route.astype(int) // 10).astype(str)
    f = lambda t: t.groupby("route", as_index=False).agg(region=("region", "first"), n=("x", "size"))  # noqa: E731
    p = Pipeline([Stage("s", f)], cost_model=False, delta_probe=0.0)
    p.run(d)
    assert p.certs[0].kind == "merge" and not p.certs[0].invertible
    d2 = d.copy()
    d2.loc[d2.route == "7", "region"] = "MOVED"
    p.run(d2)
    assert bag_equal(Table.of(f(d2)), Table.of(p.output))


def test_load_ignores_state_from_a_different_pipeline(tmp_path):
    import warnings
    d = make_shipments(2_000, n_routes=20)
    a = Pipeline([Stage("a", lambda t: t[t.weight_kg > 1]), Stage("b", lambda t: t.assign(y=1))])
    a.run(d)
    a.save(tmp_path / "s.pkl")
    for stages in ([Stage("a", lambda t: t[t.weight_kg > 1])],
                   [Stage("a", lambda t: t[t.weight_kg > 1]), Stage("b", lambda t: t.assign(y=1)),
                    Stage("c", lambda t: t)]):
        q = Pipeline(stages)
        with warnings.catch_warnings(record=True):
            warnings.simplefilter("always")
            assert q.load(tmp_path / "s.pkl") is False
        q.run(d)
        assert bag_equal(Table.of(full_run(stages, d)), Table.of(q.output))
