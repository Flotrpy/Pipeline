"""v0.4: two-input (join) stages found by split probing."""
import numpy as np
import pandas as pd
import pytest

from cleave import Pipeline, Stage, Table, bag_equal, full_run
from cleave.join import BILINEAR, LEFT, probe_join
from cleave.probe import GLOBAL
from examples.logistics import (change_rates, clean, enrich, enrich_left, make_routes, make_shipments,
                                mutate, region_totals)

FACT = clean(make_shipments(20_000, n_routes=1100, seed=1))      # routes R1000+ are missing from the dimension
ROUTES = make_routes(1000)


def test_probe_tells_inner_from_left_join():
    inner = probe_join(enrich, FACT, ROUTES)
    left = probe_join(enrich_left, FACT, ROUTES)
    assert inner.kind == BILINEAR and inner.key == ("route",) and inner.side_key == ("route",)
    assert left.kind == LEFT


def test_probe_finds_a_renamed_join_key():
    side = ROUTES.rename(columns={"route": "route_id"})
    c = probe_join(lambda a, b: a.merge(b, left_on="route", right_on="route_id"), FACT, side)
    assert c.kind == BILINEAR and c.key == ("route",) and c.side_key == ("route_id",)


@pytest.mark.parametrize("f, kind", [
    (lambda a, b: a[a.route.isin(b.route)], LEFT),                    # semi-join
    (lambda a, b: a.assign(r=b.rate_per_km.mean()), LEFT),            # whole-side statistic
    (lambda a, b: enrich(a, b).assign(z=lambda d: d.est_cost / d.est_cost.sum()), GLOBAL),
])
def test_probe_other_two_input_shapes(f, kind):
    assert probe_join(f, FACT, ROUTES).kind == kind


def _check(stages, raw, routes, p):
    return bag_equal(Table.of(full_run(stages, raw, {"routes": routes})), Table.of(p.output))


@pytest.mark.parametrize("fn, side_mode", [(enrich, "bilinear"), (enrich_left, "full(side)")])
def test_join_pipeline_matches_full_recompute(fn, side_mode):
    stages = [Stage("clean", clean), Stage("enrich", fn, side="routes"), Stage("regions", region_totals)]
    raw = make_shipments(20_000, n_routes=1100, seed=1)
    p = Pipeline(stages, cost_model=False)
    p.run(raw, sides={"routes": ROUTES})
    cur, rt = raw, ROUTES
    for k, frac in [(1, 0), (0, 0.002), (25, 0.002), (0, 0)]:
        rt = change_rates(rt, k, seed=k + 1) if k else rt
        cur = mutate(cur, frac, seed=int(frac * 1e4) + 3) if frac else cur
        rep = p.run(cur, sides={"routes": rt})
        mode = rep.stages[1].mode
        if k:
            assert mode == side_mode
        elif frac:
            assert mode in ("bilinear", "left")
        else:
            assert mode == "skip"
        assert _check(stages, cur, rt, p)


def test_rate_change_touches_only_matching_rows():
    stages = [Stage("enrich", enrich, side="routes")]
    p = Pipeline(stages, cost_model=False)
    p.run(FACT, sides={"routes": ROUTES})
    rt = change_rates(ROUTES, 1, seed=7)
    rep = p.run(FACT, sides={"routes": rt})
    changed = rt.route[rt.rate_per_km != ROUTES.rate_per_km].iloc[0]
    assert rep.stages[0].rows_recomputed == 2 * int((FACT.route == changed).sum())
    assert bag_equal(Table.of(enrich(FACT, rt)), Table.of(p.output))


def test_sides_are_reused_validated_and_saved(tmp_path):
    stages = [Stage("enrich", enrich, side="routes"), Stage("regions", region_totals)]
    p = Pipeline(stages)
    with pytest.raises(ValueError):
        p.run(FACT)                                         # never given
    p.run(FACT, sides={"routes": ROUTES})
    with pytest.raises(ValueError):
        p.run(FACT, sides={"nope": ROUTES})
    assert p.run(FACT).stages[0].mode == "skip"              # not passed: unchanged
    p.save(tmp_path / "s")
    q = Pipeline(stages)
    assert q.load(tmp_path / "s") and "routes" in q.sides
    rt = change_rates(ROUTES, 3, seed=2)
    assert q.run(FACT, sides={"routes": rt}).stages[0].mode == "bilinear"
    assert bag_equal(Table.of(full_run(stages, FACT, {"routes": rt})), Table.of(q.output))
    wider = rt.assign(extra=1)                               # side schema change: rerun and reprobe
    rep = q.run(FACT, sides={"routes": wider})
    assert rep.stages[0].mode == "full" and rep.stages[0].note == "probed"


def test_pickle_state_keeps_side_tables(tmp_path):
    import warnings
    stages = [Stage("enrich", enrich, side="routes")]
    p = Pipeline(stages)
    p.run(FACT, sides={"routes": ROUTES})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        p.save(tmp_path / "s.pkl")
        q = Pipeline(stages)
        assert q.load(tmp_path / "s.pkl")
    assert q.run(FACT).stages[0].mode == "skip"         # the saved side table is reused


def test_cli_probe_and_run_with_side_table(tmp_path, capsys):
    from cleave.cli import main
    pipe = tmp_path / "pipe.py"
    pipe.write_text("from cleave import Stage\n"
                    "def enrich(a, b):\n    return a.merge(b, on='route')\n"
                    "STAGES = [Stage('enrich', enrich, side='routes')]\n")
    FACT.head(5000).to_csv(tmp_path / "f.csv", index=False)
    ROUTES.to_csv(tmp_path / "r.csv", index=False)
    assert main(["probe", "--pipeline", str(pipe), "--input", str(tmp_path / "f.csv"),
                 "--side", f"routes={tmp_path / 'r.csv'}"]) == 0
    assert "bilinear(route=route)" in capsys.readouterr().out
    assert main(["run", "--pipeline", str(pipe), "--input", str(tmp_path / "f.csv"),
                 "--side", f"routes={tmp_path / 'r.csv'}", "--state", str(tmp_path / "st")]) == 0
