"""v0.3: chunked CSV change detection, known-change input, schema changes,
Parquet state, run log, adaptive delta probing."""
import json

import numpy as np
import pandas as pd

from cleave import Pipeline, Stage, Table, bag_equal, full_run
from examples.logistics import clean, cost_share, make_shipments, mutate, route_stats, route_totals

STAGES = [Stage("clean", clean), Stage("route_stats", route_stats), Stage("cost_share", cost_share)]


def _same(stages, df, p):
    return bag_equal(Table.of(full_run(stages, df)), Table.of(p.output))


def test_run_file_matches_full_recompute(tmp_path):
    f = tmp_path / "export.csv"
    df = make_shipments(30_000, n_routes=300)
    df.to_csv(f, index=False)
    p = Pipeline(STAGES)
    assert p.run_file(f).source_mode == "full"
    cur = df
    for i, (frac, app) in enumerate([(0.0005, False), (0.01, True), (0.05, False), (0.0, False)]):
        cur = mutate(cur, frac, seed=i + 1, append_only=app) if frac else cur
        cur.to_csv(f, index=False)
        rep = p.run_file(f)
        assert rep.source_mode in ("chunks", "chunks-full")
        if frac and frac < 0.01:
            assert rep.chunks_parsed < rep.chunks_total / 4      # most of the file was skipped
        assert _same(STAGES, pd.read_csv(f), p)
    assert rep.chunks_parsed == 0 and [s.mode for s in rep.stages] == ["skip"] * 3


def test_run_file_falls_back_on_quoted_newlines(tmp_path):
    f = tmp_path / "q.csv"
    pd.DataFrame({"a": ["x\ny", "z"], "b": [1, 2]}).to_csv(f, index=False)
    p = Pipeline([Stage("s", lambda d: d.assign(c=d.b * 2))])
    rep = p.run_file(f)
    assert "chunking unsupported" in rep.note and len(p.output) == 2


def test_run_changes_matches_full_and_rejects_unknown_deletes():
    df = make_shipments(20_000, n_routes=200)
    p = Pipeline(STAGES)
    p.run(df)
    new = make_shipments(50, n_routes=200, seed=5).assign(shipment_id=lambda d: d.shipment_id + 10**7)
    gone = df.iloc[:30]
    rep = p.run_changes(new, gone)
    assert rep.source_mode == "changes" and rep.source_delta == 80
    cur = pd.concat([df.iloc[30:], new], ignore_index=True)
    assert _same(STAGES, cur, p)
    try:
        p.run_changes(new.iloc[:0], new.iloc[:1].assign(shipment_id=-1))
        raise AssertionError("expected ValueError")
    except ValueError:
        pass


def test_schema_change_triggers_full_run():
    df = make_shipments(5_000, n_routes=50)
    p = Pipeline([Stage("s", lambda d: d[d.weight_kg > 0])])
    p.run(df)
    rep = p.run(df.assign(extra=1))
    assert "schema changed" in rep.note and rep.stages[0].mode == "full"
    assert "extra" in p.output.columns


def test_parquet_state_round_trip_and_log(tmp_path):
    f, state = tmp_path / "e.csv", tmp_path / "state"
    stages = [Stage("clean", clean), Stage("totals", route_totals)]
    df = make_shipments(20_000, n_routes=200)
    df.to_csv(f, index=False)
    p = Pipeline(stages, log_path=state / "runs.jsonl")
    p.run_file(f)
    p.save(state)
    assert not list(state.glob("*.pkl")) and (state / "meta.json").exists()
    q = Pipeline(stages, log_path=state / "runs.jsonl")
    assert q.load(state)
    assert [c.describe() for c in q.certs] == [c.describe() for c in p.certs]
    cur = mutate(df, 0.002, seed=3)
    cur.to_csv(f, index=False)
    rep = q.run_file(f)
    assert rep.source_mode == "chunks"                 # chunk index survived the reload
    assert bag_equal(Table.of(full_run(stages, pd.read_csv(f))), Table.of(q.output)) or \
        __import__("cleave.pipeline").pipeline._close(Table.of(full_run(stages, pd.read_csv(f))), Table.of(q.output))
    log = [json.loads(x) for x in (state / "runs.jsonl").read_text().splitlines()]
    assert [r["source_mode"] for r in log] == ["full", "chunks"]
    assert not Pipeline([Stage("other", clean)]).load(state)


def test_adaptive_probe_forced_by_new_values():
    """Probes thin out after clean passes, but a never-seen value forces one."""
    base = clean(make_shipments(20_000, n_routes=200, seed=11)).assign(version=1)
    f = lambda d: d.sort_values(["shipment_id", "version"]).drop_duplicates("shipment_id", keep="last")  # noqa: E731
    p = Pipeline([Stage("latest", f)], seed=0)
    p.run(base)
    assert p.certs[0].kind == "merge"                 # fooled: every version is 1
    rng = np.random.default_rng(0)
    cur, nid = base, int(base.shipment_id.max()) + 1
    for r in range(1, 7):
        new = base.iloc[rng.choice(len(base), 100)].assign(shipment_id=np.arange(nid, nid + 100))
        nid += 100
        parts = [cur, new]
        if r == 6:                                     # corrections arrive after the rate decayed
            parts.append(base.iloc[:20].assign(version=2, cost_usd=1.0))
        cur = pd.concat(parts, ignore_index=True)
        rep = p.run(cur)
    s = rep.stages[0]
    assert p.dp_rates[0] < 1.0 or s.mode == "reprobed"
    assert s.delta_probe_ok is False and "new values" in s.note
    assert bag_equal(Table.of(f(cur)), Table.of(p.output))
