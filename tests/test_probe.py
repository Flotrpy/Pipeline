import numpy as np
import pandas as pd

from cleave import GLOBAL, KEY, MERGE, ROW, probe


def _data(n=3000, seed=0):
    rng = np.random.default_rng(seed)
    return pd.DataFrame({
        "id": np.arange(n),
        "grp": rng.integers(0, 50, n).astype(str),
        "cat": rng.integers(0, 4, n),
        "x": rng.random(n).round(4),
    })


def test_row_local():
    c = probe(lambda d: d.assign(y=d.x * 2)[d.x > 0.3], _data())
    assert c.kind == ROW


def test_key_local_finds_group_column():
    c = probe(lambda d: d.groupby("grp", as_index=False)["x"].median(), _data())
    assert c.kind == KEY and c.key == ("grp",)


def test_merge_finds_combiners():
    c = probe(lambda d: d.groupby("grp", as_index=False).agg(n=("x", "size"), s=("x", "sum"),
                                                             hi=("x", "max"), m=("x", "mean")), _data())
    assert c.kind == MERGE and c.key == ("grp",)
    assert c.combiners == {"n": "sum", "s": "sum", "hi": "max", "m": "wmean:n"}
    assert not c.invertible                               # max cannot absorb deletions


def test_merge_global_aggregate():
    c = probe(lambda d: d.assign(one=1).agg({"x": "sum", "one": "sum"}).to_frame().T, _data())
    assert c.kind == MERGE and c.key == () and c.invertible


def test_mean_without_count_is_not_mergeable():
    c = probe(lambda d: d.groupby("grp", as_index=False)["x"].mean(), _data())
    assert c.kind == KEY


def test_global():
    c = probe(lambda d: d.assign(z=d.x - d.x.mean()), _data())
    assert c.kind == GLOBAL


def test_nondeterministic_is_global():
    rng = np.random.default_rng(1)
    c = probe(lambda d: d.assign(r=rng.random(len(d))), _data())
    assert c.kind == GLOBAL


def test_augmentation_exposes_drop_duplicates():
    f = lambda d: d.drop_duplicates()
    assert probe(f, _data(), augment=False).kind == ROW      # the false positive
    assert probe(f, _data(), augment=True).kind in (KEY, MERGE)   # caught (dedup merges by max/first)


def test_order_sensitivity_flagged():
    c = probe(lambda d: d.assign(r=d.x.round(1).rank(method="first")), _data())
    assert c.order_sensitive


def test_fingerprint_follows_helpers_and_constants():
    import types as _t
    from cleave.probe import fingerprint

    def build(helper_src):
        mod = _t.ModuleType("m")
        exec("TABLE = {'st': 'street'}\n" + helper_src +
             "\ndef stage(d):\n    return d.assign(y=d.x.map(helper))\n", mod.__dict__)
        return mod

    a = build("def helper(v):\n    return v * 2")
    b = build("def helper(v):\n    return v * 3")
    c = build("def helper(v):\n    return v * 2")
    assert fingerprint(a.stage) != fingerprint(b.stage)      # helper edited
    assert fingerprint(a.stage) == fingerprint(c.stage)      # same code, same print
    # constants read by the stage itself are hashed too
    m1, m2 = build("def helper(v):\n    return TABLE"), build("def helper(v):\n    return TABLE")
    m2.TABLE["st"] = "st."
    assert fingerprint(m1.stage) != fingerprint(m2.stage)


def test_missing_key_values_get_their_own_group():
    rng = np.random.default_rng(0)
    d = pd.DataFrame({"k": ["a"] * 50 + [None] * 50, "x": rng.random(100)})
    assert probe(lambda t: t.assign(m=t.x.sum()), d).kind == GLOBAL
