import numpy as np
import pandas as pd

from cleave import GLOBAL, KEY, ROW, probe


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
    c = probe(lambda d: d.groupby("grp", as_index=False)["x"].sum(), _data())
    assert c.kind == KEY and c.key == ("grp",)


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
    assert probe(f, _data(), augment=True).kind == KEY       # caught


def test_order_sensitivity_flagged():
    c = probe(lambda d: d.assign(r=d.x.round(1).rank(method="first")), _data())
    assert c.order_sensitive
