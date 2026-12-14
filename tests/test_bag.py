import numpy as np
import pandas as pd

from cleave.bag import Table, apply, bag_equal, diff


def _rand(n, seed):
    rng = np.random.default_rng(seed)
    return pd.DataFrame({"a": rng.integers(0, 5, n), "b": rng.choice(["x", "y"], n), "c": rng.random(n).round(2)})


def test_diff_apply_roundtrip_with_duplicates():
    for seed in range(30):
        old = _rand(60, seed)
        new = pd.concat([old.sample(frac=0.7, random_state=seed), _rand(20, seed + 100), old.head(5)])
        t_old, t_new = Table.of(old), Table.of(new)
        ins, dele = diff(t_old, t_new)
        out, missing = apply(t_old, ins, dele)
        assert missing == 0
        assert bag_equal(out, t_new)


def test_bag_equal_ignores_order_and_column_order():
    df = _rand(50, 1)
    shuffled = df.sample(frac=1.0, random_state=3)[["c", "a", "b"]]
    assert bag_equal(Table.of(df), Table.of(shuffled))


def test_bag_equal_counts_duplicates():
    df = _rand(10, 2)
    assert not bag_equal(Table.of(df), Table.of(pd.concat([df, df.head(1)])))


def test_apply_reports_missing_rows():
    base = Table.of(_rand(10, 4))
    stranger = Table.of(pd.DataFrame({"a": [99], "b": ["z"], "c": [0.5]}))
    _, missing = apply(base, Table.empty_like(base), stranger)
    assert missing == 1
