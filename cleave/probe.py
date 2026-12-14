"""Split probing: infer how a black-box transform can be refreshed.

A transform f maps a table to a table. Cleave never reads f's code. It runs
f on random splits of a sample of real input and checks bag identities:

  ROW     f(A + B) == f(A) + f(B)   for arbitrary row splits
  KEY(k)  f(A + B) == f(A) + f(B)   for splits that keep every value of k whole
  GLOBAL  neither identity held, or f is not deterministic

The result is a Certificate. It is evidence, not proof: the pipeline keeps
an audit that can demote a certificate when a full recompute disagrees.
"""
from __future__ import annotations

import hashlib
import itertools
from dataclasses import dataclass, field
from typing import Callable, Optional

import numpy as np
import pandas as pd

from .bag import Table, bag_equal, concat

ROW, KEY, GLOBAL = "row", "key", "global"
Transform = Callable[[pd.DataFrame], pd.DataFrame]


@dataclass
class Certificate:
    kind: str
    key: Optional[tuple] = None
    fingerprint: str = ""
    checks_run: int = 0
    sample_rows: int = 0
    order_sensitive: bool = False
    notes: list = field(default_factory=list)

    def describe(self) -> str:
        if self.kind == KEY:
            return f"key({', '.join(map(str, self.key))})"
        return self.kind


def fingerprint(f: Callable) -> str:
    """Hash of a function's bytecode and constants; changes when its code does."""
    code = getattr(f, "__code__", None)
    if code is None:
        return hashlib.sha256(repr(f).encode()).hexdigest()[:16]
    parts = [code.co_code, repr(code.co_consts).encode(), repr(code.co_names).encode()]
    return hashlib.sha256(b"|".join(parts)).hexdigest()[:16]


def _run(f: Transform, df: pd.DataFrame) -> Optional[Table]:
    try:
        out = f(df.reset_index(drop=True))
    except Exception:
        return None
    if not isinstance(out, pd.DataFrame):
        return None
    return Table.of(out)


def _split_holds(f: Transform, s: pd.DataFrame, whole: Table, mask: np.ndarray) -> bool:
    a, b = _run(f, s[mask]), _run(f, s[~mask])
    if a is None or b is None:
        return False
    return bag_equal(concat(a, b), whole)


def _singles(s: pd.DataFrame) -> list[tuple[int, str]]:
    out = []
    for c in s.columns:
        try:
            n = s[c].nunique(dropna=False)
        except TypeError:  # unhashable cells
            continue
        if 2 <= n < len(s):
            out.append((n, c))
    out.sort(key=lambda t: -t[0])  # finest first
    return out


def _nkeys(s: pd.DataFrame, key: tuple) -> int:
    return len(s[list(key)].drop_duplicates())


def probe(
    f: Transform,
    df: pd.DataFrame,
    *,
    sample_rows: int = 4000,
    trials: int = 8,
    max_key_cols: int = 2,
    augment: bool = True,
    seed: int = 0,
) -> Certificate:
    """Classify f using a sample of its real input `df`.

    augment=True appends re-sampled copies of existing rows to the probe
    sample so that duplicate-sensitive transforms are exposed even when the
    sample itself has no duplicates (see docs/design.md, "probe augmentation").
    """
    rng = np.random.default_rng(seed)
    s = df.reset_index(drop=True)
    if len(s) > sample_rows:
        s = s.iloc[rng.choice(len(s), sample_rows, replace=False)].reset_index(drop=True)
    if augment and len(s) >= 2:
        extra = s.iloc[rng.choice(len(s), max(1, len(s) // 10), replace=True)]
        s = pd.concat([s, extra], ignore_index=True)
        s = s.iloc[rng.permutation(len(s))].reset_index(drop=True)

    cert = Certificate(GLOBAL, fingerprint=fingerprint(f), sample_rows=len(s))
    if len(s) < 2:
        cert.notes.append("sample too small to probe")
        return cert

    whole = _run(f, s)
    again = _run(f, s)
    cert.checks_run += 2
    if whole is None or again is None or not bag_equal(whole, again):
        cert.notes.append("not deterministic or failed on sample")
        return cert

    # Cleave treats tables as bags. A transform whose output depends on input
    # row order (e.g. rank(method="first"), drop_duplicates(keep="first") on a
    # subset, cumsum without a sort) is still run, but flagged.
    shuffled = _run(f, s.iloc[rng.permutation(len(s))])
    cert.checks_run += 1
    if shuffled is None or not bag_equal(whole, shuffled):
        cert.order_sensitive = True
        cert.notes.append("output depends on input row order; results match a full run only up to row order")

    # ROW: arbitrary splits, including a single-row edge split
    ok = True
    masks = []
    for _ in range(trials):
        p = rng.uniform(0.1, 0.9)
        m = rng.random(len(s)) < p
        if m.all() or not m.any():
            m[0] = not m[0]
        masks.append(m)
    edge = np.zeros(len(s), dtype=bool)
    edge[rng.integers(len(s))] = True
    masks.append(edge)
    for m in masks:
        cert.checks_run += 1
        if not _split_holds(f, s, whole, m):
            ok = False
            break
    if ok:
        cert.kind = ROW
        return cert

    # KEY: splits that keep every key group whole.
    def key_holds(key: tuple) -> bool:
        codes = (pd.MultiIndex.from_frame(s[list(key)]).factorize()[0] if len(key) > 1
                 else pd.factorize(s[key[0]])[0])
        ngroups = codes.max() + 1
        for _ in range(trials):
            side = rng.random(ngroups) < rng.uniform(0.2, 0.8)
            if side.all() or not side.any():
                side[0] = not side[0]
            cert.checks_run += 1
            if not _split_holds(f, s, whole, side[codes]):
                return False
        return True

    singles = _singles(s)
    found = None
    for _, c in singles:                      # finest single column first
        if key_holds((c,)):
            found = (c,)
            break
    if found is not None and max_key_cols >= 2:
        # refinement: a finer valid key must contain the passing one
        base_n = _nkeys(s, found)
        refs = [(_nkeys(s, (found[0], c)), (found[0], c)) for _, c in singles if c != found[0]]
        refs = sorted([r for r in refs if base_n < r[0] < len(s)], key=lambda r: -r[0])
        for _, key in refs:
            if key_holds(key):
                found = key
                break
    elif found is None and max_key_cols >= 2:
        # no single column works: try pairs of low-cardinality columns
        low = [c for n, c in singles if n <= len(s) // 2][:8]
        pairs = sorted(((_nkeys(s, k), k) for k in itertools.combinations(low, 2)), key=lambda r: -r[0])
        for n, key in pairs:
            if n < len(s) and key_holds(key):
                found = key
                break
    if found is not None:
        cert.kind, cert.key = KEY, found
        return cert

    cert.notes.append("no row or key split identity held")
    return cert
