"""Two-input stages (v0.4): split probing for f(main, side).

A join-like transform takes the pipeline's main table A and a side table B
(a dimension such as a route list or a rate card). Cleave tests three bag
identities on samples of the real inputs, without reading f:

  left-linear     f(A1 + A2, B) == f(A1, B) + f(A2, B)        random splits of A
  right-linear    f(A, B1 + B2) == f(A, B1) + f(A, B2)        random splits of B
  co-keyed (a,b)  f(A, B) == f(A|K, B|K) + f(A|~K, B|~K)      splits of the key values,
                                                              applied to column a of A
                                                              and column b of B together

Classes, finest first:
  BILINEAR  left- and right-linear. Changes on either side are refreshed from the
            deltas alone: f(A',B') = f(A,B) - f(DA,B) + f(IA,B) - f(A',DB) + f(A',IB).
            With a co-key the second argument of each term shrinks to the matching keys.
  LEFT      left-linear only. Changes to A are refreshed from deltas; any change to
            B reruns the stage. An inner join is BILINEAR; a left join is LEFT,
            because splitting B emits A's unmatched rows once per part.
  GLOBAL    neither.
"""
from __future__ import annotations

from typing import Callable, Optional

import numpy as np
import pandas as pd

from .bag import Table, bag_equal, concat
from .probe import GLOBAL, Certificate, fingerprint

BILINEAR, LEFT = "bilinear", "left"
JoinFn = Callable[[pd.DataFrame, pd.DataFrame], pd.DataFrame]


def _run2(f: JoinFn, a: pd.DataFrame, b: pd.DataFrame) -> Optional[Table]:
    try:
        out = f(a.reset_index(drop=True), b.reset_index(drop=True))
    except Exception:
        return None
    return Table.of(out) if isinstance(out, pd.DataFrame) else None


def _parts_equal(f, whole: Table, parts) -> bool:
    acc = None
    for a, b in parts:
        t = _run2(f, a, b)
        if t is None:
            return False
        acc = t if acc is None else concat(acc, t)
    return acc is not None and bag_equal(acc, whole)


def _augment(df: pd.DataFrame, rng) -> pd.DataFrame:
    if len(df) < 2:
        return df
    extra = df.iloc[rng.choice(len(df), max(1, len(df) // 10), replace=True)]
    out = pd.concat([df, extra], ignore_index=True)
    return out.iloc[rng.permutation(len(out))].reset_index(drop=True)


def _key_pairs(a: pd.DataFrame, b: pd.DataFrame, max_pairs: int = 12) -> list[tuple]:
    """Candidate (column of A, column of B) join keys: same-named columns, then
    pairs whose B values mostly occur in A (handles renamed keys)."""
    out = []
    for cb in b.columns:
        try:
            vb = pd.unique(b[cb])
        except TypeError:
            continue
        if len(vb) < 2:
            continue
        for ca in a.columns:
            if a[ca].dtype.kind != b[cb].dtype.kind and not (a[ca].dtype == object or b[cb].dtype == object):
                continue
            try:
                va = set(pd.unique(a[ca]))
            except TypeError:
                continue
            if len(va) < 2:
                continue
            overlap = sum(v in va for v in vb) / len(vb)
            if ca == cb or overlap >= 0.5:
                out.append((ca == cb, overlap, len(va), ca, cb))
    out.sort(key=lambda t: (-t[0], -t[1], -t[2]))
    return [(ca, cb) for *_, ca, cb in out[:max_pairs]]


def probe_join(f: JoinFn, main: pd.DataFrame, side: pd.DataFrame, *, sample_rows: int = 4000,
               side_rows: int = 20000, trials: int = 8, augment: bool = True, seed: int = 0) -> Certificate:
    rng = np.random.default_rng(seed)
    A = main.reset_index(drop=True)
    if len(A) > sample_rows:
        A = A.iloc[rng.choice(len(A), sample_rows, replace=False)].reset_index(drop=True)
    B = side.reset_index(drop=True)
    if len(B) > side_rows:
        B = B.iloc[rng.choice(len(B), side_rows, replace=False)].reset_index(drop=True)
    if augment:
        A, B = _augment(A, rng), _augment(B, rng)
    cert = Certificate(GLOBAL, fingerprint=fingerprint(f), sample_rows=len(A))
    if len(A) < 2 or len(B) < 2:
        cert.notes.append("sample too small to probe")
        return cert
    whole, again = _run2(f, A, B), _run2(f, A, B)
    cert.checks_run += 2
    if whole is None or again is None or not bag_equal(whole, again):
        cert.notes.append("not deterministic or failed on sample")
        return cert
    shuffled = _run2(f, A.iloc[rng.permutation(len(A))], B.iloc[rng.permutation(len(B))])
    cert.checks_run += 1
    if shuffled is None or not bag_equal(whole, shuffled):
        cert.order_sensitive = True
        cert.notes.append("output depends on input row order")

    def masks(n):
        ms = []
        for _ in range(trials):
            m = rng.random(n) < rng.uniform(0.1, 0.9)
            if m.all() or not m.any():
                m[0] = not m[0]
            ms.append(m)
        e = np.zeros(n, dtype=bool)
        e[rng.integers(n)] = True
        return ms + [e]

    left = all(_parts_equal(f, whole, [(A[m], B), (A[~m], B)]) for m in masks(len(A)))
    cert.checks_run += trials + 1
    if not left:
        cert.notes.append("not linear in the main input")
        return cert
    right = all(_parts_equal(f, whole, [(A, B[m]), (A, B[~m])]) for m in masks(len(B)))
    cert.checks_run += trials + 1
    cert.kind = BILINEAR if right else LEFT
    if not right:
        cert.notes.append("not linear in the side input: side changes rerun the stage")

    for ca, cb in _key_pairs(A, B):
        vals = pd.unique(pd.concat([A[ca].astype(object), B[cb].astype(object)], ignore_index=True))
        ok = True
        for _ in range(trials):
            pick = set(vals[rng.random(len(vals)) < rng.uniform(0.2, 0.8)])
            ma, mb = A[ca].isin(pick).to_numpy(), B[cb].isin(pick).to_numpy()
            cert.checks_run += 1
            if not _parts_equal(f, whole, [(A[ma], B[mb]), (A[~ma], B[~mb])]):
                ok = False
                break
        if ok:
            cert.key, cert.side_key = (ca,), (cb,)
            break
    return cert
