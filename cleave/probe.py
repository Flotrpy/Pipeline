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
import re
import types
from dataclasses import dataclass, field
from typing import Callable, Optional

import numpy as np
import pandas as pd

from .bag import Table, bag_equal, concat, row_hashes

ROW, KEY, MERGE, GLOBAL = "row", "key", "merge", "global"
Transform = Callable[[pd.DataFrame], pd.DataFrame]


@dataclass
class Certificate:
    kind: str
    key: Optional[tuple] = None
    fingerprint: str = ""
    checks_run: int = 0
    sample_rows: int = 0
    order_sensitive: bool = False
    combiners: Optional[dict] = None     # MERGE only: output column -> sum|max|min|first
    side_key: Optional[tuple] = None     # two-input stages: the side table's join column
    notes: list = field(default_factory=list)

    def describe(self) -> str:
        if self.kind in ("bilinear", "left"):
            on = f"({self.key[0]}={self.side_key[0]})" if self.key and self.side_key else ""
            return self.kind + on
        if self.kind == KEY:
            return f"key({', '.join(map(str, self.key))})"
        if self.kind == MERGE:
            ops = sorted(set(v.split(":")[0] for v in self.combiners.values() if v != "first"))
            return f"merge({', '.join(map(str, self.key)) or '-'}: {'/'.join(ops) or 'first'})"
        return self.kind

    @property
    def invertible(self) -> bool:
        """MERGE results can absorb deletions: only sums and weighted means can be
        subtracted. A `first` column cannot: if a key's value changes, the stored
        value would win over the new one, so deletions use the key rule instead."""
        return self.kind == MERGE and all(v == "sum" or v.startswith("wmean:")
                                          for v in self.combiners.values())


def fingerprint(f: Callable) -> str:
    """Hash of a function's code and of everything it reaches.

    Follows, recursively: global names the code reads that are functions
    (helpers), nested code objects (lambdas, comprehensions), closure cells,
    and module-level constants such as dicts, strings and compiled regexes.
    Editing a helper therefore changes the fingerprint of every stage that
    calls it. Library modules (pandas, numpy, ...) are not followed.
    """
    h = hashlib.sha256()
    seen: set[int] = set()

    def visit_value(name: str, v, depth: int) -> None:
        if callable(v) and hasattr(v, "__code__"):
            visit_fn(v, depth + 1)
        elif isinstance(v, (int, float, str, bytes, bool, tuple, frozenset, dict, list, set,
                            re.Pattern, type(None))):
            r = repr(v)
            if len(r) <= 100_000:
                h.update(f"{name}={r}".encode())

    def visit_code(code, glb: dict, depth: int) -> None:
        h.update(code.co_code)
        h.update(repr([c for c in code.co_consts if not hasattr(c, "co_code")]).encode())
        h.update(repr(code.co_names).encode())
        for c in code.co_consts:
            if hasattr(c, "co_code"):
                visit_code(c, glb, depth)
        for name in code.co_names:
            if name in glb and not isinstance(glb[name], types.ModuleType):
                visit_value(name, glb[name], depth)

    def visit_fn(fn, depth: int) -> None:
        if id(fn) in seen or depth > 20:
            return
        seen.add(id(fn))
        mod = getattr(fn, "__module__", "") or ""
        if depth > 0 and mod.split(".")[0] in _LIBRARY_MODULES:
            h.update(f"lib:{mod}.{getattr(fn, '__qualname__', '')}".encode())
            return
        visit_code(fn.__code__, getattr(fn, "__globals__", {}), depth)
        for cell in getattr(fn, "__closure__", None) or ():
            try:
                visit_value("<cell>", cell.cell_contents, depth)
            except ValueError:  # empty cell
                pass

    if getattr(f, "__code__", None) is None:
        return hashlib.sha256(repr(f).encode()).hexdigest()[:16]
    visit_fn(f, 0)
    return h.hexdigest()[:16]


_LIBRARY_MODULES = {"pandas", "numpy", "polars", "pyarrow", "builtins", "re", "cleave"}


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


def merge_frames(parts: pd.DataFrame, key: tuple, combiners: dict, columns) -> pd.DataFrame:
    """Combine partial outputs: one row per key value, each column by its combiner.

    Combiners: sum, max, min, first (constant per key), and wmean:<w>, a mean
    weighted by the summed count column w (AVG kept as SUM and COUNT).
    """
    df = parts
    wm = {c: op.split(":", 1)[1] for c, op in combiners.items() if op.startswith("wmean:")}
    if wm:
        df = parts.copy()
        for c, w in wm.items():
            df[c] = df[c] * df[w]
    agg = {c: ("sum" if c in wm else op) for c, op in combiners.items()}
    if key:
        out = df.groupby(list(key), as_index=False, sort=False, dropna=False).agg(agg)
    else:
        out = pd.DataFrame({c: [df[c].iloc[0] if op == "first" else getattr(df[c], op)()]
                            for c, op in agg.items()})
    for c, w in wm.items():
        out[c] = out[c] / out[w]
    return out[list(columns)]


def _candidates(out: pd.DataFrame, c, key: tuple) -> list[str]:
    col = out[c]
    if pd.api.types.is_bool_dtype(col):
        return ["max", "min"]
    if pd.api.types.is_numeric_dtype(col):
        cands = ["sum", "max", "min"]
        if pd.api.types.is_float_dtype(col):   # a mean, weighted by some integer count column
            cands += [f"wmean:{w}" for w in out.columns
                      if w != c and w not in key and pd.api.types.is_integer_dtype(out[w])
                      and not pd.api.types.is_bool_dtype(out[w])]
        return cands
    return ["first"]


def _combine_one(parts: pd.DataFrame, key: tuple, c, op: str):
    if op.startswith("wmean:"):
        w = op.split(":", 1)[1]
        num, den = parts[c] * parts[w], parts[w]
        if key:
            g = list(key)
            return num.groupby([parts[k] for k in g], sort=False, dropna=False).sum() / \
                den.groupby([parts[k] for k in g], sort=False, dropna=False).sum()
        return num.sum() / den.sum()
    if key:
        return parts.groupby(list(key), sort=False, dropna=False)[c].agg(op)
    return parts[c].iloc[0] if op == "first" else getattr(parts[c], op)()


def _same_values(a: pd.Series, b: pd.Series) -> bool:
    if pd.api.types.is_float_dtype(a) or pd.api.types.is_float_dtype(b):
        try:
            return bool(np.allclose(a.to_numpy(float), b.to_numpy(float), rtol=1e-9, atol=1e-12, equal_nan=True))
        except (TypeError, ValueError):
            return False
    return bool((a.to_numpy() == b.to_numpy()).all())


def _find_merge(f: Transform, s: pd.DataFrame, whole: Table, key: tuple,
                rng: np.random.Generator, trials: int, cert: "Certificate") -> Optional[dict]:
    """Search, per output column, for a combiner such that
    f(A + B) == merge(f(A), f(B)) on arbitrary row splits (groups get cut).

    Inspired by merge-operator synthesis for homomorphic aggregations, but
    empirical: candidates are tested on real splits, never derived from code.
    """
    out = whole.df
    if any(k not in out.columns for k in key) or len(out) == 0:
        return None
    if key and out.duplicated(list(key)).any():
        return None
    if not key and len(out) != 1:
        return None
    cols = [c for c in out.columns if c not in key]
    cands = {c: _candidates(out, c, key) for c in cols}
    ref = out.set_index(list(key)) if key else out
    for t in range(trials + 1):
        if t < trials:
            m = rng.random(len(s)) < rng.uniform(0.1, 0.9)
        else:
            m = np.zeros(len(s), dtype=bool)
            m[rng.integers(len(s))] = True
        if m.all() or not m.any():
            m[0] = not m[0]
        a, b = _run(f, s[m]), _run(f, s[~m])
        cert.checks_run += 1
        if a is None or b is None:
            return None
        parts = pd.concat([a.df, b.df], ignore_index=True)
        if any(k not in parts.columns for k in key) or set(parts.columns) != set(out.columns):
            return None
        for c in cols:
            keep = []
            for op in cands[c]:
                try:
                    got = _combine_one(parts, key, c, op)
                except (TypeError, ValueError, KeyError):
                    continue
                if key:
                    if len(got) != len(ref) or not got.index.isin(ref.index).all():
                        return None          # a group appears in a part but not in the whole
                    if _same_values(got.reindex(ref.index), ref[c]):
                        keep.append(op)
                elif _same_values(pd.Series([got]), ref[c].iloc[:1]):
                    keep.append(op)
            if not keep:
                return None
            cands[c] = keep
    comb = {c: cands[c][0] for c in cols}
    # a weight column must itself be combined by sum
    for c, op in list(comb.items()):
        if op.startswith("wmean:") and comb.get(op.split(":", 1)[1]) != "sum":
            return None
    return comb


def probe(
    f: Transform,
    df: pd.DataFrame,
    *,
    sample_rows: int = 4000,
    trials: int = 8,
    max_key_cols: int = 2,
    augment: bool = True,
    merge: bool = True,
    extra: Optional[pd.DataFrame] = None,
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
    if extra is not None and len(extra):     # rows that must be in the sample (e.g. witnesses)
        s = pd.concat([s, extra.reset_index(drop=True)], ignore_index=True)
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
        # factorize row hashes of the key columns: missing values get their own
        # group (pd.factorize would code them -1, which indexes the last group)
        codes = pd.factorize(row_hashes(s[list(key)]))[0]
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
    if merge:
        comb = _find_merge(f, s, whole, found or (), rng, trials, cert)
        if comb is not None:
            cert.kind, cert.key, cert.combiners = MERGE, found or (), comb
    if cert.kind != GLOBAL:
        return cert

    cert.notes.append("no row or key split identity held")
    return cert
