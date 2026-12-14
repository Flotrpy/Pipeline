"""Multiset (bag) algebra over pandas DataFrames.

Every table in Cleave is treated as a bag of rows: row order carries no
meaning, duplicates count. Rows are identified by a 64-bit content hash, so
difference, subtraction and equality are vectorised hash operations.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

FLOAT_DECIMALS = 9
_EMPTY_H = np.empty(0, dtype=np.uint64)

try:  # optional fast path: polars hashes rows in native, multithreaded code
    import polars as _pl
except ImportError:  # pragma: no cover
    _pl = None

# Row hashes are only compared within one installation; persisted state
# records this id and re-hashes if it changes (polars hashes are not stable
# across polars versions).
HASH_BACKEND = f"polars-{_pl.__version__}" if _pl is not None else f"pandas-{pd.__version__}"


def _hash_pandas(df: pd.DataFrame, decimals: int) -> np.ndarray:
    cols = {}
    for c in sorted(df.columns, key=str):
        s = df[c]
        if pd.api.types.is_float_dtype(s):
            s = s.round(decimals) + 0.0  # also maps -0.0 to 0.0
        cols[str(c)] = s.reset_index(drop=True)
    return pd.util.hash_pandas_object(pd.DataFrame(cols), index=False, categorize=False).to_numpy()


def _hash_polars(df: pd.DataFrame, decimals: int) -> np.ndarray:
    order = sorted(df.columns, key=str)
    frame = _pl.from_pandas(df[order].reset_index(drop=True).set_axis([str(c) for c in order], axis=1))
    floats = [c for c, t in frame.schema.items() if t.is_float()]
    if floats:
        frame = frame.with_columns([(_pl.col(c).round(decimals) + 0.0).alias(c) for c in floats])
    return frame.hash_rows(seed=0).to_numpy().astype(np.uint64, copy=False)


def row_hashes(df: pd.DataFrame, decimals: int = FLOAT_DECIMALS) -> np.ndarray:
    """Hash each row by content. Column order is ignored, floats are rounded."""
    if len(df) == 0:
        return _EMPTY_H
    if _pl is not None and HASH_BACKEND.startswith("polars"):
        try:
            return _hash_polars(df, decimals)
        except Exception:  # unsupported dtypes (e.g. mixed objects): fall back
            pass
    return _hash_pandas(df, decimals)


@dataclass
class Table:
    """A DataFrame plus the content hash of every row."""

    df: pd.DataFrame
    h: np.ndarray
    _uc: tuple | None = None   # cached (sorted unique hashes, counts)

    def counts(self) -> tuple[np.ndarray, np.ndarray]:
        if self._uc is None:
            self._uc = np.unique(self.h, return_counts=True)
        return self._uc

    @classmethod
    def of(cls, df: pd.DataFrame) -> "Table":
        df = df.reset_index(drop=True)
        return cls(df, row_hashes(df))

    @classmethod
    def empty_like(cls, other: "Table") -> "Table":
        return cls(other.df.iloc[0:0], _EMPTY_H)

    def __len__(self) -> int:
        return len(self.h)

    def take(self, mask: np.ndarray) -> "Table":
        return Table(self.df[mask].reset_index(drop=True), self.h[mask])


def _lookup(u: np.ndarray, c: np.ndarray, h: np.ndarray) -> np.ndarray:
    """Count of each value of h in the sorted-unique table (u, c); 0 if absent."""
    if len(u) == 0:
        return np.zeros(len(h), dtype=np.int64)
    pos = np.clip(np.searchsorted(u, h), 0, len(u) - 1)
    return np.where(u[pos] == h, c[pos], 0)


def _keep_mask(t: "Table | np.ndarray", remove) -> np.ndarray:
    """Mask over t's rows that drops one occurrence per occurrence in `remove`.

    Both arguments may be a Table (sorted counts cached) or a hash array.
    Only hashes that are present in both and duplicated in `t` need an
    occurrence count; everything else is decided by count lookups.
    """
    h = t.h if isinstance(t, Table) else t
    keep = np.ones(len(h), dtype=bool)
    if len(h) == 0 or len(remove) == 0:
        return keep
    ru, rc = remove.counts() if isinstance(remove, Table) else np.unique(remove, return_counts=True)
    avail = _lookup(ru, rc, h)
    hit = np.flatnonzero(avail > 0)
    if len(hit) == 0:
        return keep
    if isinstance(t, Table):
        su, sc = t.counts()
        own = _lookup(su, sc, h[hit])
    else:
        hu, hc = np.unique(h[hit], return_counts=True)
        own = _lookup(hu, hc, h[hit])
    simple = own <= avail[hit]                    # every occurrence is removed
    keep[hit[simple]] = False
    amb = hit[~simple]                            # partially removed duplicates
    if len(amb):
        hh = h[amb]
        order = np.argsort(hh, kind="stable")
        sorted_h = hh[order]
        starts = np.r_[0, np.flatnonzero(sorted_h[1:] != sorted_h[:-1]) + 1]
        run_len = np.diff(np.r_[starts, len(sorted_h)])
        occ_sorted = np.arange(len(sorted_h)) - np.repeat(starts, run_len)
        occ = np.empty(len(hh), dtype=np.int64)
        occ[order] = occ_sorted
        keep[amb] = occ >= avail[amb]
    return keep


def diff(old: Table, new: Table) -> tuple[Table, Table]:
    """Return (inserted, deleted) so that old - deleted + inserted == new."""
    ins = new.take(_keep_mask(new, old))
    dele = old.take(_keep_mask(old, new))
    return ins, dele


def concat(a: Table, b: Table) -> Table:
    if len(a) == 0:
        return b
    if len(b) == 0:
        return a
    return Table(pd.concat([a.df, b.df], ignore_index=True), np.concatenate([a.h, b.h]))


def apply(base: Table, ins: Table, dele: Table) -> tuple[Table, int]:
    """base - dele + ins. Also returns how many rows of `dele` were not found.

    A non-zero miss count means the delta was not consistent with `base`,
    which Cleave treats as a signal to fall back to a full recompute.
    """
    keep = _keep_mask(base, dele)
    removed = int(len(base) - keep.sum())
    missing = len(dele) - removed
    out = base.take(keep) if len(dele) else base
    if len(ins):
        if len(out) == 0:
            out = ins
        else:
            out = Table(pd.concat([out.df, ins.df], ignore_index=True), np.concatenate([out.h, ins.h]))
    return out, missing


def bag_equal(a: Table, b: Table) -> bool:
    if len(a) != len(b):
        return False
    if len(a) == 0:
        return True
    if set(map(str, a.df.columns)) != set(map(str, b.df.columns)):
        return False
    return bool(np.array_equal(np.sort(a.h), np.sort(b.h)))
