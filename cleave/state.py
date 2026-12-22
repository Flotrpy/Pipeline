"""Pipeline state on disk as Parquet tables plus a JSON manifest (v0.3).

Layout of a state directory:
    meta.json          version, stages, certificates, cost observations, probe
                       rates, tracked values, CSV chunk index, table formats
    src.parquet        the stored source (with row hashes and chunk numbers)
    out_<i>.parquet    the stored output of stage i (with row hashes)

Nothing here unpickles anything, so loading a state directory cannot run code.
A table Parquet cannot store (for example a column of mixed Python objects) is
written as a pickle file instead, with a warning; loading it then needs
allow_pickle=True.
"""
from __future__ import annotations

import base64
import json
import os
import pickle
import tempfile
import warnings
from dataclasses import asdict
from pathlib import Path

import numpy as np
import pandas as pd

from .bag import HASH_BACKEND, Table
from .probe import Certificate
from .source import ChunkIndex

FORMAT = 1
_H, _C = "__cleave_hash__", "__cleave_chunk__"


def _write_table(t: Table, path: Path, extra: dict | None = None) -> str:
    df = t.df.copy()
    if any(not isinstance(c, str) for c in df.columns) or _H in df.columns:
        fmt = "pickle"
    else:
        df[_H] = t.h
        for k, v in (extra or {}).items():
            df[k] = v
        try:
            df.to_parquet(path.with_suffix(".parquet"), index=False)
            return "parquet"
        except Exception:
            fmt = "pickle"
    warnings.warn(f"{path.name}: table cannot be stored as Parquet; using pickle", stacklevel=3)
    with open(path.with_suffix(".pkl"), "wb") as fh:
        pickle.dump((t, extra), fh, protocol=pickle.HIGHEST_PROTOCOL)
    return fmt


def _read_table(path: Path, fmt: str, allow_pickle: bool, extras=()):
    if fmt == "pickle":
        if not allow_pickle:
            raise ValueError(f"{path.name} was stored with pickle; load with allow_pickle=True "
                             "only if you trust this state directory")
        with open(path.with_suffix(".pkl"), "rb") as fh:
            t, extra = pickle.load(fh)
        return t, (extra or {})
    df = pd.read_parquet(path.with_suffix(".parquet"))
    h = df.pop(_H).to_numpy(dtype=np.uint64)
    got = {k: df.pop(k).to_numpy() for k in extras if k in df.columns}
    return Table(df, h), got


def save_dir(p, path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(dir=path, prefix=".tmp-"))     # write all, then move into place
    formats = {}
    if p.src is not None:
        extra = {_C: p.chunks.row_chunk} if p.chunks is not None else None
        formats["src"] = _write_table(p.src, tmp / "src", extra)
    for i, t in enumerate(p.outs):
        if t is not None:
            formats[f"out_{i}"] = _write_table(t, tmp / f"out_{i}")
    side_names = sorted(p.sides)
    for j, name in enumerate(side_names):
        formats[f"side_{j}"] = _write_table(p.sides[name], tmp / f"side_{j}")
    certs = []
    for c in p.certs:
        if c is None:
            certs.append(None)
            continue
        d = asdict(c)
        d["key"] = list(c.key) if c.key is not None else None
        d["side_key"] = list(c.side_key) if c.side_key is not None else None
        certs.append(d)
    chunks = None
    if p.chunks is not None:
        chunks = {"header": base64.b64encode(p.chunks.header).decode(), "dtypes": p.chunks.dtypes,
                  "digests": [d.hex() for d in p.chunks.digests], "avg_lines": p.chunks.avg_lines}
    meta = {
        "format": FORMAT, "hash_backend": HASH_BACKEND, "runs": p.runs,
        "stages": [s.name for s in p.stages], "certificates": certs,
        "costs": [list(map(list, c.obs)) for c in p.costs], "dp_rates": p.dp_rates,
        "seen": [{str(k): sorted(v) for k, v in s.items()} for s in p.seen],
        "chunks": chunks, "tables": formats, "sides": side_names,
    }
    (tmp / "meta.json").write_text(json.dumps(meta))
    for f in path.glob("*"):
        if f.is_file() and (f.suffix in (".parquet", ".pkl") or f.name == "meta.json"):
            f.unlink()
    for f in tmp.iterdir():
        os.replace(f, path / f.name)
    tmp.rmdir()


def load_dir(p, path: Path, allow_pickle: bool = False) -> bool:
    mf = path / "meta.json"
    if not mf.exists():
        return False
    meta = json.loads(mf.read_text())
    names = [s.name for s in p.stages]
    if meta.get("format") != FORMAT or meta["stages"] != names:
        warnings.warn(f"state in {path} was saved for stages {meta.get('stages')}, not {names}; "
                      "ignoring it and running in full", stacklevel=3)
        return False
    fmts = meta["tables"]
    src, extra = (_read_table(path / "src", fmts["src"], allow_pickle, (_C,))
                  if "src" in fmts else (None, {}))
    outs = [(_read_table(path / f"out_{i}", fmts[f"out_{i}"], allow_pickle)[0]
             if f"out_{i}" in fmts else None) for i in range(len(names))]
    certs = []
    for d in meta["certificates"]:
        if d is None:
            certs.append(None)
            continue
        d = dict(d)
        d["key"] = tuple(d["key"]) if d["key"] is not None else None
        d["side_key"] = tuple(d["side_key"]) if d.get("side_key") is not None else None
        certs.append(Certificate(**d))
    p.src, p.outs, p.certs, p.runs = src, outs, certs, meta["runs"]
    p.sides = {name: _read_table(path / f"side_{j}", fmts[f"side_{j}"], allow_pickle)[0]
               for j, name in enumerate(meta.get("sides", []))}
    for c, obs in zip(p.costs, meta.get("costs", [])):
        c.obs.extend(tuple(o) for o in obs)
    p.dp_rates = meta.get("dp_rates", p.dp_rates)
    p.seen = [{k: set(v) for k, v in s.items()} for s in meta.get("seen", p.seen)]
    ch = meta.get("chunks")
    if ch is not None and _C in extra:
        p.chunks = ChunkIndex(base64.b64decode(ch["header"]), ch["dtypes"],
                              [bytes.fromhex(x) for x in ch["digests"]],
                              extra[_C].astype(np.int64), ch["avg_lines"])
    else:
        p.chunks = None
    if meta.get("hash_backend") != HASH_BACKEND:        # hashes from another library version
        p.src = Table.of(p.src.df) if p.src is not None else None
        p.outs = [Table.of(t.df) if t is not None else None for t in p.outs]
        p.sides = {k: Table.of(t.df) for k, t in p.sides.items()}
    return True
