"""Delta-propagating pipeline driven by probe certificates."""
from __future__ import annotations

import pickle
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional

import numpy as np
import pandas as pd

from .bag import HASH_BACKEND, Table, apply, bag_equal, diff, row_hashes
from .probe import GLOBAL, KEY, ROW, Certificate, fingerprint, probe


@dataclass
class Stage:
    name: str
    fn: Callable[[pd.DataFrame], pd.DataFrame]
    kind: Optional[str] = None        # force a class instead of probing
    key: Optional[tuple] = None


@dataclass
class StageReport:
    name: str
    certificate: str
    mode: str                 # full | row | key | global | skip | fallback
    delta_in: int = 0
    delta_out: int = 0
    rows_recomputed: int = 0
    seconds: float = 0.0
    audited: bool = False
    audit_ok: Optional[bool] = None
    note: str = ""


@dataclass
class RunReport:
    run: int
    source_delta: int
    seconds: float
    stages: list = field(default_factory=list)

    def summary(self) -> str:
        lines = [f"run {self.run}: source delta {self.source_delta} rows, {self.seconds:.3f}s"]
        for s in self.stages:
            audit = "" if not s.audited else f" audit={'ok' if s.audit_ok else 'MISMATCH'}"
            lines.append(
                f"  {s.name:<14} {s.certificate:<18} mode={s.mode:<8} "
                f"in={s.delta_in:<8} out={s.delta_out:<8} recomputed={s.rows_recomputed:<8} "
                f"{s.seconds:.3f}s{audit} {s.note}".rstrip()
            )
        return "\n".join(lines)


def _key_mask(df: pd.DataFrame, key: tuple, changed: pd.DataFrame) -> np.ndarray:
    if len(key) == 1:
        return df[key[0]].isin(changed[key[0]].unique()).to_numpy()
    return np.isin(row_hashes(df[list(key)]), np.unique(row_hashes(changed)))


class Pipeline:
    """Runs stages in order; after the first run, only changes flow through.

    audit_rate: probability, per stage per incremental run, of also running
    the full transform and comparing. A mismatch demotes the stage to GLOBAL
    and the full result is used, so a wrong certificate cannot persist
    silently once it is audited.
    """

    def __init__(self, stages: list[Stage], *, audit_rate: float = 0.0, seed: int = 0,
                 probe_kwargs: Optional[dict] = None):
        self.stages = stages
        self.audit_rate = audit_rate
        self.rng = np.random.default_rng(seed)
        self.probe_kwargs = probe_kwargs or {}
        self.certs: list[Optional[Certificate]] = [None] * len(stages)
        self.outs: list[Optional[Table]] = [None] * len(stages)
        self.src: Optional[Table] = None
        self.runs = 0

    # ---------------------------------------------------------------- state
    def save(self, path: str | Path) -> None:
        state = {"certs": self.certs, "outs": self.outs, "src": self.src, "runs": self.runs,
                 "hash_backend": HASH_BACKEND}
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with open(path, "wb") as fh:
            pickle.dump(state, fh, protocol=pickle.HIGHEST_PROTOCOL)

    def load(self, path: str | Path) -> bool:
        p = Path(path)
        if not p.exists():
            return False
        with open(p, "rb") as fh:
            state = pickle.load(fh)
        self.certs, self.outs, self.src, self.runs = state["certs"], state["outs"], state["src"], state["runs"]
        if state.get("hash_backend") != HASH_BACKEND:   # hashes from another library version
            self.src = Table.of(self.src.df) if self.src is not None else None
            self.outs = [Table.of(t.df) if t is not None else None for t in self.outs]
        return True

    @property
    def output(self) -> pd.DataFrame:
        return self.outs[-1].df

    # ---------------------------------------------------------------- run
    def _certify(self, i: int, inp: pd.DataFrame) -> Certificate:
        st = self.stages[i]
        if st.kind is not None:
            return Certificate(st.kind, key=st.key, fingerprint=fingerprint(st.fn), notes=["declared"])
        return probe(st.fn, inp, **self.probe_kwargs)

    def run(self, source: pd.DataFrame) -> RunReport:
        t0 = time.perf_counter()
        src_new = Table.of(source)
        first = self.src is None
        if not first:
            ins, dele = diff(self.src, src_new)
        else:
            ins = dele = None
        report = RunReport(self.runs, -1 if first else len(ins) + len(dele), 0.0)

        inp_old, inp_new = self.src, src_new
        for i, st in enumerate(self.stages):
            ts = time.perf_counter()
            cert = self.certs[i]
            stale = cert is None or cert.fingerprint != fingerprint(st.fn)
            if first or stale or self.outs[i] is None:
                out = Table.of(st.fn(inp_new.df))
                if stale:
                    cert = self.certs[i] = self._certify(i, inp_new.df)
                old_out = self.outs[i]
                if old_out is not None:
                    ins, dele = diff(old_out, out)
                self.outs[i] = out
                report.stages.append(StageReport(st.name, cert.describe(), "full",
                                                 rows_recomputed=len(inp_new),
                                                 seconds=time.perf_counter() - ts,
                                                 note="probed" if stale else ""))
                inp_old, inp_new = old_out, out
                continue

            rep = StageReport(st.name, cert.describe(), cert.kind, delta_in=len(ins) + len(dele))
            old_out = self.outs[i]
            if len(ins) == 0 and len(dele) == 0:
                rep.mode = "skip"
                report.stages.append(rep)
                inp_old, inp_new = old_out, old_out
                continue

            new_out, out_ins, out_del = self._incremental(st, cert, inp_old, inp_new, ins, dele, old_out, rep)

            if self.audit_rate > 0 and self.rng.random() < self.audit_rate and cert.kind != GLOBAL:
                rep.audited = True
                full = Table.of(st.fn(inp_new.df))
                rep.audit_ok = bag_equal(full, new_out)
                if not rep.audit_ok:
                    cert.notes.append(f"demoted from {cert.describe()} by audit at run {self.runs}")
                    cert.kind, cert.key = GLOBAL, None
                    new_out = full
                    out_ins, out_del = diff(old_out, full)

            self.outs[i] = new_out
            rep.delta_out = len(out_ins) + len(out_del)
            rep.seconds = time.perf_counter() - ts
            report.stages.append(rep)
            ins, dele = out_ins, out_del
            inp_old, inp_new = old_out, new_out

        self.src = src_new
        self.runs += 1
        report.seconds = time.perf_counter() - t0
        return report

    def _incremental(self, st, cert, inp_old, inp_new, ins, dele, old_out, rep):
        f = st.fn
        if cert.kind == ROW:
            oi = Table.of(f(ins.df)) if len(ins) else Table.empty_like(old_out)
            od = Table.of(f(dele.df)) if len(dele) else Table.empty_like(old_out)
            rep.rows_recomputed = len(ins) + len(dele)
        elif cert.kind == KEY:
            changed = pd.concat([ins.df[list(cert.key)], dele.df[list(cert.key)]], ignore_index=True)
            old_k = inp_old.df[_key_mask(inp_old.df, cert.key, changed)]
            new_k = inp_new.df[_key_mask(inp_new.df, cert.key, changed)]
            oi = Table.of(f(new_k.reset_index(drop=True))) if len(new_k) else Table.empty_like(old_out)
            od = Table.of(f(old_k.reset_index(drop=True))) if len(old_k) else Table.empty_like(old_out)
            rep.rows_recomputed = len(old_k) + len(new_k)
        else:
            full = Table.of(f(inp_new.df))
            rep.rows_recomputed = len(inp_new)
            out_ins, out_del = diff(old_out, full)
            return full, out_ins, out_del

        # net delta: rows recomputed identically cancel out
        out_ins, out_del = diff(od, oi)
        new_out, missing = apply(old_out, out_ins, out_del)
        if missing:
            rep.mode = "fallback"
            rep.note = f"{missing} delta rows not found in stored output"
            full = Table.of(f(inp_new.df))
            out_ins, out_del = diff(old_out, full)
            return full, out_ins, out_del
        return new_out, out_ins, out_del


def full_run(stages: list[Stage], source: pd.DataFrame) -> pd.DataFrame:
    """Baseline: recompute every stage from scratch."""
    df = source
    for st in stages:
        df = st.fn(df)
    return df
