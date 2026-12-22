"""Delta-propagating pipeline driven by probe certificates."""
from __future__ import annotations

import json
import pickle
import time
import warnings
from datetime import datetime
from collections import deque
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Callable, Optional

import numpy as np
import pandas as pd

from .bag import HASH_BACKEND, Table, apply, bag_equal, diff, row_hashes
from .probe import GLOBAL, KEY, MERGE, ROW, Certificate, fingerprint, merge_frames, probe
from .join import BILINEAR, LEFT, probe_join
from .source import ChunkIndex, scan_csv


@dataclass
class Stage:
    name: str
    fn: Callable[[pd.DataFrame], pd.DataFrame]
    kind: Optional[str] = None        # force a class instead of probing
    key: Optional[tuple] = None
    combiners: Optional[dict] = None  # with kind="merge"
    side: Optional[str] = None        # v0.4: name of a side table; fn is then fn(main, side)


@dataclass
class StageReport:
    name: str
    certificate: str
    mode: str          # full | row | key | merge | global | skip | fallback | full(cost) | reprobed
    delta_in: int = 0
    delta_out: int = 0
    rows_recomputed: int = 0
    seconds: float = 0.0
    audited: bool = False
    audit_ok: Optional[bool] = None
    delta_probe_ok: Optional[bool] = None
    delta_probe_seconds: float = 0.0
    note: str = ""


@dataclass
class RunReport:
    run: int
    source_delta: int
    seconds: float
    stages: list = field(default_factory=list)
    source_mode: str = ""        # full | hash | chunks | changes
    source_seconds: float = 0.0  # time spent finding the change in the source
    chunks_total: int = 0
    chunks_parsed: int = 0
    note: str = ""

    def to_dict(self) -> dict:
        d = asdict(self)
        d["at"] = datetime.now().astimezone().isoformat(timespec="seconds")
        return d

    def summary(self) -> str:
        src = f" via {self.source_mode} {self.source_seconds:.3f}s" if self.source_mode else ""
        chunks = f", parsed {self.chunks_parsed}/{self.chunks_total} chunks" if self.chunks_total else ""
        what = "first run" if self.source_delta < 0 else f"source delta {self.source_delta} rows"
        lines = [f"run {self.run}: {what}{src}{chunks}, {self.seconds:.3f}s"
                 + (f" ({self.note})" if self.note else "")]
        for s in self.stages:
            audit = "" if not s.audited else f" audit={'ok' if s.audit_ok else 'MISMATCH'}"
            dp = "" if s.delta_probe_ok is None else f" dprobe={'ok' if s.delta_probe_ok else 'VIOLATION'}"
            lines.append(
                f"  {s.name:<14} {s.certificate:<26} mode={s.mode:<10} "
                f"in={s.delta_in:<8} out={s.delta_out:<8} recomputed={s.rows_recomputed:<8} "
                f"{s.seconds:.3f}s{audit}{dp} {s.note}".rstrip()
            )
        return "\n".join(lines)


def _key_mask(df: pd.DataFrame, key: tuple, changed: pd.DataFrame) -> np.ndarray:
    if len(key) == 1:
        return df[key[0]].isin(changed[key[0]].unique()).to_numpy()
    return np.isin(row_hashes(df[list(key)]), np.unique(row_hashes(changed)))


try:
    import polars as _pl
except ImportError:  # pragma: no cover
    _pl = None


def _shared_value_rows(old: pd.DataFrame, X: pd.DataFrame):
    """For each column, positions of rows in `old` whose value appears in X's column."""
    if _pl is not None:
        try:
            pold = _pl.from_pandas(old.reset_index(drop=True))
            px = _pl.from_pandas(X.reset_index(drop=True))
            for c in X.columns:
                yield c, np.flatnonzero(pold[str(c)].is_in(px[str(c)].unique().to_list()).to_numpy())
            return
        except Exception:
            pass
    for c in X.columns:
        try:
            yield c, np.flatnonzero(old[c].isin(X[c].unique()).to_numpy())
        except TypeError:
            continue


def _close(a: Table, b: Table, decimals: int = 6) -> bool:
    """Bag equality after rounding floats to `decimals` (absorbs float drift)."""
    if len(a) != len(b):
        return False
    if len(a) == 0:
        return True
    return bool(np.array_equal(np.sort(row_hashes(a.df, decimals)), np.sort(row_hashes(b.df, decimals))))


class CostModel:
    """Per-stage linear cost of calling a black-box transform: t = c0 + r * rows.

    Fitted by least squares on the most recent observed calls (full and
    partial). Enzyme grounds its cost model in profiles of past refreshes;
    with no query plan to cost, Cleave can only use the calls themselves.
    """

    def __init__(self, window: int = 32):
        self.obs: deque = deque(maxlen=window)

    def observe(self, rows: int, seconds: float) -> None:
        if rows > 0:
            self.obs.append((rows, seconds))

    def params(self) -> tuple[float, float]:
        if not self.obs:
            return 0.0, 0.0
        n = np.array([o[0] for o in self.obs], float)
        t = np.array([o[1] for o in self.obs], float)
        if len(set(n)) < 2:
            return 0.0, float(t.sum() / n.sum())
        A = np.vstack([np.ones_like(n), n]).T
        c0, r = np.linalg.lstsq(A, t, rcond=None)[0]
        if r <= 0:                       # noisy fit: fall back to the average rate
            return 0.0, float(t.sum() / n.sum())
        return max(float(c0), 0.0), float(r)

    def estimate(self, calls: int, rows: int) -> float:
        c0, r = self.params()
        return calls * c0 + r * rows


class Pipeline:
    """Runs stages in order; after the first run, only changes flow through.

    audit_rate:  probability, per non-global stage per incremental run, of a
                 full recompute that is compared with the incremental result.
                 A mismatch demotes the stage to GLOBAL; a difference only in
                 float rounding re-bases the stored output instead.
    cost_model:  before refreshing a stage incrementally, compare the learned
                 cost of the incremental work with a full recompute.
    delta_probe: re-test a stage's identity on rows that just arrived plus
                 stored rows that share a value with them. A probability per
                 incremental stage refresh, or "adaptive" (v0.3): start at 1,
                 halve after each clean probe down to `delta_probe_floor`, and
                 force a probe whenever arriving rows carry a value never seen
                 in a low-cardinality column of the stage's input.
    log_path:    if set, every run appends one JSON line (RunReport.to_dict()).
    """

    def __init__(self, stages: list[Stage], *, audit_rate: float = 0.0, seed: int = 0,
                 probe_kwargs: Optional[dict] = None, cost_model: bool = True,
                 delta_probe: float | bool | str = "adaptive", delta_probe_rows: int = 64,
                 delta_probe_floor: float = 0.1, log_path: Optional[str | Path] = None):
        self.stages = stages
        self.audit_rate = audit_rate
        self.rng = np.random.default_rng(seed)
        self.probe_kwargs = probe_kwargs or {}
        self.use_cost_model = cost_model
        self.adaptive = delta_probe == "adaptive"
        self.delta_probe_rate = 1.0 if self.adaptive else float(delta_probe)
        self.delta_probe_rows = delta_probe_rows
        self.delta_probe_floor = delta_probe_floor
        self.log_path = Path(log_path) if log_path else None
        self.certs: list[Optional[Certificate]] = [None] * len(stages)
        self.outs: list[Optional[Table]] = [None] * len(stages)
        self.costs = [CostModel() for _ in stages]
        self.dp_rates = [1.0] * len(stages)
        self.seen: list[dict] = [{} for _ in stages]     # stage -> column -> set of str values
        self.src: Optional[Table] = None
        self.sides: dict = {}                          # side table name -> stored Table
        self.chunks: Optional[ChunkIndex] = None
        self.runs = 0

    # ---------------------------------------------------------------- state
    def save(self, path: str | Path) -> None:
        """Save to a directory (Parquet tables + meta.json). A path ending in .pkl
        uses the old single-file pickle format."""
        from . import state as _state
        if str(path).endswith(".pkl"):
            warnings.warn("pickle state is deprecated: unpickling runs code. Use a directory path.",
                          DeprecationWarning, stacklevel=2)
            st = {"certs": self.certs, "outs": self.outs, "src": self.src, "runs": self.runs,
                  "costs": [list(c.obs) for c in self.costs], "hash_backend": HASH_BACKEND,
                  "stages": [s.name for s in self.stages], "sides": self.sides}
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            with open(path, "wb") as fh:
                pickle.dump(st, fh, protocol=pickle.HIGHEST_PROTOCOL)
            return
        _state.save_dir(self, Path(path))

    def load(self, path: str | Path, allow_pickle: bool = False) -> bool:
        """Load state saved by save(). Returns False (and keeps a fresh pipeline) if
        nothing is there or the state belongs to a different list of stages."""
        from . import state as _state
        p = Path(path)
        if not p.exists():
            return False
        if p.is_dir():
            return _state.load_dir(self, p, allow_pickle=allow_pickle)
        with open(p, "rb") as fh:
            state = pickle.load(fh)
        names = [st.name for st in self.stages]
        saved = state.get("stages")          # absent in state files from before 0.2.1
        if (saved is not None and saved != names) or len(state["certs"]) != len(self.stages):
            warnings.warn(f"state in {p} was saved for stages {state.get('stages')}, not {names}; "
                          "ignoring it and running in full", stacklevel=2)
            return False
        self.certs, self.outs, self.src, self.runs = state["certs"], state["outs"], state["src"], state["runs"]
        self.sides = state.get("sides", {})
        for c, obs in zip(self.costs, state.get("costs", [])):
            c.obs.extend(obs)
        if state.get("hash_backend") != HASH_BACKEND:   # hashes from another library version
            self.src = Table.of(self.src.df) if self.src is not None else None
            self.outs = [Table.of(t.df) if t is not None else None for t in self.outs]
            self.sides = {k: Table.of(t.df) for k, t in self.sides.items()}
        return True

    @property
    def output(self) -> pd.DataFrame:
        return self.outs[-1].df

    # ---------------------------------------------------------------- helpers
    def _call(self, i: int, df: pd.DataFrame, side: Optional[pd.DataFrame] = None) -> pd.DataFrame:
        st = self.stages[i]
        t = time.perf_counter()
        if st.side is None:
            out = st.fn(df.reset_index(drop=True))
        else:
            if side is None:
                side = self._side_new[st.side].df
            out = st.fn(df.reset_index(drop=True), side.reset_index(drop=True))
        self.costs[i].observe(len(df), time.perf_counter() - t)
        return out

    def _certify(self, i: int, inp: pd.DataFrame, extra: Optional[pd.DataFrame] = None) -> Certificate:
        st = self.stages[i]
        self.dp_rates[i] = 1.0
        if st.kind is not None:
            return Certificate(st.kind, key=st.key, fingerprint=fingerprint(st.fn),
                               combiners=st.combiners, notes=["declared"])
        if st.side is not None:
            kw = {k: v for k, v in self.probe_kwargs.items() if k in ("sample_rows", "trials", "augment", "seed")}
            return probe_join(st.fn, inp, self._side_new[st.side].df, **kw)
        return probe(st.fn, inp, extra=extra, **self.probe_kwargs)

    def _full(self, i, inp_new, old_out):
        full = Table.of(self._call(i, inp_new.df))
        out_ins, out_del = diff(old_out, full)
        return full, out_ins, out_del

    def _remember_values(self, i: int, df: pd.DataFrame, limit: int = 1000) -> None:
        """Track the values of low-cardinality columns (for novelty-triggered probes)."""
        seen = {}
        for c in df.columns:
            try:
                if df[c].nunique(dropna=False) > limit:     # cheap check before stringifying
                    continue
                seen[c] = set(df[c].drop_duplicates().astype(str))
            except TypeError:
                continue
        self.seen[i] = seen

    def _novel(self, i: int, ins: Table, limit: int = 1000) -> bool:
        """Do inserted rows carry a value never seen in a tracked column? Updates the sets."""
        novel = False
        for c, vals in list(self.seen[i].items()):
            if c not in ins.df.columns:
                continue
            new = set(ins.df[c].astype(str).unique()) - vals
            if new:
                novel = True
                vals |= new
                if len(vals) > limit:
                    del self.seen[i][c]
        return novel

    # ---------------------------------------------------------------- run
    def _schema(self, df: pd.DataFrame) -> dict:
        return {str(c): str(t) for c, t in df.dtypes.items()}

    def run(self, source: pd.DataFrame, sides: Optional[dict] = None) -> RunReport:
        """Refresh from a full export held in memory (changes found by row hashing).
        `sides` maps side-table names to their current DataFrames; a side that is not
        passed is taken as unchanged."""
        t0 = time.perf_counter()
        self._load_sides(sides)
        src_new = Table.of(source)
        first = self.src is None or self._schema(self.src.df) != self._schema(src_new.df)
        note = "" if self.src is None or not first else "source schema changed: full run"
        ins, dele = (None, None) if first else diff(self.src, src_new)
        self.chunks = None
        return self._propagate(src_new, ins, dele, first, t0, "hash" if not first else "full",
                               time.perf_counter() - t0, note)

    def run_changes(self, inserted: pd.DataFrame, deleted: pd.DataFrame,
                    sides: Optional[dict] = None) -> RunReport:
        """Refresh from known changes (a CDC feed): no change detection at all.
        `deleted` rows must exist in the stored source; an update is a delete plus an insert."""
        if self.src is None:
            raise ValueError("run_changes needs a first full run(); there is no stored source")
        t0 = time.perf_counter()
        self._load_sides(sides)
        ins_t = Table.of(inserted if len(inserted) else self.src.df.iloc[0:0])
        del_t = Table.of(deleted if len(deleted) else self.src.df.iloc[0:0])
        for t in (ins_t, del_t):
            if len(t) and self._schema(t.df) != self._schema(self.src.df):
                raise ValueError("changed rows must have the source's columns and dtypes")
        src_new, missing = apply(self.src, ins_t, del_t)
        if missing:
            raise ValueError(f"{missing} deleted rows are not in the stored source")
        ins, dele = diff(del_t, ins_t)      # net change: a row inserted and deleted cancels
        self.chunks = None
        return self._propagate(src_new, ins, dele, False, t0, "changes", time.perf_counter() - t0, "")

    def run_file(self, path: str | Path, avg_lines: int = 64, sides: Optional[dict] = None) -> RunReport:
        """Refresh from a CSV export on disk. Unchanged content-defined chunks of
        the file are never parsed or hashed (v0.3). Falls back to a full read for
        layouts chunking does not support (quoted newlines, CRLF, blank lines)."""
        t0 = time.perf_counter()
        self._load_sides(sides)
        try:
            res = scan_csv(path, self.src if self.chunks else None, self.chunks, avg_lines)
        except ValueError as e:
            rep = self.run(pd.read_csv(path), sides)
            rep.note = f"chunking unsupported ({e}); read in full"
            return rep
        src_new = res.source
        first = self.src is None or self._schema(self.src.df) != self._schema(src_new.df)
        if res.mode in ("chunks", "chunks-full"):
            ins, dele, mode = res.ins, res.dele, res.mode
        elif first:
            ins = dele = None
            mode = "full"
        else:                                   # state from run(): diff once, chunk from now on
            ins, dele = diff(self.src, src_new)
            mode = "hash"
        self.chunks = res.index
        rep = self._propagate(src_new, ins, dele, first, t0, mode, time.perf_counter() - t0,
                              "source schema changed: full run" if first and self.src is not None else "")
        rep.chunks_total, rep.chunks_parsed = res.chunks_total, res.chunks_parsed
        return rep

    def _load_sides(self, sides: Optional[dict]) -> None:
        """Hash the side tables passed in; unpassed ones are reused unchanged."""
        sides = sides or {}
        needed = {st.side for st in self.stages if st.side is not None}
        unknown = set(sides) - needed
        if unknown:
            raise ValueError(f"no stage uses side table(s) {sorted(unknown)}")
        self._side_new = {}
        for name in needed:
            if name in sides:
                self._side_new[name] = Table.of(sides[name])
            elif name in self.sides:
                self._side_new[name] = self.sides[name]
            else:
                raise ValueError(f"side table {name!r} was never given")

    def _side_delta(self, name):
        """(old, new, inserted, deleted, fresh); fresh means no comparable old table."""
        new, old = self._side_new[name], self.sides.get(name)
        if old is None or self._schema(old.df) != self._schema(new.df):
            return old, new, None, None, True
        if old is new:
            e = Table.empty_like(new)
            return old, new, e, e, False
        ins, dele = diff(old, new)
        return old, new, ins, dele, False

    def _propagate(self, src_new, ins, dele, first, t0, source_mode, source_seconds, note) -> RunReport:
        if first:
            self.certs = [None] * len(self.stages)
        side_info = {name: self._side_delta(name) for name in self._side_new}
        report = RunReport(self.runs, -1 if first else len(ins) + len(dele), 0.0,
                           source_mode=source_mode, source_seconds=source_seconds, note=note)

        inp_old, inp_new = self.src, src_new
        for i, st in enumerate(self.stages):
            ts = time.perf_counter()
            cert = self.certs[i]
            stale = cert is None or cert.fingerprint != fingerprint(st.fn)
            sd = side_info.get(st.side) if st.side is not None else None
            if sd is not None and sd[4]:          # side table new or its schema changed
                stale = True
            if first or stale or self.outs[i] is None:
                out = Table.of(self._call(i, inp_new.df))
                if stale:
                    cert = self.certs[i] = self._certify(i, inp_new.df)
                    self._remember_values(i, inp_new.df)
                old_out = None if first else self.outs[i]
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
            side_changed = sd is not None and (len(sd[2]) + len(sd[3])) > 0
            if sd is not None:
                rep.delta_in += len(sd[2]) + len(sd[3])
            if len(ins) == 0 and len(dele) == 0 and not side_changed:
                rep.mode = "skip"
                report.stages.append(rep)
                inp_old, inp_new = old_out, old_out
                continue

            if st.side is not None:
                new_out, out_ins, out_del = self._incremental_join(i, cert, inp_new, ins, dele, sd, old_out, rep)
            else:
                new_out, out_ins, out_del = self._incremental(i, cert, inp_old, inp_new, ins, dele, old_out, rep)

            if rep.mode in (ROW, KEY, MERGE) and len(ins):
                novel = self.adaptive and self._novel(i, ins)
                rate = self.dp_rates[i] if self.adaptive else self.delta_probe_rate
                if novel or (rate > 0 and self.rng.random() < rate):
                    tp = time.perf_counter()
                    ok, witness = self._delta_probe(i, cert, inp_old, inp_new, ins)
                    rep.delta_probe_seconds = time.perf_counter() - tp
                    rep.delta_probe_ok = ok
                    if novel:
                        rep.note = (rep.note + " probe forced by new values").strip()
                    if ok and self.adaptive:
                        self.dp_rates[i] = max(self.delta_probe_floor, self.dp_rates[i] / 2)
                    if not ok:
                        old_desc = cert.describe()
                        new_cert = self._certify(i, inp_new.df, extra=witness)
                        if new_cert.describe() == old_desc:      # the re-probe missed it: be safe
                            new_cert.kind, new_cert.key, new_cert.combiners = GLOBAL, None, None
                        new_cert.notes.append(f"re-probed after delta-probe violation of {old_desc} "
                                              f"at run {self.runs}")
                        cert = self.certs[i] = new_cert
                        rep.mode, rep.certificate = "reprobed", f"{old_desc} -> {cert.describe()}"
                        new_out, out_ins, out_del = self._full(i, inp_new, old_out)
                        rep.rows_recomputed = len(inp_new)

            if self.audit_rate > 0 and self.rng.random() < self.audit_rate and cert.kind != GLOBAL:
                rep.audited = True
                full = Table.of(self._call(i, inp_new.df))
                rep.audit_ok = bag_equal(full, new_out)
                if not rep.audit_ok:
                    if _close(full, new_out):
                        rep.note = (rep.note + " re-based float drift").strip()
                    else:
                        cert.notes.append(f"demoted from {cert.describe()} by audit at run {self.runs}")
                        cert.kind, cert.key, cert.combiners = GLOBAL, None, None
                    new_out = full
                    out_ins, out_del = diff(old_out, full)

            self.outs[i] = new_out
            rep.delta_out = len(out_ins) + len(out_del)
            rep.seconds = time.perf_counter() - ts
            report.stages.append(rep)
            ins, dele = out_ins, out_del
            inp_old, inp_new = old_out, new_out

        self.src = src_new
        for name, t in self._side_new.items():
            self.sides[name] = t
        self.runs += 1
        report.seconds = time.perf_counter() - t0
        if self.log_path is not None:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.log_path, "a") as fh:
                fh.write(json.dumps(report.to_dict()) + "\n")
        return report

    def _incremental_join(self, i, cert, inp_new, ins, dele, sd, old_out, rep):
        """Two-input refresh. BILINEAR:
        f(A',B') = f(A,B) - f(DA,B) + f(IA,B) - f(A',DB) + f(A',IB),
        with each second argument restricted to the co-key values when known."""
        side_old, side_new, s_ins, s_del, _ = sd
        side_changed = len(s_ins) + len(s_del) > 0
        if cert.kind not in (BILINEAR, LEFT) or (cert.kind == LEFT and side_changed):
            rep.mode = "full(side)" if cert.kind == LEFT else "global"
            rep.rows_recomputed = len(inp_new)
            return self._full(i, inp_new, old_out)
        ca = cert.key[0] if cert.key else None
        cb = cert.side_key[0] if cert.side_key else None

        def side_for(X: pd.DataFrame) -> pd.DataFrame:        # B restricted to X's keys
            if ca is None:
                return side_old.df
            return side_old.df[side_old.df[cb].isin(X[ca].unique()).to_numpy()]

        def main_for(Y: pd.DataFrame) -> pd.DataFrame:        # A' restricted to Y's keys
            if ca is None:
                return inp_new.df
            return inp_new.df[inp_new.df[ca].isin(Y[cb].unique()).to_numpy()]

        terms = []                                             # (sign, main part, side part)
        if len(dele):
            terms.append((-1, dele.df, side_for(dele.df)))
        if len(ins):
            terms.append((+1, ins.df, side_for(ins.df)))
        if side_changed:
            if len(s_del):
                terms.append((-1, main_for(s_del.df), s_del.df))
            if len(s_ins):
                terms.append((+1, main_for(s_ins.df), s_ins.df))
        n_rec = sum(len(a) for _, a, _ in terms)
        if self._cheaper_full(i, len(terms), n_rec, len(inp_new)):
            rep.mode, rep.rows_recomputed = "full(cost)", len(inp_new)
            return self._full(i, inp_new, old_out)
        rep.rows_recomputed = n_rec
        add, rem = [], []
        try:
            for sign, a, b in terms:
                if len(a) == 0:
                    continue
                out = self._call(i, a, b)
                (add if sign > 0 else rem).append(out)
        except Exception as e:                                 # f could not run on a part
            rep.mode, rep.note = "fallback", f"partial call failed ({type(e).__name__})"
            return self._full(i, inp_new, old_out)
        a_t = Table.of(pd.concat(add, ignore_index=True)) if add else Table.empty_like(old_out)
        r_t = Table.of(pd.concat(rem, ignore_index=True)) if rem else Table.empty_like(old_out)
        out_ins, out_del = diff(r_t, a_t)
        new_out, missing = apply(old_out, out_ins, out_del)
        if missing:
            rep.mode, rep.note = "fallback", f"{missing} delta rows not found in stored output"
            return self._full(i, inp_new, old_out)
        return new_out, out_ins, out_del

    def _cheaper_full(self, i: int, calls: int, rows_inc: int, rows_full: int) -> bool:
        if not self.use_cost_model:
            return False
        cm = self.costs[i]
        return cm.estimate(1, rows_full) < cm.estimate(calls, rows_inc)

    def _incremental(self, i, cert, inp_old, inp_new, ins, dele, old_out, rep):
        f = lambda df: self._call(i, df)  # noqa: E731
        kind = cert.kind
        if kind == MERGE and len(dele) and not cert.invertible:
            kind = KEY if cert.key else GLOBAL      # max/min cannot absorb deletions
            rep.mode = kind
            rep.note = "deletions on a non-invertible merge"
        if kind == GLOBAL:
            rep.rows_recomputed = len(inp_new)
            return self._full(i, inp_new, old_out)

        if kind in (ROW, MERGE):
            n_rec, calls = len(ins) + len(dele), int(len(ins) > 0) + int(len(dele) > 0)
        else:  # KEY: work is the old and new rows of every touched group
            changed = pd.concat([ins.df[list(cert.key)], dele.df[list(cert.key)]], ignore_index=True)
            old_mask = _key_mask(inp_old.df, cert.key, changed)
            new_mask = _key_mask(inp_new.df, cert.key, changed)
            n_rec, calls = int(old_mask.sum() + new_mask.sum()), 2
        if self._cheaper_full(i, calls, n_rec, len(inp_new)):
            rep.mode, rep.rows_recomputed = "full(cost)", len(inp_new)
            return self._full(i, inp_new, old_out)
        rep.rows_recomputed = n_rec

        if kind == ROW:
            oi = Table.of(f(ins.df)) if len(ins) else Table.empty_like(old_out)
            od = Table.of(f(dele.df)) if len(dele) else Table.empty_like(old_out)
        elif kind == KEY:
            new_k, old_k = inp_new.df[new_mask], inp_old.df[old_mask]
            oi = Table.of(f(new_k)) if len(new_k) else Table.empty_like(old_out)
            od = Table.of(f(old_k)) if len(old_k) else Table.empty_like(old_out)
        else:
            return self._merge(i, cert, inp_new, ins, dele, old_out, rep)

        # net delta: rows recomputed identically cancel out
        out_ins, out_del = diff(od, oi)
        new_out, missing = apply(old_out, out_ins, out_del)
        if missing:
            rep.mode = "fallback"
            rep.note = f"{missing} delta rows not found in stored output"
            return self._full(i, inp_new, old_out)
        return new_out, out_ins, out_del

    def _merge(self, i, cert, inp_new, ins, dele, old_out, rep):
        """f(T') = merge(f(T), f(I), -f(D)) per key; groups left with no input rows are dropped."""
        key, comb, cols = list(cert.key), cert.combiners, list(old_out.df.columns)
        if len(inp_new) == 0:
            return self._full(i, inp_new, old_out)
        parts = []
        if len(ins):
            parts.append(self._call(i, ins.df))
        if len(dele):
            neg = self._call(i, dele.df).copy()
            for c, op in comb.items():
                if op == "sum":
                    neg[c] = -neg[c]
            parts.append(neg)
        delta = pd.concat(parts, ignore_index=True)
        if key:
            touched = _key_mask(old_out.df, cert.key, delta)
            old_rows = old_out.take(touched)
        else:
            old_rows = old_out
        merged = merge_frames(pd.concat([old_rows.df, delta], ignore_index=True), cert.key, comb, cols)
        if len(dele) and key:     # drop groups that no longer have any input rows
            alive = _key_mask(merged, cert.key, inp_new.df[key][_key_mask(inp_new.df, cert.key, merged)])
            merged = merged[alive]
        try:
            merged = merged.astype(old_out.df.dtypes.to_dict())
        except (TypeError, ValueError):
            pass
        new_rows = Table.of(merged)
        out_ins, out_del = diff(old_rows, new_rows)
        new_out, missing = apply(old_out, out_ins, out_del)
        if missing:
            rep.mode, rep.note = "fallback", f"{missing} merged rows not found in stored output"
            return self._full(i, inp_new, old_out)
        return new_out, out_ins, out_del

    def _delta_probe(self, i, cert, inp_old, inp_new, ins) -> tuple[bool, Optional[pd.DataFrame]]:
        """Metamorphic check on fresh data: does the identity hold for the rows
        that just arrived, split against stored rows chosen to interact with them?

        X = a sample of inserted rows. S = stored rows that share a value with X in
        some column, rows sharing X's key (merge/key classes), and random rows.
        Returns (ok, witness rows to include in a re-probe)."""
        f = self.stages[i].fn
        k = self.delta_probe_rows
        rng = self.rng
        X = ins.df if len(ins) <= k else ins.df.iloc[rng.choice(len(ins), k, replace=False)]
        X = X.reset_index(drop=True)
        pool = []
        if inp_old is not None and len(inp_old):
            # rows that share a value with X in any column: these are the rows a
            # hidden dependency (dedup on a projection, a lookup, a group) would couple
            per_col = max(2, k // max(1, len(X.columns)))
            for c, hit in _shared_value_rows(inp_old.df, X):
                if len(hit):
                    pool.append(inp_old.df.iloc[rng.choice(hit, min(per_col, len(hit)), replace=False)])
            if cert.key and cert.kind in (KEY, MERGE):
                same = _key_mask(inp_old.df, cert.key, X)
                if same.any():
                    idx = np.flatnonzero(same)
                    pool.append(inp_old.df.iloc[rng.choice(idx, min(k, len(idx)), replace=False)])
            pool.append(inp_old.df.iloc[rng.choice(len(inp_old), min(k, len(inp_old)), replace=False)])
        if not pool:
            return True, None
        S = pd.concat(pool, ignore_index=True)
        try:
            if cert.kind == KEY:
                # keep whole groups on one side: X's groups (from the new input) vs other groups
                keys = X[list(cert.key)].drop_duplicates().head(3)     # a few whole groups
                xg = inp_new.df[_key_mask(inp_new.df, cert.key, keys)]
                S = S[~_key_mask(S, cert.key, keys)]
                if len(S) == 0:
                    return True, None
                X = xg
            both = Table.of(f(pd.concat([S, X], ignore_index=True)))
            fs, fx = f(S.reset_index(drop=True)), f(X.reset_index(drop=True))
            if cert.kind == MERGE:
                combined = merge_frames(pd.concat([fs, fx], ignore_index=True), cert.key,
                                        cert.combiners, list(both.df.columns))
                ok = _close(Table.of(combined), both, decimals=9)
            else:
                ok = bag_equal(Table.of(pd.concat([fs, fx], ignore_index=True)), both)
        except Exception:
            ok = False
        return ok, (None if ok else pd.concat([S, X], ignore_index=True))


def full_run(stages: list[Stage], source: pd.DataFrame, sides: Optional[dict] = None) -> pd.DataFrame:
    """Baseline: recompute every stage from scratch."""
    df = source
    for st in stages:
        df = st.fn(df) if st.side is None else st.fn(df, (sides or {})[st.side])
    return df
