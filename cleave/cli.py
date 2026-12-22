"""Command line: cleave probe | run.

A pipeline file is a Python file that defines STAGES, a list of cleave.Stage.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import sys
from pathlib import Path

import pandas as pd

from .pipeline import Pipeline
from .join import probe_join
from .probe import probe


def _load_stages(path: str):
    spec = importlib.util.spec_from_file_location("cleave_user_pipeline", path)
    mod = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(Path(path).resolve().parent))
    spec.loader.exec_module(mod)
    if not hasattr(mod, "STAGES"):
        raise SystemExit(f"{path} must define STAGES = [Stage(...), ...]")
    return mod.STAGES


def _read(path: str) -> pd.DataFrame:
    p = Path(path)
    if p.suffix == ".parquet":
        return pd.read_parquet(p)
    return pd.read_csv(p)


def _write(df: pd.DataFrame, path: str) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    if p.suffix == ".parquet":
        df.to_parquet(p, index=False)
    else:
        df.to_csv(p, index=False)


def _sides(specs) -> dict:
    sides = {}
    for spec in specs:
        name, _, path = spec.partition("=")
        if not path:
            raise SystemExit(f"--side expects name=path, got {spec!r}")
        sides[name] = _read(path)
    return sides


def cmd_probe(a) -> int:
    df = _read(a.input)
    sides = _sides(a.side)
    for st in _load_stages(a.pipeline):
        if st.side is not None:
            if st.side not in sides:
                raise SystemExit(f"stage {st.name!r} needs --side {st.side}=PATH")
            cert = probe_join(st.fn, df, sides[st.side], seed=a.seed)
        else:
            cert = probe(st.fn, df, seed=a.seed)
        flag = "  (order-sensitive)" if cert.order_sensitive else ""
        print(f"{st.name:<20} {cert.describe():<24} checks={cert.checks_run}{flag}")
        for n in cert.notes:
            print(f"{'':<20} note: {n}")
        df = st.fn(df) if st.side is None else st.fn(df, sides[st.side])
    return 0


def cmd_run(a) -> int:
    state = Path(a.state)
    p = Pipeline(_load_stages(a.pipeline), audit_rate=a.audit_rate, seed=a.seed,
                 log_path=None if a.no_log else state / "runs.jsonl")
    p.load(state)
    sides = _sides(a.side)
    if a.inserted or a.deleted:                 # known changes (CDC): no change detection
        cols = p.src.df.columns if p.src is not None else None
        empty = pd.DataFrame(columns=cols) if cols is not None else pd.DataFrame()
        rep = p.run_changes(_read(a.inserted) if a.inserted else empty,
                            _read(a.deleted) if a.deleted else empty, sides=sides)
    elif not a.input:
        raise SystemExit("give --input, or --inserted/--deleted")
    elif Path(a.input).suffix == ".csv":
        rep = p.run_file(a.input, sides=sides)  # unchanged chunks are never parsed
    else:
        rep = p.run(_read(a.input), sides=sides)
    p.save(state)
    if a.output:
        _write(p.output, a.output)
    print(rep.summary())
    return 0


def cmd_log(a) -> int:
    path = Path(a.state) / "runs.jsonl"
    if not path.exists():
        print(f"no run log at {path}")
        return 1
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    print(f"{'run':>4}  {'at':<25} {'source':<8} {'delta':>8} {'seconds':>8}  stages")
    for r in rows[-a.last:]:
        modes = " ".join(f"{s['name']}:{s['mode']}" for s in r["stages"])
        print(f"{r['run']:>4}  {r['at']:<25} {r['source_mode']:<8} {r['source_delta']:>8} "
              f"{r['seconds']:>8.3f}  {modes}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="cleave", description="Incremental ETL for black-box transforms.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("probe", help="classify each stage of a pipeline on an input file")
    pr.add_argument("--pipeline", required=True)
    pr.add_argument("--input", required=True)
    pr.add_argument("--seed", type=int, default=0)
    pr.add_argument("--side", action="append", default=[], metavar="NAME=PATH",
                    help="a side table for two-input stages (repeatable)")
    pr.set_defaults(fn=cmd_probe)
    rn = sub.add_parser("run", help="run a pipeline, incrementally if state exists")
    rn.add_argument("--pipeline", required=True)
    rn.add_argument("--input", help="full export: .csv (chunked) or .parquet")
    rn.add_argument("--inserted", help="known inserted rows (.csv/.parquet), instead of --input")
    rn.add_argument("--deleted", help="known deleted rows (.csv/.parquet), instead of --input")
    rn.add_argument("--state", default=".cleave/state", help="state directory")
    rn.add_argument("--no-log", action="store_true", help="do not append to <state>/runs.jsonl")
    rn.add_argument("--side", action="append", default=[], metavar="NAME=PATH",
                    help="a side table for two-input stages (repeatable); omitted sides are reused unchanged")
    rn.add_argument("--output")
    rn.add_argument("--audit-rate", type=float, default=0.05)
    rn.add_argument("--seed", type=int, default=0)
    rn.set_defaults(fn=cmd_run)
    lg = sub.add_parser("log", help="show recent runs from <state>/runs.jsonl")
    lg.add_argument("--state", default=".cleave/state")
    lg.add_argument("--last", type=int, default=20)
    lg.set_defaults(fn=cmd_log)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    raise SystemExit(main())
