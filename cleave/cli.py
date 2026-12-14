"""Command line: cleave probe | run.

A pipeline file is a Python file that defines STAGES, a list of cleave.Stage.
"""
from __future__ import annotations

import argparse
import importlib.util
import sys
from pathlib import Path

import pandas as pd

from .pipeline import Pipeline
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


def cmd_probe(a) -> int:
    df = _read(a.input)
    for st in _load_stages(a.pipeline):
        cert = probe(st.fn, df, seed=a.seed)
        flag = "  (order-sensitive)" if cert.order_sensitive else ""
        print(f"{st.name:<20} {cert.describe():<24} checks={cert.checks_run}{flag}")
        for n in cert.notes:
            print(f"{'':<20} note: {n}")
        df = st.fn(df)
    return 0


def cmd_run(a) -> int:
    p = Pipeline(_load_stages(a.pipeline), audit_rate=a.audit_rate, seed=a.seed)
    p.load(a.state)
    rep = p.run(_read(a.input))
    p.save(a.state)
    if a.output:
        _write(p.output, a.output)
    print(rep.summary())
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="cleave", description="Incremental ETL for black-box transforms.")
    sub = ap.add_subparsers(dest="cmd", required=True)
    pr = sub.add_parser("probe", help="classify each stage of a pipeline on an input file")
    pr.add_argument("--pipeline", required=True)
    pr.add_argument("--input", required=True)
    pr.add_argument("--seed", type=int, default=0)
    pr.set_defaults(fn=cmd_probe)
    rn = sub.add_parser("run", help="run a pipeline, incrementally if state exists")
    rn.add_argument("--pipeline", required=True)
    rn.add_argument("--input", required=True)
    rn.add_argument("--state", default=".cleave/state.pkl")
    rn.add_argument("--output")
    rn.add_argument("--audit-rate", type=float, default=0.05)
    rn.add_argument("--seed", type=int, default=0)
    rn.set_defaults(fn=cmd_run)
    a = ap.parse_args(argv)
    return a.fn(a)


if __name__ == "__main__":
    raise SystemExit(main())
