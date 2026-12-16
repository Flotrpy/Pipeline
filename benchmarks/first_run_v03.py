"""First-run cost from a 1,000,000-row CSV (median of 3): full recompute vs Cleave
run_file (full parse, row hashing, probing, value tracking). Measured after the
value-tracking fix in 0.3.0; results/v0.3/runtime_*.json first_run numbers predate it.
Writes results/v0.3/first_run.json."""
from __future__ import annotations

import json
import statistics
import sys
import tempfile
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cleave import Pipeline, full_run  # noqa: E402
from runtime_v03 import PIPES  # noqa: E402
from examples.logistics import make_shipments  # noqa: E402

f = Path(tempfile.mkdtemp()) / "e.csv"
make_shipments(1_000_000, n_routes=2000, seed=7).to_csv(f, index=False)
res = {}
for name, stages in PIPES.items():
    full, cl = [], []
    for _ in range(3):
        t = time.perf_counter(); full_run(stages, pd.read_csv(f)); full.append(time.perf_counter() - t)
        p = Pipeline(stages)
        cl.append(p.run_file(f).seconds)
    res[name] = {"full_s": statistics.median(full), "cleave_first_run_s": statistics.median(cl),
                 "certificates": [c.describe() for c in p.certs]}
    print(name, res[name])
(Path(__file__).resolve().parents[1] / "results" / "v0.3" / "first_run.json").write_text(json.dumps(res, indent=1))
