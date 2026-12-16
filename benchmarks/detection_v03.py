"""Adaptive delta probing (v0.3) on the planted wrong certificates of detection_v02.py.

Same three scenarios, same data and refresh sequence. Configurations:
adaptive (no audit) and adaptive + audit 0.1 (10 seeds). "adaptive" starts by
probing every refresh, halves the probe rate after each clean probe (floor 0.1),
and forces a probe when arriving rows carry a value never seen in a
low-cardinality column of the stage's input.
Writes results/v0.3/detection.json.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import detection_v02 as d2  # noqa: E402


def main():
    rows = []
    for scenario in ("corrections", "projection", "size switch"):
        for audit in (0.0, 0.1):
            for seed in (range(10) if audit > 0 else range(1)):
                t = time.perf_counter()
                res = d2.run(scenario, audit, "adaptive", seed)
                rows.append(res)
                print(f"{scenario:12} audit={audit} dprobe=adaptive seed={seed} {res['initial_certificate']:>28} "
                      f"-> {res['final_certificate']:<28} wrong={res['wrong_refreshes']:>2} "
                      f"detect={res['first_detection']} refresh_s={res['seconds']:.2f} "
                      f"({time.perf_counter() - t:.0f}s)", flush=True)
    meta = {"pandas": pd.__version__, "numpy": np.__version__, "python": sys.version.split()[0],
            "refreshes": d2.REFRESHES, "new_rows": d2.NEW_ROWS, "corrections": d2.CORRECTIONS,
            "break_at": d2.BREAK_AT, "delta_probe": "adaptive (floor 0.1, novelty trigger)"}
    out = Path(__file__).resolve().parents[1] / "results" / "v0.3" / "detection.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({"meta": meta, "rows": rows}, indent=1))


if __name__ == "__main__":
    main()
