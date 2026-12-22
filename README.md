# Cleave

[![tests](https://github.com/Flotrpy/Pipeline/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/Flotrpy/Pipeline/actions/workflows/tests.yml)
![version](https://img.shields.io/badge/version-0.4.0-0072B2)
![python](https://img.shields.io/badge/python-3.11%20%7C%203.13-3776AB?logo=python&logoColor=white)
[![license](https://img.shields.io/badge/license-Apache--2.0-2EA44F)](LICENSE)
![pandas](https://img.shields.io/badge/pandas-3.0-150458?logo=pandas&logoColor=white)
![polars](https://img.shields.io/badge/polars-2.2-CD792C?logo=polars&logoColor=white)
![tests](https://img.shields.io/badge/pytest-40%20tests-0A9EDC?logo=pytest&logoColor=white)
[![paper](https://img.shields.io/badge/paper-PDF%20preprint-B31B1B)](paper/cleave-paper.pdf)
[![cite](https://img.shields.io/badge/cite-CITATION.cff-555555)](CITATION.cff)

**Incremental ETL for black-box transforms, driven by split probing.**

Most ETL jobs rerun every step on the whole dataset each time the source changes, even
when only a few rows changed. Existing incremental systems avoid that, but they need
something the typical ETL script does not provide: a query plan they can analyse (SQL
view maintenance, differential dataflow), a change log from the source (CDC), or hand-written
merge logic (dbt incremental models, opt-in incremental decorators).

Cleave needs none of these. It treats each transform as an opaque Python function from
table to table and **runs it on random splits of real input** to find out how it can be
refreshed:

| class | identity that held on every probe split | how Cleave refreshes it |
|---|---|---|
| `row` | `f(A + B) == f(A) + f(B)` for any row split | run `f` on inserted rows and on deleted rows only |
| `key(k)` | the same, for splits that keep each value of `k` whole | rerun `f` only on the groups whose key changed |
| `merge(k)` (v0.2) | `f(A + B) == merge(f(A), f(B))` per key, with combiners found by testing | combine stored output with `f` of the changed rows only |
| `global` | none held, or `f` is not deterministic | rerun `f` in full |

Tables are bags of rows (`+` keeps duplicates). Changes flow between stages as signed bags
(rows to add, rows to remove), so a chain of black-box steps becomes an incremental
pipeline. The probe gives evidence, not proof, so Cleave also **audits**: with a set
probability it runs a stage in full, compares, and demotes the stage to `global` if the
results disagree.

Code, data generator, raw results and the paper are all in this repository.

```
 source export (CSV / Parquet / DataFrame)
        │  row hashes; compared with the last snapshot
        ▼
 Δsource = (+inserted, −deleted)
        │
        ▼
 ┌──────────────┐ row     ┌──────────────┐ key(route)   ┌──────────────┐ global
 │ clean        │────────▶│ route_stats  │─────────────▶│ cost_share   │──────▶ output
 │ f(+I) − f(D) │  Δ rows │ f(T'|K)−f(T|K)│  Δ rows      │ diff(f(T'),·)│
 └──────────────┘         └──────────────┘              └──────────────┘
   each class was found by probing; nothing was declared
```

## Results (one machine, synthetic data; see [results/summary.md](results/summary.md))

1,000,000 source rows, three stages (clean → per-route stats → share of total), median of
3 refreshes, 4 vCPU Xeon @ 2.30 GHz, pandas 3.0.5, polars 2.2.0, Python 3.13.18.

| pipeline | rows changed | Cleave refresh | full recompute |
|---|---|---|---|
| per-row cleaning | 0.01% | 0.723 s | 3.360 s |
| per-row cleaning | 1% | 1.060 s | 3.260 s |
| per-row cleaning | 10% | 1.357 s | 3.544 s |
| vectorized only | 0.01% | 0.751 s | 0.597 s |
| vectorized only | 1% | 0.940 s | 0.551 s |

- When the cleaning step does per-row Python work, Cleave refreshed faster than a full
  recompute at every change rate tested.
- When every step is cheap vectorized pandas, Cleave was **slower**. Hashing the whole source
  to find what changed costs more than just recomputing.
- 47 of 48 incremental outputs were bag-identical to a full recompute. The one difference
  was two routes with the same dollar total: summing floats in a different row order
  broke their rank tie differently (details in the paper, §6.3).
- On a suite of 26 labelled transforms × 5 seeds, the probe picked the exact class in
  130 of 130 runs with duplicate injection, and 125 of 130 without it. All 5 misses were
  unsafe (`drop_duplicates()` taken as row-local). I wrote that suite, so treat the score as
  optimistic.

![Figure 1: refresh time vs change rate for both pipelines](figures/fig1-runtime.png)

## Version 0.4: two inputs, and telling an inner join from a left join

Real ETL joins facts to dimension tables, and dimensions change: one route's rate goes up. v0.4 probes steps that take two tables, `f(main, side)`, with three identities. Is it linear in the main table? Is it linear in the side table? Is it co-keyed on a column pair it finds itself? (paper §10, [results/v0.4/summary.md](results/v0.4/summary.md))

```python
Stage("enrich", lambda shipments, routes: shipments.merge(routes, on="route"), side="routes")
p.run_file("shipments.csv", sides={"routes": routes_df})
```

| step | probed as | what a rate change does |
|---|---|---|
| inner join | `bilinear(route=route)` | refreshes only the matching shipments |
| left join | `left(route=route)` | reruns the step (unmatched rows break right-linearity) |
| semi-join, anti-join, whole-side average | `left` | reruns the step |
| join, then normalize over everything | `global` | reruns the step |

Nothing is declared: the inner/left distinction comes from running the function. Results at 1,000,000 shipments with a 2,000-row route table, from CSV:
- **One route's rate changed:** 0.988 s through the inner join (1,036 rows passed to the join), against 1.338 s for the left join and 3.093 s for a full recompute.
- **Probe suite:** on 11 two-input transforms, it was exact in 55 of 55 runs with duplicate injection. Without injection, a semi-join and a dedup-then-join passed as bilinear, which is unsafe.
- **Not every case wins:** at 1% scattered fact changes, the median was above a full recompute (3.205 s vs 3.079 s).

![Figure 6: rate-card updates through an inner join, a left join and a black-box join](figures/fig6-v04-joins.png)

## Version 0.3: working on the weak points

An outside review of v0.2 listed where Cleave loses to established tools. v0.3 goes after each point (paper §9, [results/v0.3/summary.md](results/v0.3/summary.md)):

| weak point | v0.3 change | measured (1,000,000 rows, 106 MB CSV) |
|---|---|---|
| slower than a rerun on cheap vectorized pipelines | `run_file`: content-defined chunks of the CSV; unchanged chunks are never parsed or hashed | 0.01% scattered change: 1.315 s vs 2.447 s full recompute (v0.2: 2.988 s). Now faster in 7 of 8 configurations; still slower at 10% scattered changes (3.456 s vs 2.499 s) |
| "if you have CDC, use something simpler" | `run_changes(inserted, deleted)`: no change detection | 0.166 to 0.966 s vs 2.345 to 2.996 s full recompute |
| discovery overhead | adaptive delta probing: rate halves after clean probes, forced by never-seen values | same detections as probing every refresh; projection scenario 1.93 s vs 3.36 s over 12 refreshes |
| production gaps | Parquet + JSON state (no unpickling), schema-change handling, JSON run log and `cleave log` | state 82.3 MB vs 289.5 MB; save slower (0.881 s vs 0.137 s) |

All 48 `run_file` refreshes were exact. Connectors, retries, scheduling and distributed execution are still out of scope: Cleave is a library a scheduler calls.

![Figure 5: refreshing the vectorized pipeline from a CSV file](figures/fig5-v03-runtime.png)

## Version 0.2: four extensions from related work

Each one adapts a mechanism from a paper or tool, recast as a test on a black box (paper §8):

| from | in Cleave | measured effect (1,000,000 rows, same inputs, see [results/v0.2/summary.md](results/v0.2/summary.md)) |
|---|---|---|
| Homomorphism calculus (OOPSLA 2025): merge operators | `merge` class; per-column combiners (sum, max, min, first, weighted mean) found by testing splits | aggregate pipeline, append-only 1%: 0.929 s → 0.539 s |
| Enzyme (SIGMOD 2026): cost-based strategy choice | per-stage cost line learned from timings; full recompute when cheaper | per-row pipeline, random 1%: 1.024 s → 0.745 s |
| Metamorphic testing: relations on related inputs | delta probing: re-test each certificate on arriving rows plus stored rows sharing a value | caught 2 of 3 planted wrong certificates on the first affected refresh; costs 0.35 to 0.48 s per stage per refresh |
| CocoIndex: fingerprints of code it reaches | fingerprints follow helper functions, closures and module constants | fixes a v0.1 bug: editing a helper did not trigger a reprobe |

The honest part:
- Delta probing on every refresh roughly doubled refresh time at small change rates.
- Merging made more float rank ties break differently than a full recompute. Exact end-to-end matches on the aggregate pipeline were 29 of 36, against 35 of 36 for v0.1. Every stage still matched its own recompute in all 324 refreshes.
- Delta probing cannot see size-dependent bugs. Only the audit catches those.

![Figure 3: v0.1 vs v0.2 on the aggregate pipeline](figures/fig3-v02-runtime.png)

## Quick start

```bash
git clone https://github.com/Flotrpy/Pipeline.git && cd Pipeline
python -m pip install -e ".[dev]"
python -m pytest -q
python examples/make_data.py data 200000
cleave probe --pipeline examples/pipeline_logistics.py --input data/day1.csv
cleave run --pipeline examples/pipeline_logistics.py --input data/day1.csv --output out/routes.csv
cleave run --pipeline examples/pipeline_logistics.py --input data/day2.csv --output out/routes.csv
cleave log
```

From Python:

```python
from cleave import Pipeline, Stage

p = Pipeline([Stage("clean", clean), Stage("stats", route_stats), Stage("share", cost_share)],
             audit_rate=0.05, log_path=".cleave/state/runs.jsonl")
p.load(".cleave/state")                    # no-op on the first run
report = p.run_file("exports/today.csv")   # or p.run(df), or p.run_changes(inserted, deleted)
p.save(".cleave/state")                    # Parquet + JSON, no pickle
print(report.summary())
```

A transform is any function `DataFrame -> DataFrame`. You can skip probing for a stage
with `Stage(name, fn, kind="key", key=("route",))`.

## When to use it, and when not to

Use it when the source is a full export with no change log, a few steps are expensive
per row (parsing, normalization, lookups), and only a small part of the data changes
between runs.

Do not use it when every step is already a fast vectorized operation, since Cleave's change
detection costs about as much as recomputing. Also not when transforms are random or read
the clock, which Cleave detects and treats as `global`. And not when you need a proof that
the refresh is correct: probing finds counterexamples, it cannot rule them out.

## Reproduce the paper

```bash
python benchmarks/probe_suite.py     # classifier accuracy  -> results/probe_suite.json
python benchmarks/runtime.py         # refresh timings      -> results/runtime.json (about 10 min)
python benchmarks/summarize.py       # -> results/summary.md
python benchmarks/figures.py         # -> figures/*.png|svg|pdf (light and dark)
python benchmarks/probe_suite.py v0.2                # v0.2 suite -> results/v0.2/probe_suite.json
python benchmarks/runtime_v02.py aggregate           # also: per-row, vectorized (each about 25 min)
python benchmarks/detection_v02.py                   # -> results/v0.2/detection.json
python benchmarks/summarize_v02.py                   # -> results/v0.2/summary.md
python benchmarks/runtime_v03.py vectorized          # also: per-row (each about 12 min)
python benchmarks/detection_v03.py && python benchmarks/state_v03.py
cd benchmarks && python first_run_v03.py && cd ..
python benchmarks/summarize_v03.py                   # -> results/v0.3/summary.md
```

## Repository layout

```
cleave/        library: bag algebra, probe, pipeline, CLI
examples/      synthetic logistics data and an example pipeline file
tests/         pytest suite
benchmarks/    probe suite, runtime benchmark, figures, tie investigation
results/       raw JSON from the runs quoted in the docs, plus summary.md
figures/       paper figures (PNG 3200 px, SVG, PDF; light and dark) with alt text
docs/          design spec, publishing guide
paper/         paper source (Markdown, LaTeX) and PDF
```

## Documents

- [Paper (PDF)](paper/cleave-paper.pdf) and [source](paper/cleave-paper.md)
- [Design specification](docs/design.md)
- [How to make a project like this public](docs/publishing.md)
- [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Citation](CITATION.cff)

## License

Apache License 2.0. See [LICENSE](LICENSE).
