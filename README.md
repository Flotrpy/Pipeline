# Cleave

[![tests](https://github.com/Flotrpy/Pipeline/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/Flotrpy/Pipeline/actions/workflows/tests.yml)
![version](https://img.shields.io/badge/version-0.4.0-0072B2)
![python](https://img.shields.io/badge/python-3.11%20%7C%203.13-3776AB?logo=python&logoColor=white)
[![license](https://img.shields.io/badge/license-Apache--2.0-2EA44F)](LICENSE)
![pandas](https://img.shields.io/badge/pandas-3.0-150458?logo=pandas&logoColor=white)
![polars](https://img.shields.io/badge/polars-2.2-CD792C?logo=polars&logoColor=white)
![tests](https://img.shields.io/badge/pytest-42%20tests-0A9EDC?logo=pytest&logoColor=white)
[![paper](https://img.shields.io/badge/paper-PDF%20preprint-B31B1B)](paper/cleave-paper.pdf)
[![cite](https://img.shields.io/badge/cite-CITATION.cff-555555)](CITATION.cff)

**Incremental ETL for plain Python pipelines.** Cleave works out how to update each step of your pipeline by *running it*, so when 100 rows of a million-row export change, you don't recompute everything.

<p align="center">
  <img src="docs/media/cleave-demo.gif" alt="Terminal recording: cleave probe classifies three steps as row, key(route) and global; a first cleave run processes 200,000 rows in about 2.5 s; after 0.1% of rows change, the next run reads 134 of 3,093 file chunks and finishes in about 0.6 s; cleave log lists both runs." width="900">
</p>
<p align="center"><sub>Real output from <code>docs/media/make_demo_gif.py</code>, which runs the commands on a 200,000-row demo export.</sub></p>

- **No rewrite.** Your steps stay ordinary `DataFrame -> DataFrame` functions (or `(main, side)` for joins).
- **No change log needed.** Cleave finds what changed in a CSV export by reading only the parts of the file that differ. A CDC feed can be passed in directly.
- **No declarations.** It tests each step on split inputs to learn whether it can be updated row by row, per group, by merging partial results, or only in full. It even tells an inner join from a left join.
- **Safety checks.** Audits and re-checks on arriving data catch a wrong classification and fall back to a full recompute.

## Install

```bash
git clone https://github.com/Flotrpy/Pipeline.git && cd Pipeline
python -m pip install -e ".[dev]"
```

Python 3.11 or newer. Dependencies: pandas, NumPy, Polars, PyArrow (all free and open source).

## Try it in a minute

```bash
python examples/make_data.py data 200000          # day1.csv, and day2.csv with 0.1% of rows changed
cleave probe --pipeline examples/pipeline_logistics.py --input data/day1.csv
cleave run   --pipeline examples/pipeline_logistics.py --input data/day1.csv --output out/routes.csv
cleave run   --pipeline examples/pipeline_logistics.py --input data/day2.csv --output out/routes.csv
cleave log
```

The second `run` only reprocesses what changed. `cleave log` shows every run's mode and timing. A pipeline file is a Python file that defines `STAGES`; see [examples/pipeline_logistics.py](examples/pipeline_logistics.py).

## Use it from Python

```python
from cleave import Pipeline, Stage

p = Pipeline([
    Stage("clean", clean),                          # any DataFrame -> DataFrame
    Stage("enrich", enrich, side="routes"),         # two inputs: (shipments, routes)
    Stage("regions", region_totals),
], audit_rate=0.05, log_path=".cleave/state/runs.jsonl")

p.load(".cleave/state")                             # no-op on the first run
report = p.run_file("exports/today.csv", sides={"routes": routes_df})
p.save(".cleave/state")                             # Parquet + JSON, nothing pickled
print(report.summary())
```

Other entry points: `p.run(df)` for a DataFrame in memory, and `p.run_changes(inserted, deleted)` when you already know the changes. To skip probing for a step, declare its class: `Stage(name, fn, kind="key", key=("route",))`.

## How it works

Cleave never reads your code. For each step `f` it takes a sample of the real input, splits it at random, and checks whether the pieces' outputs add up to the whole:

| class | identity that held on every probe split | how a refresh runs |
|---|---|---|
| `row` | `f(A + B) == f(A) + f(B)` | only inserted and deleted rows go through `f` |
| `key(k)` | the same, for splits that keep each value of `k` together | only groups whose key changed are recomputed |
| `merge(k)` | partial outputs combine by sum, max, min or a weighted mean (found by testing) | stored output is merged with `f` of the changes |
| `bilinear(a=b)` | for two inputs: linear in both, and co-keyed on columns `a`, `b` | a dimension change touches only matching rows |
| `left(a=b)` | linear in the main input only (left joins, semi-joins) | main-input changes go through deltas; side changes rerun |
| `global` | none of the above, or not deterministic | the step reruns in full |

Tables are bags of rows, and changes flow from step to step as rows to add and rows to remove. A passed test is evidence, not proof. So Cleave also audits steps, re-checks them on newly arrived rows, and demotes any step whose incremental result disagrees with a full run. The [paper](paper/cleave-paper.pdf) has the rules and proofs, and every place the method went wrong.

## Is it fast?

These numbers come from one 4 vCPU machine, synthetic logistics data with 1,000,000 rows, and the median of 3 refreshes. Each is compared with a full recompute in the same run.

| situation | Cleave | full recompute | version |
|---|---|---|---|
| one route's rate changed in a 2,000-row dimension table (inner join) | 0.988 s | 3.093 s | 0.4 |
| 0.01% of rows changed, cheap vectorized steps, from a 106 MB CSV | 1.315 s | 2.447 s | 0.3 |
| 0.01% of rows changed, per-row Python cleaning | 0.723 s | 3.360 s | 0.1 |
| known changes passed in (CDC mode), vectorized pipeline | 0.166 to 0.966 s | 2.345 to 2.996 s | 0.3 |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig6-v04-joins-dark.png">
  <img src="figures/fig6-v04-joins.png" alt="Rate-card updates through an inner join (bilinear), a left join and a black-box join, against a full recompute">
</picture>

Where it loses, so you know before you try:
- **Widespread changes:** at 10% of rows changed across the whole file, the vectorized pipeline took 3.456 s against 2.499 s for a full recompute. At 1% it was about even.
- **Re-sorted exports:** an export that is re-sorted every day gets no benefit from chunked reading.
- **First run:** probing makes the first run slower than a plain run (4.598 s against 2.803 s).

## When to use it

**A good fit:**
- Exports or files that mostly stay the same between runs.
- Dimension tables that change a few rows at a time.
- Steps that do real work per row: parsing, normalizing, lookups.
- No change log available, or one you want to plug in directly.

**Not a fit:**
- You need guarantees rather than tested evidence.
- Most of the data changes on every run.
- You need connectors, scheduling, retries or distributed execution. Cleave is a library a scheduler calls, not an orchestrator.

## Honest limits

- **One setup:** one machine, synthetic data, 3 refreshes per point, and no error bars.
- **My own tests:** I wrote the probe suites (exact in 165 of 165 runs for single-input steps and 55 of 55 for two-input steps, with duplicate injection), so those scores are optimistic.
- **Not reviewed:** no comparison against dbt, Enzyme or Materialize, and no peer review.
- **Float ties:** summing floats in a different order can flip a tie in a later rank. Keep money in integer cents.

## Version history

<details>
<summary><b>v0.4</b>: two inputs, and telling an inner join from a left join</summary>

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

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig6-v04-joins-dark.png">
  <img src="figures/fig6-v04-joins.png" alt="Figure 6: rate-card updates through an inner join, a left join and a black-box join">
</picture>

</details>

<details>
<summary><b>v0.3</b>: working on the weak points (chunked CSV, known changes, adaptive probing, Parquet state)</summary>

An outside review of v0.2 listed where Cleave loses to established tools. v0.3 goes after each point (paper §9, [results/v0.3/summary.md](results/v0.3/summary.md)):

| weak point | v0.3 change | measured (1,000,000 rows, 106 MB CSV) |
|---|---|---|
| slower than a rerun on cheap vectorized pipelines | `run_file`: content-defined chunks of the CSV; unchanged chunks are never parsed or hashed | 0.01% scattered change: 1.315 s vs 2.447 s full recompute (v0.2: 2.988 s). Now faster in 7 of 8 configurations; still slower at 10% scattered changes (3.456 s vs 2.499 s) |
| "if you have CDC, use something simpler" | `run_changes(inserted, deleted)`: no change detection | 0.166 to 0.966 s vs 2.345 to 2.996 s full recompute |
| discovery overhead | adaptive delta probing: rate halves after clean probes, forced by never-seen values | same detections as probing every refresh; projection scenario 1.93 s vs 3.36 s over 12 refreshes |
| production gaps | Parquet + JSON state (no unpickling), schema-change handling, JSON run log and `cleave log` | state 82.3 MB vs 289.5 MB; save slower (0.881 s vs 0.137 s) |

All 48 `run_file` refreshes were exact. Connectors, retries, scheduling and distributed execution are still out of scope: Cleave is a library a scheduler calls.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig5-v03-runtime-dark.png">
  <img src="figures/fig5-v03-runtime.png" alt="Figure 5: refreshing the vectorized pipeline from a CSV file">
</picture>

</details>

<details>
<summary><b>v0.2</b>: four extensions from related work (merge class, cost model, delta probing, deep fingerprints)</summary>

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

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig3-v02-runtime-dark.png">
  <img src="figures/fig3-v02-runtime.png" alt="Figure 3: v0.1 vs v0.2 on the aggregate pipeline">
</picture>

</details>

<details>
<summary><b>v0.1</b>: the first results, including where it lost</summary>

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

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="figures/fig1-runtime-dark.png">
  <img src="figures/fig1-runtime.png" alt="Figure 1: refresh time vs change rate for both pipelines">
</picture>

</details>

## Reproduce everything

<details>
<summary>Benchmark and figure commands</summary>

```bash
python -m pytest -q
python benchmarks/probe_suite.py                     # v0.1 classifier accuracy -> results/probe_suite.json
python benchmarks/runtime.py                         # v0.1 refresh timings (about 10 min)
python benchmarks/summarize.py                       # -> results/summary.md
python benchmarks/probe_suite.py v0.2                # -> results/v0.2/probe_suite.json
python benchmarks/runtime_v02.py aggregate           # also: per-row, vectorized (each about 25 min)
python benchmarks/detection_v02.py
python benchmarks/summarize_v02.py                   # -> results/v0.2/summary.md
python benchmarks/runtime_v03.py vectorized          # also: per-row (each about 12 min)
python benchmarks/detection_v03.py && python benchmarks/state_v03.py
cd benchmarks && python first_run_v03.py && cd ..
python benchmarks/summarize_v03.py                   # -> results/v0.3/summary.md
python benchmarks/join_suite_v04.py && python benchmarks/runtime_v04.py
python benchmarks/summarize_v04.py                   # -> results/v0.4/summary.md
python benchmarks/figures.py                         # -> figures/*.png|svg|pdf (light and dark)
python docs/media/make_demo_gif.py                   # -> docs/media/cleave-demo.gif
```

</details>

## Repository layout

```
cleave/        library: bag algebra, probes (single- and two-input), pipeline, CSV chunking, state, CLI
examples/      synthetic logistics data, a route dimension table, an example pipeline file
tests/         pytest suite
benchmarks/    probe suites, runtime benchmarks, detection experiments, figures
results/       raw JSON from every run quoted in the docs, with summary.md per version
figures/       paper figures (PNG 3200 px, SVG, PDF; light and dark) with alt text
docs/          design spec, publishing guide, launch posts, demo GIF
paper/         paper source (Markdown, LaTeX) and PDF
```

## Documents

- [Paper (PDF)](paper/cleave-paper.pdf) and [source](paper/cleave-paper.md)
- [Design specification](docs/design.md)
- [How to make a project like this public](docs/publishing.md)
- [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md)

## Cite

If you use Cleave or split probing, see [CITATION.cff](CITATION.cff) (GitHub's "Cite this repository" button uses it).

## License

Apache License 2.0. See [LICENSE](LICENSE).
