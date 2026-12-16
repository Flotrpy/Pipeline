---
title: "My incremental ETL tool lost to just rerunning the pipeline. Reading only the changed parts of the file fixed most of that"
tags: python, dataengineering, opensource, datascience
cover_image: "{{IMG}}/fig5-v03-runtime.png"
---

Code, data and every result: https://github.com/Flotrpy/Pipeline

## The idea

Most small ETL jobs I've seen are a few Python functions that turn one DataFrame into another, run against a full export every day. When 100 rows out of a million change, everything runs again.

Databases solved this long ago with incremental view maintenance, but that needs a query plan to analyse. Tools that handle plain Python ask you to declare keys and write the merge logic yourself.

My constraints: no change log, no code analysis, no annotations, $0. Could a pipeline work out how to update each step *just by running it*?

## How it works

Cleave runs each step on random halves of a sample of real input and checks whether the halves' outputs add up to the whole:

- **row**: `f(A + B) == f(A) + f(B)` for any split. Run `f` only on inserted and deleted rows.
- **key(k)**: the same, but only for splits that keep each value of column `k` on one side. Rerun only the groups that changed.
- **merge(k)**: output columns combine by sum, max, min or a count-weighted mean, found by testing. Combine stored output with `f` of the changed rows.
- **global**: nothing held. Rerun it.

Changes flow between steps as "rows to add, rows to remove". A passed test is evidence, not proof, so an audit sometimes reruns a step in full and demotes it if the results disagree.

```
export ──find the change──▶ Δ(+ins, −del)
   ▼
clean [row] ──Δ──▶ route_stats [key(route)] ──Δ──▶ cost_share [global] ──▶ output
```

## First results: it lost where it mattered most

These numbers come from one machine: 4 vCPU Xeon @ 2.30 GHz, Python 3.13.18, pandas 3.0.5, numpy 2.5.3 and polars 2.2.0. The data is a synthetic 1,000,000-row logistics export, and each point is the median of 3 refreshes.

![Line charts of refresh time against change rate. Vectorized pipeline: Cleave about 0.75 to 0.94 s, full rerun about 0.55 to 0.60 s. Per-row pipeline: Cleave 0.72 to 1.36 s, full rerun about 3.3 to 3.5 s.]({{IMG}}/fig1-runtime.png)

| v0.1, data already in memory | rows changed | Cleave | full rerun |
|---|---|---|---|
| per-row Python cleaning | 0.01% | 0.723 s | 3.360 s |
| vectorized pandas only | 0.01% | 0.751 s | 0.597 s |

With no change log, Cleave hashed every row of the export to find what changed, and on cheap vectorized steps that cost more than just rerunning them.

## Making it win: v0.2 and v0.3

**v0.2** borrowed one mechanism each from the closest prior work:
- **Merge class:** from the OOPSLA 2025 homomorphism calculus.
- **Learned cost model:** in place of Enzyme's plan-based one (SIGMOD 2026).
- **Delta probing:** re-checking each step on the rows that just arrived, from metamorphic testing.
- **Helper-aware code fingerprints:** from CocoIndex.

A 1% append on an aggregation pipeline went from 0.929 s to 0.539 s.

**v0.3** went after the fixed cost directly. A full rerun has to read the export file, so I compared from the CSV on disk. Cleave now splits the raw bytes into content-defined chunks of lines and fingerprints each chunk. Chunks it has seen before are never parsed or hashed. Identical rows on both sides cancel, so the change is exact.

![Line charts for the vectorized pipeline refreshed from a 106 MB CSV. Scattered changes: v0.3 rises from 1.32 s at 0.01% to 3.46 s at 10%, above the full recompute between 1% and 10%. Known changes stay between 0.75 and 0.97 s. Append only: v0.3 between 1.00 and 1.49 s.]({{IMG}}/fig5-v03-runtime.png)

| vectorized, from a 106 MB CSV | full rerun | v0.2 | v0.3 | known changes |
|---|---|---|---|---|
| 0.01% scattered | 2.447 s | 2.988 s | 1.315 s | 0.754 s |
| 1% scattered | 2.409 s | 2.587 s | 2.325 s | 0.820 s |
| 10% scattered | 2.499 s | 2.830 s | 3.456 s | 0.966 s |
| 0.1% appended | 2.408 s | 3.130 s | 1.000 s | 0.217 s |

The cheap pipeline now beats a full rerun in 7 of 8 configurations. At 0.01%, Cleave parsed 68 of 15,723 chunks. "Known changes" is a new mode for when you do have a CDC feed: it skips change detection entirely. All 48 v0.3 refreshes matched a full rerun exactly.

## What it found

| finding | minimal repro | pinned by |
|---|---|---|
| `drop_duplicates()` is mergeable (max/first), not row-local | probe a sample with injected duplicate rows | `tests/test_probe.py` |
| v0.1 ignored edits to helper functions | change `normalize_address`'s lookup table, compare fingerprints | `test_fingerprint_follows_helpers_and_constants` |
| a "latest version per shipment" step was wrongly classed mergeable | version-2 corrections arrive at refresh 4 | delta probe caught it at refresh 4, every run |

Candidates, not confirmed: in v0.2, 7 of 36 merge-pipeline refreshes didn't match a full rerun end to end. Every individual step still matched its own recompute in all 324 refreshes. I traced one to a float rank tie and attribute the rest to the same cause.

## Where my tool lied to me

1. **`drop_duplicates()` passed as row-local in 5 of 5 seeds.** The sample had no duplicates to fail on. The fix was to inject duplicates into every probe sample: unsafe results went from 5 of 130 to 0.
2. **Float ties.** Two routes totalling exactly $92,157.43 got different ranks, because summing in another order gave one of them `92157.43000000001`. Keep money in integer cents.
3. **My first chunked reader lost at 1% scattered changes** (2.646 s vs 2.356 s): parsing thousands of small pieces is slower than one `read_csv`. The fix was one full parse when more than 35% of chunks changed.
4. **The first run got much slower** (8.1 s vs 2.3 s for a plain run) because new value tracking stringified every column. With a cardinality check first it's 4.6 s vs 2.8 s.
5. **A code reviewer found three real bugs in v0.2.** A `first` column kept a stale value after deletions, missing keys joined the wrong probe group, and loading state after removing a step returned stale output. Each one is fixed with a regression test.
6. **A size-dependent bug is invisible to delta probing.** Its checks run on a few hundred rows. Only the full audit catches it, and in my v0.3 run it never did in 4 of 10 seeds.

## What I'd tell myself at the start

- Profile before guessing. I assumed the transforms were the cost; it was reading the input.
- Compare against what a real rerun does, file read included.
- A probe can only fail on data the sample contains.
- Print where your method loses next to where it wins.
- Re-read the closest papers after v0.1. Each had something worth borrowing.

## Honest limits

- One machine, one synthetic dataset, 3 refreshes per point, no error bars. Timings varied between sessions, so I only compare within a run.
- I wrote the probe suites and the fixes, so the 165 of 165 exact score is optimistic.
- Probing finds counterexamples; it can't prove a step is safe.
- Chunked reading is for newline-delimited CSV whose bytes mostly stay put; a re-sorted export gets nothing.
- No connectors, retries, scheduling or distributed execution. No comparison against dbt, Enzyme or Materialize. Not peer reviewed.

## Try it

```bash
git clone https://github.com/Flotrpy/Pipeline.git && cd Pipeline
python -m pip install -e ".[dev]"
python -m pytest -q
python examples/make_data.py data 200000
cleave run --pipeline examples/pipeline_logistics.py --input data/day1.csv --output out/routes.csv
cleave run --pipeline examples/pipeline_logistics.py --input data/day2.csv --output out/routes.csv
cleave log
```

The paper with every table is in `paper/cleave-paper.pdf`. I'd like to hear about transforms that fool the probe.
