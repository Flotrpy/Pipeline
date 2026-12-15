---
title: "I built an incremental ETL tool that never reads your code. On cheap pipelines it lost to just rerunning everything"
tags: python, dataengineering, opensource, datascience
cover_image: "{{IMG}}/fig1-runtime.png"
---

Code, data and every result: https://github.com/Flotrpy/Pipeline

## The idea

Most small ETL jobs I've seen are a few Python functions that turn one DataFrame into another, run against a full export every day. When 100 rows out of a million change, the whole thing runs again.

Databases solved this long ago with incremental view maintenance: from a query's definition, they derive how input changes become output changes. But that needs a query plan to analyse. Tools that handle plain Python, like dbt incremental models or Palantir's `@incremental` decorator, ask you to write the incremental logic yourself.

My constraint: no change log from the source, no code analysis, no annotations, $0. Could a pipeline work out how to update a step *just by running it*?

## How it works

Cleave runs each step on random halves of a sample of real input and checks whether the halves' outputs add up to the whole:

- **row**: `f(A + B) == f(A) + f(B)` for any split. Refresh by running `f` only on inserted and deleted rows.
- **key(k)**: the same identity, but only for splits that keep each value of column `k` on one side. Refresh by rerunning only the groups that changed.
- **merge(k)** (v0.2): per key, the output columns combine by sum, max, min or a count-weighted mean. Cleave finds which by testing. Refresh by combining the stored output with `f` of the changed rows.
- **global**: nothing held. Rerun in full.

Tables are bags of rows, so changes flow from step to step as "rows to add, rows to remove". Since a passed test is evidence, not proof, an audit occasionally reruns a step in full and demotes it if the results disagree.

```
export ──hash rows──▶ Δ(+ins, −del)
   ▼
clean [row] ──Δ──▶ route_stats [key(route)] ──Δ──▶ cost_share [global] ──▶ output
   each class found by probing; nothing declared
```

## First results

These come from one machine: 4 vCPU Xeon @ 2.30 GHz, Python 3.13.18, pandas 3.0.5, numpy 2.5.3, polars 2.2.0. The data is a synthetic 1,000,000-row logistics export, and each point is the median of 3 refreshes.

![Line charts of refresh time against change rate. Vectorized pipeline: Cleave about 0.75 to 0.94 s, full rerun about 0.55 to 0.60 s. Per-row pipeline: Cleave 0.72 to 1.36 s, full rerun about 3.3 to 3.5 s.]({{IMG}}/fig1-runtime.png)

| pipeline | rows changed | Cleave | full rerun |
|---|---|---|---|
| per-row Python cleaning | 0.01% | 0.723 s | 3.360 s |
| per-row Python cleaning | 10% | 1.357 s | 3.544 s |
| vectorized pandas only | 0.01% | 0.751 s | 0.597 s |
| vectorized pandas only | 1% | 0.940 s | 0.551 s |

With no change log, Cleave has to hash every row of the export to find what changed. When the steps are cheap vectorized pandas, that hashing costs more than just rerunning. Cleave only wins when a step does real per-row work.

Correctness: 47 of 48 refreshes were bag-identical to a full rerun. The one exception is below.

## What it found

These are things the probe found or forced me to fix. Each one is pinned by a test or a script in the repo.

| finding | minimal repro | pinned by |
|---|---|---|
| `drop_duplicates()` is mergeable (max/first), not row-local | probe on a sample with injected duplicate rows | `tests/test_probe.py` |
| my own example's `rank(method="first")` depended on row order | shuffle the input, compare bags | order check in `probe()` |
| two routes with an identical $92,157.43 total ranked differently from a full rerun | `benchmarks/investigate_tie.py` | the script prints both float totals |
| v0.1 ignored edits to helper functions: changing `normalize_address`'s lookup table did not trigger a reprobe | `fingerprint()` before and after the edit | `test_fingerprint_follows_helpers_and_constants` |

Candidates, not confirmed: on the merge pipeline, 7 of 36 refreshes did not match a full rerun end to end. Every individual step still matched its own recompute in all 324 refreshes. I traced one mismatch to a float rank tie. The other six I attribute to the same cause but did not trace one by one.

## Where my tool lied to me

1. **`drop_duplicates()` passed as row-local** in 5 of 5 seeds. The sample had no duplicate rows, so on that sample dedup *is* the identity. Fix: inject re-sampled duplicates into every probe sample. Unsafe results went from 5 of 130 to 0 of 130.
2. **A `(route, carrier)` grouping was reported as just `route`.** That was valid but coarser than necessary, because my candidate search never tried that pair. Fix: once a key passes, try refining it with each other column.
3. **Float ties.** Summing in a different row order gave one route `92157.43000000001` and its twin `92157.43`, so ranks flipped. There's no real fix; keep money in integer cents.
4. **The delta probe missed a dedup on a projection.** v0.2 re-checks each step on arriving rows, and I first matched them only against exact-duplicate old rows. The real collision shared one column. Fix: match on any shared column value.
5. **A re-probe picked a key that only works on my data.** After catching that dedup bug, it chose `(cost_per_kg, weight_kg)`, which holds only because my test rows copy existing costs. I left this unfixed and documented it.

## Version 0.2: borrowing from the papers

I took one mechanism each from the closest prior work and turned it into a test on a black box. The merge class comes from the OOPSLA 2025 homomorphism calculus. A learned cost model replaces Enzyme's plan-based one (SIGMOD 2026). Delta probing comes from metamorphic testing. Deeper code fingerprints come from CocoIndex.

![Line charts of refresh time for the aggregate pipeline. v0.2 with merge and cost model is lowest at most points; delta probing adds 0.54 to 0.99 s.]({{IMG}}/fig3-v02-runtime.png)

| change, 1,000,000 rows | v0.1 | merge + cost | + delta probe |
|---|---|---|---|
| aggregate pipeline, append-only 1% | 0.929 s | 0.539 s | 1.256 s |
| per-row pipeline, random 1% | 1.024 s | 0.745 s | 1.194 s |

![Bars of refreshes with wrong output out of 12. Late corrections: none 9.0, audit 3.2, delta probe 0. Projection dedup: 12.0, 5.7, 0. Size switch: 9.0, 3.2, 9.0. With both audit and delta probe: 0, 0 and 6.7.]({{IMG}}/fig4-detection.png)

I planted three wrong classifications. Delta probing caught two of them on the first refresh where the bad data arrived, so no wrong output was ever kept. It completely missed a step that behaves differently above a size limit; only the full audit can see that. It also costs 0.35 to 0.48 s per step per refresh.

## What I'd tell myself at the start

- Profile before guessing. I assumed the transforms were the cost; it was hashing.
- A probe can only fail on data the sample contains. Put the hard cases in the sample.
- Measure where your method loses, and print it next to where it wins.
- Floats will break your "exact match" check eventually. Decide in advance what equality means.
- Re-read the closest papers after v0.1. Each one had a mechanism worth stealing.

## Honest limits

- One machine, one synthetic dataset, 3 refreshes per point, no error bars.
- Full-rerun times varied between sessions (3.360 s vs 4.372 s for the same case), so I only compare within a run.
- I wrote both probe suites (26 and 33 transforms) and the fixes. The 165 of 165 exact score is optimistic.
- Probing finds counterexamples; it cannot prove a step is safe.
- Single-input steps only, in memory, no comparison against Enzyme, dbt or Materialize.
- Nobody else has reviewed this. It's a preprint by one person.

## Try it

```bash
git clone https://github.com/Flotrpy/Pipeline.git && cd Pipeline
python -m pip install -e ".[dev]"
python -m pytest -q
python examples/make_data.py data 200000
cleave probe --pipeline examples/pipeline_logistics.py --input data/day1.csv
cleave run --pipeline examples/pipeline_logistics.py --input data/day1.csv --output out/routes.csv
cleave run --pipeline examples/pipeline_logistics.py --input data/day2.csv --output out/routes.csv
```

The paper with every table is in `paper/cleave-paper.pdf`. I'd like to hear about transforms that fool the probe.
