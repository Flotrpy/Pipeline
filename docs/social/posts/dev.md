---
title: "My ETL tool can tell an inner join from a left join just by running it, and that decides how it updates them"
tags: python, dataengineering, opensource, datascience
cover_image: "{{IMG}}/fig6-v04-joins.png"
---

Code, data and every result: https://github.com/Flotrpy/Pipeline

![Terminal recording of real Cleave output: cleave probe classifies three steps, a first run processes every row, a refresh after 0.1% of rows changed reads 134 of 3,093 file chunks, and cleave log lists both runs.]({{IMG}}/cleave-demo.gif)

## The idea

Most small ETL jobs I've seen are a few pandas functions run against a full export every day. When 100 rows out of a million change, everything runs again.

Databases solved this long ago with incremental view maintenance, but that needs a query plan to analyse. Tools that handle plain Python make you declare keys and write the merge logic yourself.

My constraints: no change log, no code analysis, no annotations, $0. Could a pipeline work out how to update each step *just by running it*?

## How it works

Cleave runs each step on random halves of a sample of real input and checks whether the halves' outputs add up to the whole:

- **row**: `f(A + B) == f(A) + f(B)` for any split, so only changed rows go through `f`;
- **key(k)**: the same, but only for splits that keep each value of `k` together, so only touched groups rerun;
- **merge(k)**: outputs combine by sum, max, min or a count-weighted mean, so the stored output is merged with the change;
- **global**: none of these held, so the step reruns.

Changes flow between steps as "rows to add, rows to remove". A passed test is evidence, not proof, so audits rerun steps in full now and then.

## The new part: two inputs

Real pipelines join facts to dimension tables, and dimensions change: one route's rate goes up. For a step `f(shipments, routes)`, Cleave now tests three identities:

- **linear in shipments**: splitting the shipments splits the output;
- **linear in routes**: splitting the routes splits the output;
- **co-keyed**: splitting both tables by the same key values splits the output. Cleave finds the column pair itself, even a renamed one like `route` against `route_id`.

Pass all three and the step is **bilinear**. A rate change for one route then only reprocesses that route's shipments:

```
f(A', B') = f(A, B) − f(ΔA⁻, B) + f(ΔA⁺, B) − f(A', ΔB⁻) + f(A', ΔB⁺)
```

Here is what surprised me. An inner join passes all three. A **left join fails the second test**: split the routes table, and a shipment whose route is missing from one half comes out once per half, with empty columns. So Cleave learns from behaviour alone that a dimension change can flow through an inner join row by row, but a left join has to rerun. Semi-joins, anti-joins and steps that use an average over the whole side table land in the same "left" class. Nobody declares which is which.

## First results

These numbers come from one machine: 4 vCPU Xeon @ 2.30 GHz, Python 3.13.18, pandas 3.0.5, numpy 2.5.3, polars 2.2.0 and pyarrow 26.0.1. The data is a synthetic logistics export of 1,000,000 shipments, and each point is the median of 3 refreshes.

![Grouped bars of refresh time for rate updates of 1, 20 and 200 routes. Full recompute about 2.9 to 3.1 s, join as black box about 1.3 to 1.4 s, left join about 1.2 to 1.35 s, inner join about 0.9 to 1.0 s.]({{IMG}}/fig6-v04-joins.png)

| one route's rate changed (2,000-row route table) | time | rows through the join |
|---|---|---|
| inner join (probed bilinear) | 0.988 s | 1,036 |
| left join (probed left: reruns the step) | 1.338 s | 997,310 |
| same join treated as a black box | 1.399 s | 997,310 |
| full recompute | 3.093 s | 997,310 |

Earlier versions set this up:

| change | Cleave | full recompute |
|---|---|---|
| v0.1: 0.01% changed, per-row Python cleaning, data in memory | 0.723 s | 3.360 s |
| v0.1: 0.01% changed, cheap vectorized steps | 0.751 s | 0.597 s |
| v0.3: the same cheap pipeline, from a 106 MB CSV | 1.315 s | 2.447 s |

v0.1 lost on cheap pipelines because, with no change log, it hashed every row to find what changed. v0.3 splits the CSV into content-defined chunks and never parses chunks it has seen before.

## What it found

| finding | minimal repro | pinned by |
|---|---|---|
| inner join is bilinear, left join is only left-linear | `probe_join(enrich, facts, routes)` vs `enrich_left` | `test_probe_tells_inner_from_left_join` |
| a renamed join key is found | side table with `route_id` | `test_probe_finds_a_renamed_join_key` |
| one rate change touches only that route's shipments | change 1 route, count rows passed to `f` | `test_rate_change_touches_only_matching_rows` |
| `drop_duplicates()` is mergeable, not row-local | probe with duplicate rows injected | `tests/test_probe.py` |

**Candidates, not confirmed:** all 18 join-pipeline refreshes per variant matched a full recompute after rounding floats to 6 decimals, but only 11 of 18 matched exactly. The misses are identical in all three variants, including the one that reruns the join in full, which points at float sums in the region totals downstream. I haven't traced each one.

## Where my tool lied to me

1. **`drop_duplicates()` passed as row-local in 5 of 5 seeds** because the sample had no duplicates to fail on. The fix: inject duplicates into every probe sample.
2. **The same thing happened on the second input.** A semi-join and a "dedupe the side table, then join" step passed as bilinear in all 5 seeds. The route table has one row per route, so nothing could expose them. Injecting duplicates into both inputs took the two-input suite from 45 of 55 exact (10 unsafe) to 55 of 55.
3. **Float ties.** Two routes totalling exactly $92,157.43 got different ranks because summing in another order gave one of them `92157.43000000001`.
4. **A code reviewer found real bugs twice:** a stale merged value after deletions in v0.2, and side tables missing from old-format state files in v0.4. Each one is fixed with a regression test.
5. **Not every case wins.** At 1% scattered fact changes, the inner-join pipeline's median (3.205 s) was slower than a full recompute (3.079 s).

## What I'd tell myself at the start

- Profile before guessing. The cost was reading the input, not the transforms.
- Compare against what a real rerun does, file read included.
- A probe can only fail on data the sample contains. That holds for every input.
- Print where your method loses right next to where it wins.
- The interesting results came from behaviour I didn't plan for, like the left join failing a test.

## Honest limits

- One machine, synthetic data, 3 refreshes per point, no error bars. Timings varied between sessions, so I only compare within a run.
- I wrote both probe suites (165 of 165 and 55 of 55 exact), so the scores are optimistic.
- Probing finds counterexamples; it can't prove a step is safe.
- Side tables are hashed in full whenever they're passed, so they should be dimension-sized. Joins between two pipeline-internal tables aren't supported.
- No connectors or scheduling, no comparison against dbt, Enzyme or Materialize. Not peer reviewed.

## Try it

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

The paper with every table is in `paper/cleave-paper.pdf`. I'd especially like joins or transforms that fool the probe.
