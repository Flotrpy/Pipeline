<!-- subreddit -->
r/dataengineering
<!-- title -->
I built an incremental refresh tool for plain pandas pipelines that infers how to update each step by testing it. It loses on cheap pipelines, and here are the numbers
<!-- body -->
I've been working on a side project about a question I kept running into: most small ETL jobs are pandas functions run against a full daily export, and they rerun everything even when a handful of rows changed.

Cleave treats each step as a black box. It runs the step on random splits of a sample of the real input and checks whether f(A) + f(B) == f(A + B) as bags of rows. That sorts each step into one of four classes: row-local (process only changed rows), key-local (rerun only touched groups, and it finds the key column), merge (combine partial results by sum, max, min or a count-weighted mean, found by testing), or global (rerun). No CDC, no SQL plan, no annotations.

Numbers (synthetic 1M-row logistics export, 4 vCPU, pandas 3.0.5, polars 2.2.0, median of 3 refreshes):

| pipeline | rows changed | Cleave | full rerun |
|---|---|---|---|
| per-row Python cleaning | 0.01% | 0.723 s | 3.360 s |
| per-row Python cleaning | 10% | 1.357 s | 3.544 s |
| vectorized pandas only | 0.01% | 0.751 s | 0.597 s |

The vectorized row is the important one for this sub. Without a change log you have to hash the whole export to find the diff, and that floor (roughly 0.6 to 0.7 s per refresh at 1M rows here) beats any savings when the steps are already fast. If your source gives you CDC, use it.

Things that went wrong, all in the repo:
- drop_duplicates() was classified row-local because the probe sample had no duplicates. Injecting duplicates fixed it.
- Float ties: summing in a different order flipped a rank between two routes with the same total. Keep money in integer cents.
- v0.2 checks each refresh on the newly arrived rows. It caught a "keep latest version per shipment" step that had been wrongly classified as mergeable, but it completely misses bugs that only appear above a table-size limit.

Limits: one machine, synthetic data, my own test suites, not compared against dbt/Enzyme/Materialize, not peer reviewed.

Code, data, raw results and the paper: https://github.com/Flotrpy/Pipeline

Would love feedback, and especially real-world transforms that break the probe.
