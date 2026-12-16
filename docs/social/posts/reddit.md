<!-- subreddit -->
r/dataengineering
<!-- title -->
My incremental refresh tool for pandas pipelines lost to just rerunning them. Reading only the changed chunks of the CSV fixed most of that (numbers inside)
<!-- body -->
Side project: most small ETL jobs I see are pandas functions run against a full daily export, and they rerun everything when a handful of rows change.

Cleave treats each step as a black box. It runs the step on random splits of a sample and checks whether f(A) + f(B) == f(A + B) as bags of rows. That sorts the step into row-local (process only changed rows), key-local (rerun touched groups, and it finds the key column), merge (combine partial aggregates, with the combiner found by testing), or global (rerun). No CDC, no SQL plan, no annotations.

The first version lost on cheap pipelines. Without a change log it hashed all 1M rows to find the diff, which cost more than rerunning fast vectorized steps. v0.3 splits the CSV export into content-defined chunks, fingerprints each, and only parses chunks it hasn't seen before.

Vectorized pipeline refreshed from a 106 MB CSV (1M rows, 4 vCPU, pandas 3.0.5, polars 2.2.0, median of 3 refreshes; every time includes reading the export):

| change | full rerun | hash every row (v0.2) | chunked (v0.3) | known changes |
|---|---|---|---|---|
| 0.01% scattered | 2.447 s | 2.988 s | 1.315 s | 0.754 s |
| 1% scattered | 2.409 s | 2.587 s | 2.325 s | 0.820 s |
| 10% scattered | 2.499 s | 2.830 s | 3.456 s | 0.966 s |
| 0.1% appended | 2.408 s | 3.130 s | 1.000 s | 0.217 s |

The 10% row matters for this sub: once changes are spread across the whole file, every chunk is dirty and you pay a full parse plus bookkeeping. Same if your export is re-sorted every day. If you have a CDC feed, the "known changes" mode skips detection entirely.

Things that went wrong, all documented in the repo:
- drop_duplicates() was classified row-local because the probe sample had no duplicates. The fix was to inject duplicates.
- Float ties: summing in a different order flipped a rank between two routes with identical totals. Keep money in integer cents.
- A step that only misbehaves above a size limit is invisible to the cheap re-checks. Only the full audit catches it.
- A code reviewer found three real bugs in v0.2, now fixed with regression tests.

Limits: one machine, synthetic data, my own test suites, not compared against dbt/Enzyme/Materialize, no connectors or scheduling (it's a library), not peer reviewed.

Code, raw results and the paper: https://github.com/Flotrpy/Pipeline

Feedback welcome, especially real exports or transforms that break it.
