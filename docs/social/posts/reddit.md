<!-- subreddit -->
r/dataengineering
<!-- title -->
I built an incremental refresh tool for pandas pipelines that figures out by itself whether a join can take a dimension update by delta (inner) or must rerun (left)
<!-- body -->
Side project. Most small ETL jobs I see are pandas functions run against a full daily export, and they rerun everything when a handful of rows change, including when one row of a dimension table changes.

Cleave treats each step as a black box. It runs the step on random splits of a sample and checks whether the outputs add up, which sorts the step into row-local, per-key, mergeable, or rerun-everything. No CDC required, no SQL plan, no annotations.

The new part is joins. For f(facts, dimension) it tests three things: linearity in the facts, linearity in the dimension, and a shared key, whose column pair it finds itself. An inner join passes all three, so a dimension change only reprocesses the matching fact rows. A left join fails the second test, because unmatched fact rows come out once per half of a split dimension table. So Cleave reruns that step on dimension changes. Semi-joins, anti-joins and "average over the whole side table" steps land in the same class.

One route's rate changed in a 2,000-row route table, joined to 1M shipments read from CSV (4 vCPU, pandas 3.0.5, polars 2.2.0, median of 3 refreshes):

| | time | rows through the join |
|---|---|---|
| inner join | 0.988 s | 1,036 |
| left join | 1.338 s | 997,310 |
| join as a black box | 1.399 s | 997,310 |
| full recompute | 3.093 s | 997,310 |

Where it falls short:
- At 1% scattered fact changes it was slower than a full recompute (3.205 s vs 3.079 s). Parsing that many changed chunks of the CSV costs more than one read.
- A semi-join and a dedupe-then-join first passed as safe because the route table had no duplicates. Injecting duplicates into both inputs fixed it.
- Side tables are hashed in full each time they're passed, so they should be dimension-sized. Joins between two pipeline-internal tables aren't supported.
- One machine, synthetic data, test suites I wrote, no comparison against dbt or Materialize, no connectors or scheduling (it's a library), not peer reviewed.

Code, raw results and the paper: https://github.com/Flotrpy/Pipeline

I'd like feedback, especially joins from real pipelines that break the probe.
