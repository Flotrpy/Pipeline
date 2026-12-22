I built Cleave, an open-source incremental ETL tool for plain Python pipelines, and version 0.4 is out.

Most small ETL jobs rerun every step on the whole export each day, even when a handful of rows changed. Cleave needs no change log, no analysable SQL and no hand-written merge logic. It runs each step on random halves of a sample of real data and checks whether the outputs add up. That decides whether the step is updated row by row, per group, by merging partial results, or rerun.

The new part covers joins. For a step that combines shipments with a route table, Cleave tests whether it is linear in each input and finds the shared key itself. An inner join passes, so when one route's rate changes, only that route's shipments are reprocessed: 0.988 s against 3.093 s for a full recompute on 1,000,000 shipments. A left join fails one of the tests, so Cleave knows it must rerun that step. Nobody declares which is which.

Limits: one machine, synthetic data, test suites I wrote myself, still slower at 1% scattered changes, and probing finds problems but cannot prove a step is safe. Not peer reviewed.

Code, data, results and the paper: https://github.com/Flotrpy/Pipeline

#DataEngineering #Python #ETL #OpenSource
