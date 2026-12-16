I built Cleave, an open-source incremental ETL tool for plain Python pipelines, and v0.3 is out.

Most small ETL jobs rerun every step on the whole export each day, even when only a few rows changed. Cleave needs no change log, no analysable SQL and no hand-written merge logic. It runs each step on random halves of a sample of real data and checks whether the outputs add up. That tells it whether a step can be updated row by row, per group, by merging partial results, or only by a full rerun.

The honest part: the first version lost to just rerunning cheap vectorized pandas pipelines, because finding the change meant hashing all 1,000,000 rows. Version 0.3 splits the CSV export into content-defined chunks and never parses chunks it has seen before. A 0.01% change now refreshes in 1.315 s against 2.447 s for a full rerun, and the cheap pipeline wins 7 of 8 tested configurations. It still loses at 10% scattered changes. With a CDC feed, a new mode skips change detection entirely.

Limits: one machine, synthetic data, test suites I wrote myself, and probing can find problems but cannot prove a step is safe. Not peer reviewed.

Code, data, results and the paper: https://github.com/Flotrpy/Pipeline

#DataEngineering #Python #ETL #OpenSource
