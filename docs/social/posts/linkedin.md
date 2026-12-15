I built Cleave, an open-source incremental ETL tool for plain Python pipelines.

Most small ETL jobs rerun every step on the whole export each day, even when only a few rows changed. Existing incremental tools need analysable SQL, a change log, or hand-written merge logic. Cleave needs none. It runs each step on random halves of a sample of real data and checks whether the outputs add up. That tells it whether a step can be updated row by row, per group, by merging, or only by a full rerun.

On a synthetic 1,000,000-row logistics export, a pipeline with per-row Python cleaning refreshed in 0.723 s against 3.360 s for a full rerun when 0.01% of rows changed. With only fast vectorized pandas steps, Cleave was slower (0.751 s against 0.597 s), because hashing the export to find changes costs more than rerunning. 47 of 48 refreshes matched a full rerun exactly; the one miss was a floating-point tie.

Version 0.2 adapts ideas from recent research and tools, which cut an append-only refresh from 0.929 s to 0.539 s and caught two of three planted errors on the first refresh they mattered.

Limits: one machine, synthetic data, test suites I wrote, and probing can find problems but cannot prove a step is safe. Not peer reviewed.

Code, data, results and the paper: https://github.com/Flotrpy/Pipeline

#DataEngineering #Python #ETL #OpenSource
