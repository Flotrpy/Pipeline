<!-- post 1/6 | attach: fig5-v03-runtime.png -->
I built Cleave, an incremental ETL tool that never reads your code. v0.1 lost to just rerunning cheap pandas pipelines.

v0.3 reads only the parts of the CSV export that changed. Now the cheap pipeline wins 7 of 8 configurations.

<!-- post 2/6 | attach: none -->
How it works: run each step on random halves of the data. If f(A)+f(B) equals f(A+B), the step is row-local: only new and deleted rows go through it. If that holds only per route, only touched routes rerun. If neither holds, rerun the step.

<!-- post 3/6 | attach: fig1-runtime.png -->
Why v0.1 lost: with no change log, it hashed all 1M rows to find what changed.

Vectorized pipeline, 0.01% changed: 0.751 s vs 0.597 s for a full rerun.

The transforms were never the cost. Reading the input was.

<!-- post 4/6 | attach: none -->
v0.3 splits the CSV into content-defined chunks and fingerprints each. Chunks seen before are never parsed.

106 MB export, 0.01% changed: 1.315 s vs 2.447 s full rerun (68 of 15,723 chunks parsed). 0.1% appended: 1.000 s vs 2.408 s.

<!-- post 5/6 | attach: fig4-detection.png -->
It also checks itself. A step wrongly classified as mergeable got caught by re-testing the arriving rows on the first bad refresh, every run.

A step that only misbehaves above a size limit is invisible to that check. Only a full audit catches it.

<!-- post 6/6 | attach: none -->
Limits: one machine, synthetic data, 3 runs per point, test suites I wrote, still slower at 10% scattered changes (3.456 s vs 2.499 s), and probing can't prove safety.

Code, data, paper: https://github.com/Flotrpy/Pipeline
