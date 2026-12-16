<!-- title -->
Show HN: Cleave, incremental ETL that tests each step to learn how to update it
<!-- url -->
https://github.com/Flotrpy/Pipeline
<!-- first comment -->
Hi HN. Cleave refreshes a pandas pipeline incrementally without reading its code, without a change log, and without annotations.

How: for each step f, it samples real input and checks on random splits whether f(A) + f(B) equals f(A + B) as bags of rows. If that holds for any split, the step is row-local and only changed rows go through it. If it holds only when each key value stays on one side, only the touched groups rerun. If output columns combine by sum, max, min or a count-weighted mean (found by testing), partial results are merged. Otherwise the step reruns in full. Changes flow between steps as signed bags, and an audit occasionally reruns a step in full to catch wrong classifications.

The interesting failure: v0.1 lost to just rerunning cheap vectorized pipelines (0.751 s vs 0.597 s at 0.01% changed), because with no change log it hashed every row to find the diff. v0.3 splits the CSV export into content-defined chunks (rsync-style) with BLAKE2b digests and only parses chunks it hasn't seen. Measured from a 106 MB CSV with 1M rows, 4 vCPU, pandas 3.0.5, polars 2.2.0, median of 3:
- 0.01% scattered change: 1.315 s vs 2.447 s full rerun
- 0.1% appended: 1.000 s vs 2.408 s
- 10% scattered: 3.456 s vs 2.499 s, so it still loses there
- known changes (CDC mode): 0.166 to 0.966 s
All 48 v0.3 refreshes matched a full rerun exactly.

Caveats: one machine, synthetic data, probe suites I wrote myself, and probing finds counterexamples but proves nothing. The paper (preprint, not reviewed) and every raw result are in the repo, including the cases where it loses.

I'd especially like transforms that fool the probe, and real exports to test the chunking on.
