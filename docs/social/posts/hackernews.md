<!-- title -->
Show HN: Cleave, incremental ETL that tests each step to learn how to update it
<!-- url -->
https://github.com/Flotrpy/Pipeline
<!-- first comment -->
Hi HN. Cleave refreshes a pandas pipeline incrementally without reading its code, without a change log from the source, and without annotations.

How: for each step f, it samples real input and checks whether f(A) + f(B) equals f(A + B) as bags of rows, on random splits. If that holds for any split, the step is row-local and runs only on inserted and deleted rows. If it holds only for splits that keep each key value on one side, only the touched groups rerun. If output columns combine by sum, max, min or a count-weighted mean (found by testing), Cleave merges partial results. Otherwise it reruns the step. Changes flow between steps as signed bags. An audit occasionally reruns a step in full and demotes it on a mismatch.

Results (1M synthetic rows, 4 vCPU, pandas 3.0.5, polars 2.2.0, median of 3):
- per-row Python cleaning, 0.01% changed: 0.723 s vs 3.360 s full rerun
- vectorized pandas only: 0.751 s vs 0.597 s, so Cleave is slower. With no change log it hashes every row, and that costs more than rerunning cheap steps.
- 47 of 48 refreshes matched a full rerun exactly; the miss was a float tie in a rank.

Where the probe lied: drop_duplicates() passed as row-local because the sample had no duplicates. Injecting duplicates fixed that, and the README lists the other failures.

Caveats: one machine, synthetic data, probe suites I wrote myself, and probing finds counterexamples but proves nothing. The paper (preprint, not reviewed) is in the repo.

I'd especially like transforms that fool the probe.
