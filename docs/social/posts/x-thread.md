<!-- post 1/5 | attach: fig1-runtime.png -->
I built Cleave, an incremental ETL tool that never reads your code. It runs each pipeline step on random halves of the data and checks whether the outputs add up, then updates only what changed.

On cheap pandas pipelines it lost to just rerunning.

<!-- post 2/5 | attach: none -->
If f(A)+f(B) equals f(A+B) for any split, the step is row-local: run it on new and deleted rows only. If it holds only when each route stays on one side, rerun only touched routes. If neither holds, rerun it all.

<!-- post 3/5 | attach: fig2-probe.png -->
The probe lied once. drop_duplicates() passed as row-local in 5 of 5 seeds, because the sample had no duplicate rows to fail on.

The fix was to inject duplicates into every probe sample. Unsafe results went from 5 of 130 to 0 of 130.

<!-- post 4/5 | attach: fig3-v02-runtime.png -->
1M rows, median of 3:
per-row cleaning, 0.01% changed: 0.723 s vs 3.360 s full rerun
vectorized only: 0.751 s vs 0.597 s (Cleave slower)
v0.2 merge class, 1% appended: 0.929 s to 0.539 s

Hashing the export is the floor.

<!-- post 5/5 | attach: none -->
Caveats: one machine, synthetic data, 3 runs per point, test suites I wrote myself, and probing can't prove safety. 47 of 48 v0.1 refreshes matched exactly; the miss was a float tie.

Code, data, paper: https://github.com/Flotrpy/Pipeline
