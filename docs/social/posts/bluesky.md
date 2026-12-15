Cleave: incremental ETL that never reads your code. It runs each step on random halves of the data to learn how to update it. 1M rows: 0.723 s vs 3.360 s full rerun with per-row cleaning, but slower on cheap pandas steps. Synthetic data, one machine.
https://github.com/Flotrpy/Pipeline
