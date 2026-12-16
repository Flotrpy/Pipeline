Cleave: incremental ETL that never reads your code. It tests each step on halves of the data, and v0.3 parses only changed chunks of the CSV. 1M rows, 0.01% changed: 1.315 s vs 2.447 s full rerun. Still slower at 10% scattered changes.
https://github.com/Flotrpy/Pipeline
