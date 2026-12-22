<!-- title -->
Show HN: Cleave, incremental ETL that tells inner from left joins by testing
<!-- url -->
https://github.com/Flotrpy/Pipeline
<!-- first comment -->
Hi HN. Cleave refreshes a pandas pipeline incrementally without reading its code, without a change log, and without annotations.

For each step f it samples real input and checks on random splits whether f(A) + f(B) equals f(A + B) as bags of rows. That sorts the step into row-local (only changed rows go through it), key-local (only touched groups rerun, and it finds the key), mergeable (partial outputs combine by sum, max, min or a count-weighted mean, found by testing), or global. Changes flow between steps as signed bags, and audits occasionally rerun a step in full to catch wrong classifications.

v0.4 does the same for two-input steps like f(shipments, routes). It tests linearity in each input, plus a co-key: splitting both tables by the same key values. It finds the key pair itself, including renamed keys. A bilinear step is updated with f(A',B') = f(A,B) − f(DA,B) + f(IA,B) − f(A',DB) + f(A',IB), each term restricted to its keys. The surprise: an inner join passes, but a left join fails right-linearity, because an unmatched shipment comes out once per half of a split side table. So the algebra alone decides that a rate change can flow through the inner join but must rerun the left join.

Numbers (1M shipments from CSV, 2,000-row route table, 4 vCPU, pandas 3.0.5, polars 2.2.0, median of 3), for one route's rate changed:
- inner join: 0.988 s, with 1,036 rows passed through the join
- left join: 1.338 s
- join treated as a black box: 1.399 s
- full recompute: 3.093 s

It is still slower at 1% scattered fact changes (3.205 s vs 3.079 s).

Where it lied: a semi-join and a dedup-then-join passed as bilinear because the route table had no duplicate rows. Injecting duplicates into both inputs took the two-input suite from 45/55 to 55/55 exact.

Caveats: one machine, synthetic data, suites I wrote myself, and probing finds counterexamples but proves nothing. The preprint and every raw result are in the repo. I'd love joins that fool it.
