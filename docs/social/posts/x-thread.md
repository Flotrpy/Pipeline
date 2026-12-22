<!-- post 1/6 | attach: cleave-demo.gif -->
I built Cleave, an incremental ETL tool that never reads your code. It runs each pipeline step on random halves of the data to learn how to update it.

The newest surprise: it tells an inner join from a left join just by running them.

<!-- post 2/6 | attach: none -->
How it works: if f(A)+f(B) equals f(A+B) for any split, the step is row-local and only changed rows go through it. If that holds only per route, only touched routes rerun. If neither holds, the step reruns in full.

<!-- post 3/6 | attach: none -->
For a join f(shipments, routes) it tests linearity in each input, plus a shared key it finds itself.

An inner join passes. A left join fails: split the routes table, and an unmatched shipment comes out once per half. So a rate change reruns it.

<!-- post 4/6 | attach: fig6-v04-joins.png -->
1M shipments, one route's rate changed, median of 3:
inner join: 0.988 s (1,036 rows through the join)
left join: 1.338 s (reruns the step)
join as a black box: 1.399 s
full recompute: 3.093 s

<!-- post 5/6 | attach: none -->
Where it lied: a semi-join passed as safe in 5 of 5 seeds, because the route table had no duplicate rows to fail on. Injecting duplicates into both inputs fixed it: 55 of 55 exact.

It's still slower at 1% scattered changes (3.205 s vs 3.079 s).

<!-- post 6/6 | attach: none -->
Limits: one machine, synthetic data, 3 runs per point, test suites I wrote, and probing can't prove a step is safe. Not peer reviewed.

Code, data, paper: https://github.com/Flotrpy/Pipeline
