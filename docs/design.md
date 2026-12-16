# Cleave design specification

Version 0.2.0. This document is the reference for how Cleave behaves. The paper
(`paper/cleave-paper.md`) explains why.

## 1. Terms

| term | meaning |
|---|---|
| bag | a table seen as a multiset of rows: order ignored, duplicates counted |
| transform | a Python callable `DataFrame -> DataFrame` |
| stage | a named transform in a pipeline (`cleave.Stage`) |
| change, delta | a pair of bags `(inserted, deleted)` |
| certificate | the probe's verdict for a stage: `row`, `key(k)`, `merge(k: combiners)` or `global`, plus a code fingerprint |
| combiner | how one output column of a `merge` stage combines across partial results: `sum`, `max`, `min`, `first` (constant per key) or `wmean:<w>` (mean weighted by the summed column `w`) |
| delta probe | a small re-test of a stage's certificate on rows that just arrived (v0.2) |
| audit | a full recompute of one stage, compared with the incremental result |

## 2. Contract for transforms

A transform used with Cleave must:

1. take one DataFrame and return a DataFrame;
2. depend only on the bag of input rows, not on their order. Cleave flags violations it
   detects (`Certificate.order_sensitive`) but still runs the stage;
3. not mutate its input in place;
4. return the same columns whatever subset of rows it receives (except for empty inputs,
   which Cleave never passes during a refresh).

Transforms that read the clock, random numbers or external state are allowed. The
determinism check classifies them `global`, so they rerun in full each time.

## 3. Row identity

`row_hashes(df)` returns a `uint64` per row:

- columns sorted by name; column names are not hashed;
- float columns rounded to 9 decimals, and `-0.0` normalised to `0.0`;
- polars `DataFrame.hash_rows(seed=0)` when polars is importable and the frame converts,
  otherwise `pandas.util.hash_pandas_object(index=False, categorize=False)`.

`HASH_BACKEND` names the hasher and its version. State saved under one backend is
re-hashed when loaded under another.

Two distinct rows collide with probability about `n^2 / 2^65`. A collision can make a
delete remove the wrong row. The audit is the safety net for this case.

## 4. Bag operations (`cleave/bag.py`)

| function | result |
|---|---|
| `diff(old, new)` | `(ins, dele)` with `old - dele + ins == new` |
| `apply(base, ins, dele)` | `(base - dele + ins, missing)`; `missing` counts rows of `dele` not found in `base` |
| `bag_equal(a, b)` | same columns and same sorted hash array |

Each `Table` caches its sorted unique hashes and counts. A table used as `new` in one run
is `old` in the next, so its sort is reused.

## 5. Probe (`cleave/probe.py`)

Defaults: `sample_rows=4000`, `trials=8`, `max_key_cols=2`, `augment=True`, `merge=True`, `seed=0`.
`extra` (a DataFrame) is appended to the sample after sampling; the pipeline uses it to
make sure re-probes see the rows that exposed a violation.

1. Sample up to `sample_rows` rows without replacement.
2. If `augment`: append `len // 10` rows re-sampled with replacement, then shuffle.
3. Run `f` twice. If either run raises, returns a non-DataFrame, or the two bags differ:
   `global`.
4. Run `f` on a shuffled copy. If the bag differs, set `order_sensitive`.
5. Row test: `trials` random masks with a split proportion drawn from U(0.1, 0.9), plus one
   single-row mask. Every split must satisfy `f(A) + f(B) == f(A + B)`. On success: `row`.
6. Key test, for each column with `2 <= nunique < n`, ordered by `nunique` descending:
   `trials` splits that assign whole groups at random. Groups are the distinct row hashes
   of the key columns, so missing values form their own group. The first column where every split
   passes is kept.
7. Refinement: for the kept column `c`, try `(c, c')` for every other candidate `c'` whose
   pair has more groups than `c` and fewer than `n`, finest first. The first pair that
   passes replaces `c`.
8. If no single column passed: try pairs among the 8 finest columns with
   `nunique <= n/2`.
9. Merge search (v0.2, if `merge`): with the key found in steps 6 to 8, or the empty key
   if none was found, require that `f`'s output contains the key columns and has one row
   per key value (exactly one row for the empty key). For each other output column, the
   candidates are `max`/`min` for booleans; `sum`/`max`/`min` for numbers, plus
   `wmean:<w>` for floats and every integer column `w`; and `first` for anything else.
   Run `trials` arbitrary row splits plus one single-row split. On each split, keep only
   the candidates for which `merge(f(A), f(B))` reproduces `f(A + B)` column by column
   (floats to 1e-9 relative). If every column keeps a candidate and every `wmean` weight
   is a `sum` column: `merge`, using the first surviving candidate per column.
10. Otherwise: `global`.

A `merge` certificate is *invertible* if every combiner is `sum` or `wmean`. Only
invertible merges can absorb deletions. `first` is not invertible: if a key-constant value
changes, the stored value would win over the new one (fixed in 0.2.1).

`fingerprint(f)` (v0.2) is a SHA-256 over the function's bytecode, constants and names,
and recursively over everything it reaches: global functions it calls (helpers), nested
code objects, closure cells, and module-level constants it reads (numbers, strings,
dicts, lists, tuples, sets, compiled regexes). Library modules (pandas, numpy, polars,
pyarrow, re) are not followed. v0.1 hashed only the top-level function, so an edit to a
helper went unnoticed. Changes to objects of other types (class instances, data loaded
at import time) are still not seen: delete the state file after changing those.

## 6. Refresh (`cleave/pipeline.py`)

First run, or a stage whose fingerprint changed: compute in full, then probe on the
stage's real input.

Incremental run, per stage, given input change `(I, D)`:

| certificate | output change |
|---|---|
| any, `I` and `D` empty | skip; downstream receives an empty change |
| `row` | `oi = f(I)`, `od = f(D)` |
| `key(k)` | `K = keys(I + D)`; `oi = f(new_input[k in K])`, `od = f(old_input[k in K])` |
| `merge(k)` | `merge(old_output[k in K], f(I), −f(D))`, where −f(D) negates `sum` columns; groups with no remaining input rows are dropped. Non-invertible merges (any `max`, `min` or `first`) with deletions use the `key(k)` rule (the `global` rule if `k` is empty) |
| `global` | `diff(old_output, f(new_input))` |

For `row` and `key`, `(oi, od)` are reduced to a net change with `diff(od, oi)`, so rows
recomputed identically cancel. If `apply` reports `missing > 0`, the stage falls back to
a full recompute (`mode = "fallback"`).

**Cost model (v0.2).** Every call of a stage's transform is timed, and a line
`t = c0 + r·rows` is fitted by least squares to the last 32 calls (an average rate if the
row counts are all equal). Before an incremental refresh, Cleave estimates
`calls·c0 + r·rows_incremental` (rows passed to `f`: the delta for `row`/`merge`, old plus
new rows of the touched groups for `key`) and `c0 + r·rows_input` for a full recompute. If
the full estimate is lower, the stage is recomputed in full (`mode = "full(cost)"`). The
model counts only time spent inside `f`, not Cleave's own bookkeeping.

**Delta probe (v0.2).** With probability `delta_probe` per incremental refresh of a
`row`, `key` or `merge` stage that received inserted rows:
`X` = up to 64 inserted rows. `S` = stored input rows that share a value with `X` in some
column (a few per column), rows sharing `X`'s key (`key`/`merge`), and 64 random rows.
- `row`: check `f(S + X) == f(S) + f(X)`.
- `merge`: check `f(S + X) == merge(f(S), f(X))` (floats to 9 decimals).
- `key`: take up to 3 of `X`'s key values, `X'` = all new-input rows of those groups,
  `S` without those groups; check `f(S + X') == f(S) + f(X')`.
On a violation, the stage is re-probed with `S + X` forced into the sample. If the new
certificate equals the old one, it is set to `global`. The stage is then recomputed in
full for this run.

**Audit.** With probability `audit_rate` for each non-global stage, compute `f(new_input)`
in full. If it equals the incremental result, nothing happens. If they differ only after
rounding floats to 6 decimals (float drift from merging), the full result replaces the
stored one and the certificate is kept ("re-based"). Otherwise the certificate is demoted
to `global` (with a note), the full result is kept, and `diff(old_output, full)` is sent
downstream.

## 7. State

`Pipeline.save(path)` pickles certificates, every stage output, the source snapshot, the
run counter, the cost-model observations, `HASH_BACKEND` and the stage names. `load`
ignores (with a warning, returning `False`) state saved for a different list of stages, so
adding or removing a stage leads to a full run instead of stale or misaligned outputs. Memory and disk use are about the size of the source
plus every intermediate output.

**Security:** loading a pickle runs code. Only load state files you created.

## 8. CLI

```
cleave probe --pipeline FILE.py --input DATA.csv|.parquet [--seed N]
cleave run   --pipeline FILE.py --input DATA --state .cleave/state.pkl [--output OUT] [--audit-rate 0.05]
```

`FILE.py` must define `STAGES = [Stage(...), ...]`. Parquet needs `pyarrow`.

## 9. Not supported (v0.2)

- stages with two changing inputs (joins between two changing tables);
- streaming or partial reads of the source (the full export is read and hashed each run);
- out-of-core data;
- preserving row order.
