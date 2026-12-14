# Cleave design specification

Version 0.1.0. This document is the reference for how Cleave behaves. The paper
(`paper/cleave-paper.md`) explains why.

## 1. Terms

| term | meaning |
|---|---|
| bag | a table seen as a multiset of rows: order ignored, duplicates counted |
| transform | a Python callable `DataFrame -> DataFrame` |
| stage | a named transform in a pipeline (`cleave.Stage`) |
| change, delta | a pair of bags `(inserted, deleted)` |
| certificate | the probe's verdict for a stage: `row`, `key(k)` or `global`, plus a code fingerprint |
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

Defaults: `sample_rows=4000`, `trials=8`, `max_key_cols=2`, `augment=True`, `seed=0`.

1. Sample up to `sample_rows` rows without replacement.
2. If `augment`: append `len // 10` rows re-sampled with replacement, then shuffle.
3. Run `f` twice. If either run raises, returns a non-DataFrame, or the two bags differ:
   `global`.
4. Run `f` on a shuffled copy. If the bag differs, set `order_sensitive`.
5. Row test: `trials` random masks with a split proportion drawn from U(0.1, 0.9), plus one
   single-row mask. Every split must satisfy `f(A) + f(B) == f(A + B)`. On success: `row`.
6. Key test, for each column with `2 <= nunique < n`, ordered by `nunique` descending:
   `trials` splits that assign whole groups at random. The first column where every split
   passes is kept.
7. Refinement: for the kept column `c`, try `(c, c')` for every other candidate `c'` whose
   pair has more groups than `c` and fewer than `n`, finest first. The first pair that
   passes replaces `c`.
8. If no single column passed: try pairs among the 8 finest columns with
   `nunique <= n/2`.
9. Otherwise: `global`.

`fingerprint(f)` is the SHA-256 of the function's bytecode, constants and names. It
detects code edits, but not changes to closed-over variables or globals. If those change,
delete the state file.

## 6. Refresh (`cleave/pipeline.py`)

First run, or a stage whose fingerprint changed: compute in full, then probe on the
stage's real input.

Incremental run, per stage, given input change `(I, D)`:

| certificate | output change |
|---|---|
| any, `I` and `D` empty | skip; downstream receives an empty change |
| `row` | `oi = f(I)`, `od = f(D)` |
| `key(k)` | `K = keys(I + D)`; `oi = f(new_input[k in K])`, `od = f(old_input[k in K])` |
| `global` | `diff(old_output, f(new_input))` |

For `row` and `key`, `(oi, od)` are reduced to a net change with `diff(od, oi)`, so rows
recomputed identically cancel. If `apply` reports `missing > 0`, the stage falls back to
a full recompute (`mode = "fallback"`).

Audit: with probability `audit_rate` for each non-global stage, compute `f(new_input)` in
full. On a mismatch, demote the certificate to `global` (with a note), keep the full
result, and send `diff(old_output, full)` downstream.

## 7. State

`Pipeline.save(path)` pickles certificates, every stage output, the source snapshot, the
run counter and `HASH_BACKEND`. Memory and disk use are about the size of the source
plus every intermediate output.

**Security:** loading a pickle runs code. Only load state files you created.

## 8. CLI

```
cleave probe --pipeline FILE.py --input DATA.csv|.parquet [--seed N]
cleave run   --pipeline FILE.py --input DATA --state .cleave/state.pkl [--output OUT] [--audit-rate 0.05]
```

`FILE.py` must define `STAGES = [Stage(...), ...]`. Parquet needs `pyarrow`.

## 9. Not supported (v0.1)

- stages with two changing inputs (joins between two changing tables);
- streaming or partial reads of the source (the full export is read and hashed each run);
- out-of-core data;
- preserving row order.
