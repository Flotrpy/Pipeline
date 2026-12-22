# Cleave design specification

Version 0.4.0. This document is the reference for how Cleave behaves. The paper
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

## 6b. Getting the change (v0.3)

| entry point | how the change is found | cost per refresh |
|---|---|---|
| `run(df)` | hash every row of the export, diff the hash counts against the stored source | O(rows) hashing plus diff |
| `run_file(path.csv)` | content-defined chunks of the raw file; parse only chunks whose BLAKE2b digest is new | O(bytes) scan plus parsing changed chunks |
| `run_changes(inserted, deleted)` | given by the caller (a CDC feed, an append log) | O(change) |

**Chunked CSV scan.** The file's bytes are split into lines with a vectorized newline
search. A line ends a chunk when a 64-bit fingerprint of its first and last 8 bytes (and
its length) is 0 modulo `avg_lines` (default 64), or when the chunk reaches 8 × `avg_lines`
lines. Each chunk gets a 128-bit BLAKE2b digest. New chunks are matched to old chunks by
digest as a multiset, in order. Rows of unmatched old chunks are the deleted candidates.
Unmatched new chunks are parsed with the dtypes recorded at the first full parse, and
their rows are the inserted candidates. Rows present on both sides cancel (bag
difference), so the result is exact whatever the chunk boundaries. If more than 35% of
chunks changed, one `read_csv` of the whole file plus a hash diff is used instead
(`chunks-full`). Requirements, checked on every scan (otherwise `run_file` reads in full):
LF line endings, no quoted field containing a newline (every line has an even number of
`"`), and one parsed row per line.

**Known changes.** `run_changes` checks that the changed rows have the source's columns and
dtypes and that every deleted row exists in the stored source; otherwise it raises.

**Schema changes.** If the source's columns or dtypes differ from the stored source, every
stage is recomputed and reprobed (`note: source schema changed`).

**Adaptive delta probing (default).** Each stage starts with probe rate 1. A clean probe
halves it, down to `delta_probe_floor` (0.1). A violation or a reprobe resets it to 1.
Independently, a probe is forced when inserted rows carry a value never seen in a tracked
column. Tracked columns are those with at most 1,000 distinct values at the stage's last
probe. Values are compared as strings, and a column stops being tracked once it passes
1,000 values.

**Run log.** With `log_path`, every run appends one JSON line: the RunReport fields (source
mode, seconds spent finding the change, chunks parsed, per-stage mode, rows recomputed,
probe and audit outcomes) plus a local timestamp. `cleave log` prints them.

## 6c. Two-input stages (v0.4)

`Stage(name, fn, side="routes")` declares a stage whose transform is `fn(main, side)`. `main`
is the previous stage's output (or the source), and `side` is a table passed by name:
`run(df, sides={"routes": routes_df})`, also `run_file` and `run_changes`. A side that is
not passed is reused unchanged. Side tables are hashed and diffed on every run they are
passed, so they are meant to be dimension-sized.

**Probe** (`cleave/join.py`). Up to 4,000 main rows and 20,000 side rows are sampled, and
duplicate injection is applied to both. Determinism and order are checked as in §5. Then:
1. *Left-linear:* 8 random splits of the main sample plus a single-row split; every split
   must satisfy `f(A1,B) + f(A2,B) == f(A,B)`. Otherwise `global`.
2. *Right-linear:* the same over splits of the side sample. If it holds the stage is
   `bilinear`, otherwise `left`.
3. *Co-key:* candidate pairs (column `a` of main, column `b` of side) are same-named
   columns, then pairs where at least half of `b`'s distinct values occur in `a`. For each
   pair, finest first, 8 random subsets `K` of the shared values must satisfy
   `f(A|a∈K, B|b∈K) + f(A|a∉K, B|b∉K) == f(A,B)`. The first passing pair is the co-key.

**Refresh.** For `bilinear`, with main change (IA, DA) and side change (IB, DB):
`f(A',B') = f(A,B) − f(DA, B) + f(IA, B) − f(A', DB) + f(A', IB)`, where `B` is the old side
and `A'` the new main input. With a co-key, each term's other argument is restricted to the
term's key values. A `left` stage refreshes main changes the same way, but any side change
recomputes it (`full(side)`). `global` always recomputes. The cost model compares the rows
passed to `f` with a full call. A side table whose schema changes makes the stage stale
(full recompute and reprobe). Delta probing does not cover two-input stages yet; audits do.

## 7. State

`Pipeline.save(dir)` (v0.3) writes a directory: `meta.json` (format version, stage names,
certificates, cost observations, probe rates, tracked values, CSV chunk index, table
formats, `HASH_BACKEND`), `src.parquet` and `out_<i>.parquet`. Row hashes and chunk numbers
are stored as extra columns. The directory is written to a temporary folder first and
moved into place. A table Parquet cannot hold (non-string column names, mixed Python
objects) is pickled with a warning, and loading it needs `allow_pickle=True`. A path ending
in `.pkl` still uses the v0.2 single-file pickle (deprecated), which pickles certificates,
every stage output, the source snapshot, the run counter, the cost-model observations,
`HASH_BACKEND` and the stage names (v0.4: plus `side_<j>.parquet` for side tables). `load`
ignores (with a warning, returning `False`) state saved for a different list of stages, so
adding or removing a stage leads to a full run instead of stale or misaligned outputs. Memory and disk use are about the size of the source
plus every intermediate output.

**Security:** loading a Parquet state directory never unpickles anything. Loading a
`.pkl` state file, or a directory with pickled tables (`allow_pickle=True`), runs code: only
do that for state you created.

## 8. CLI

```
cleave probe --pipeline FILE.py --input DATA.csv|.parquet [--seed N]
cleave run   --pipeline FILE.py --input DATA.csv|.parquet [--side NAME=PATH ...] [--state .cleave/state] [--output OUT] [--audit-rate 0.05]
cleave run   --pipeline FILE.py --inserted NEW.csv --deleted GONE.csv [--state .cleave/state]
cleave log   [--state .cleave/state] [--last 20]
```

`FILE.py` must define `STAGES = [Stage(...), ...]`. Parquet needs `pyarrow`.

## 9. Not supported (v0.4)

- more than two inputs per stage, or two inputs that both come from the pipeline (a side table
  is always an external table passed by name);
- delta probing of two-input stages;
- chunked reads of formats other than newline-delimited CSV (Parquet and in-memory frames
  are hashed in full each run, unless changes are given with `run_changes`);
- connectors, retries, scheduling and distributed execution: Cleave is a library a
  scheduler calls, not an orchestrator;
- out-of-core data;
- preserving row order.
