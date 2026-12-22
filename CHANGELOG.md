# Changelog

## 0.4.0 (2026-12-22)

Two-input stages; see paper §10 and results/v0.4/.

- `Stage(..., side="name")` for transforms `fn(main, side)`; side tables are passed by name to
  `run`, `run_file` and `run_changes` (`sides={...}`), reused when omitted, diffed when passed,
  and saved with the state.
- `cleave.join.probe_join`: left-linearity, right-linearity and co-key search (including
  renamed keys), with duplicate injection on both inputs. Classes `bilinear`, `left`, `global`.
- Bilinear refresh rule restricted by the co-key; `left` stages rerun on side changes.
- Side schema changes make the stage stale; CLI `--side NAME=PATH`.
- Example dimension table (`make_routes`, `change_rates`, `enrich`, `enrich_left`, `region_totals`),
  two-input probe suite and join benchmark, figure 6.
- README tests badge pinned to `main`.
- README reorganized for new readers (demo, install, quick start, results, version history in
  collapsible sections; figures follow the GitHub light/dark theme).
- Looping terminal demo `docs/media/cleave-demo.gif`, rendered by `docs/media/make_demo_gif.py`
  from real command output.
- First-run summary says "first run" instead of "source delta -1 rows".
- Fixes from review of the pull request: `.pkl` state now keeps side tables, and `cleave probe`
  takes `--side` and classifies two-input stages.

## 0.3.0 (2026-12-16)

Work on the weak points named in an outside review; see paper §9 and results/v0.3/.

- `Pipeline.run_file(path.csv)`: content-defined chunking of the raw CSV (BLAKE2b digests);
  only new chunks are parsed and hashed, with an exact net bag difference. Falls back to a
  full read for CRLF, quoted newlines or blank lines, and to one full parse when more than
  35% of chunks changed.
- `Pipeline.run_changes(inserted, deleted)`: propagate known changes (CDC) without any
  change detection; validates columns, dtypes and that deleted rows exist.
- Schema changes in the source trigger a full recompute and reprobe.
- Adaptive delta probing is the default: rate halves after clean probes (floor 0.1),
  resets on violations, and a probe is forced by values never seen in low-cardinality
  columns.
- State is a directory of Parquet tables + JSON manifest (no unpickling on load);
  `.pkl` paths still work but are deprecated. `pyarrow` is now a dependency.
- Structured run log (`log_path`, one JSON line per run) and `cleave log`.
- CLI: `--input` CSV uses `run_file`; `--inserted/--deleted`; state defaults to `.cleave/state`.
- The v0.2 runtime benchmark now pins `delta_probe=1.0` (the default changed).

## 0.2.1 (2026-12-16)

Fixes from code review of the pull request; each has a regression test.

- `merge`: a `first` combiner is no longer treated as invertible. A deletion that changed
  a key-constant value used to leave the old value in the output.
- Probe key splits: missing key values now form their own group (they were coded -1 and
  joined the last group, so a whole-table transform could pass as key-local).
- `Pipeline.load` records stage names and ignores state saved for a different list of
  stages (removing a stage returned stale output; adding one raised IndexError).
- The v0.2 probe suite was rerun under 0.2.1: all 330 runs got the same class as before.
  results/v0.2/probe_suite.json keeps the original run, whose timings the paper quotes.

## 0.2.0 (2026-12-15)

Four extensions adapted from related work; see paper §8 and results/v0.2/.

- `merge` refresh class: the probe searches per-column combiners (sum, max, min, first,
  weighted mean) on group-cutting splits; deletions handled by negating sums when every
  combiner is invertible, otherwise the key rule.
- Learned per-stage cost model (`t = c0 + r * rows`); full recompute when predicted cheaper.
- Delta probing: re-tests certificates on newly arrived rows and stored rows that share a
  value with them; re-probes and recomputes on a violation. `delta_probe` is a probability.
- Fingerprints follow helper functions, closures and module-level constants (fixes a v0.1
  bug where editing a helper did not trigger a reprobe).
- Audit re-bases float drift instead of demoting.
- New example stage `route_totals`, append-only change mode, v0.2 benchmarks and figures.

## 0.1.0 (2026-12-14)

First public version.

- Bag algebra over DataFrames with content hashing (polars fast path, pandas fallback).
- Split probing: determinism, order-sensitivity, row and key tests, duplicate injection,
  key refinement.
- Pipeline with row, key and global refresh rules, fallback on inconsistent deltas, audit
  with demotion, code fingerprints, and save/load.
- CLI: `cleave probe`, `cleave run`.
- Benchmarks, raw results, figures and paper.
- Paper: related work and references updated with verified venues and authors
  (OOPSLA 2025, SIGMOD Companion 2026, ICSME 2023); references now one per line.
