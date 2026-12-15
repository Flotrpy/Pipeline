# Changelog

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
