# Contributing

Thanks for looking. Issues and pull requests are welcome.

## Set up

```bash
python -m pip install -e ".[dev]"
```

```bash
python -m pytest -q
```

## Most useful contributions

1. **Transforms that fool the probe.** A transform that the probe classifies `row` or
   `key(k)` when it is not. Add it to `benchmarks/probe_suite.py` with its true label and a
   short explanation. These are the most valuable reports, because the probe suite was
   written by the same person who wrote the probe.
2. **Real (anonymised) pipelines** with timings: what changed per run, and how Cleave
   compared with a full recompute.
3. **Two-input stages** (joins between two changing tables). See the paper, §9.

## Rules

- Every number in docs must come from a file in `results/` that a script in
  `benchmarks/` produced. Keep old result files when results change.
- New behaviour needs a test.
- Keep the public API small: `Stage`, `Pipeline`, `probe`, and the bag functions.
