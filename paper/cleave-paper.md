---
title: "Split Probing: Inferring Incremental Refresh Plans for Black-Box ETL Transforms"
author: "Affan Shaik"
date: "December 2026 · Version 0.4 · Preprint, not peer reviewed"
abstract: |
  Incremental view maintenance can refresh a derived table much faster than recomputing
  it, but it needs an analysable query plan, a change log from the source, or
  hand-written merge logic. Most small ETL jobs have none of these: they are Python
  functions that turn one DataFrame into another and run against full exports. This paper
  describes *split probing*. The method runs each black-box transform on random splits of a
  sample of its real input and checks two bag identities. The identities that hold sort the
  transform into one of three refresh classes: row-local, key-local (with the key it
  found), or global. For each class there is a delta rule that needs no lineage and no
  knowledge of the transform's code. Since probing gives evidence and not proof, the
  pipeline also audits stages at a set rate and demotes any stage whose incremental output
  differs from a full recompute. On a suite of 26 transforms with hand-labelled ground
  truth, run with 5 seeds each, the probe chose the exact class in 130 of 130 runs. That
  needed one fix found during the work: injecting duplicate rows into the probe sample.
  Without it, 5 of 130 runs were unsafe. On a 1,000,000-row synthetic logistics export, a
  three-stage pipeline whose first step does per-row Python cleaning refreshed in a median
  0.723 s against 3.360 s for full recompute at a 0.01% change rate. A purely vectorized
  version of the same pipeline was slower under Cleave (0.751 s against 0.597 s), because
  hashing the source to find changes cost more than recomputing. 47 of 48 incremental
  outputs were bag-identical to full recomputation. The one exception was a
  floating-point tie, analysed in §6.3. Version 0.2 (§8) adds four mechanisms adapted from
  related work: a merge class whose per-column combiners are found by testing, a learned
  per-stage cost model, delta probing of fresh rows, and fingerprints that follow helper
  functions. On an aggregation pipeline, merging cut an append-only 1% refresh from
  0.929 s to 0.539 s. Delta probing caught two of three planted wrong certificates on the
  first affected refresh, so no wrong output was kept, but it cost 0.35 to 0.48 s per stage
  per refresh. Version 0.3 (§9) reads CSV exports in content-defined chunks and parses only
  the chunks that changed. With that, the cheap vectorized pipeline refreshed a 0.01%
  scattered change in 1.315 s against 2.447 s for a full recompute, though it still loses
  at 10% scattered changes. v0.3 also accepts known changes from a CDC feed, makes delta
  probing adaptive, and stores state as Parquet. Version 0.4 (§10) extends probing to
  two-input steps. Three identities (linear in each input, and co-keyed on a column pair
  it finds itself) tell an inner join from a left join without being told. For the inner
  join, a one-route rate change refreshed in 0.988 s against 3.093 s for a full recompute,
  passing 1,036 of 997,310 rows through the join. Code, data generator and raw results are
  released under Apache-2.0.
---

**Code, data and every result:** <https://github.com/Flotrpy/Pipeline> (project name: *Cleave*).

# 1. Introduction

An ETL (extract, transform, load) pipeline reads data from a source, reshapes it, and
writes the result somewhere useful. The common way to keep the output current is to rerun
the whole pipeline on each new export. That is simple and correct, but the cost grows with
the size of the data rather than with the size of the change. If a 1,000,000-row export
differs from yesterday's in 100 rows, nearly all the work is repeated.

The database field solved this decades ago for *queries*: incremental view maintenance
(IVM) derives, from a view's definition, a rule that turns input changes into output
changes [1, 2, 3]. The rule comes from the operator algebra. A selection is maintained
row by row; a group-by is maintained per group. That works when the transform *is* a
query. In much day-to-day ETL it is not. It is a Python function that strips whitespace,
parses dates, calls a regular expression, and groups by something. The tools that
incrementalize such code either ask the author to state how (dbt incremental models,
Palantir Foundry's `@incremental` decorator [12, 13]) or require the transform to be written
in an analysable language [3, 11].

This paper asks a narrower question: **can a pipeline find out how to refresh a transform
it cannot read, by running it?** The answer proposed here is *split probing*. The key
observation is that the two maintenance rules most IVM systems rely on correspond to two
algebraic identities. Those identities can be *tested* on a black box by feeding it split
inputs and comparing outputs, in the style of metamorphic testing [9]:

- a transform is **row-local** if running it on two parts of the input and combining the
  results gives the same bag as running it on the whole;
- a transform is **key-local** on a column *k* if the same holds whenever the split keeps
  every value of *k* on one side.

If a transform passes a test, the matching delta rule applies. If it passes neither, the
pipeline recomputes it. The contributions are:

1. Treating refresh-plan selection for opaque transforms as an empirical property test,
   with a search that also finds *which* column a transform is local to (§3).
2. Delta rules for both classes that need no lineage, no key in the output and no view
   of the code; the key-local rule only needs the stored previous input (§2).
3. Two probe refinements found by measurement: duplicate injection and key refinement.
   Each one fixed a specific observed failure (§6.1, §6.2).
4. An audit that bounds how long a wrong classification can persist, with a test showing
   that it catches one (§4).
5. An open implementation and a measurement that includes the case where the method loses
   (§5).
6. Four extensions adapted from related work, each measured against v0.1 on the same
   inputs: empirical merge operators, a learned cost model, delta probing, and deep code
   fingerprints (§8).
7. Content-defined chunking of CSV exports, so that unchanged parts of the source are never
   parsed or hashed, plus a known-change input, adaptive delta probing and Parquet state
   (§9).
8. Split probing for two-input steps, with a bilinear delta rule restricted by a probed
   co-key, which separates inner from left joins by behaviour alone (§10).

I searched for prior work that infers incrementality of black-box ETL transforms by
testing and did not find any (§7). That is not proof that none exists, and the claim
should be read as "to my knowledge".

# 2. Model and delta rules

**Bags.** A table is a finite bag (multiset) of rows. Write $A \uplus B$ for bag union
(counts add), $A - B$ for bag difference, and $T|_K$ for the rows of $T$ whose key value
lies in the set $K$ ($K^{c}$ is its complement). A transform is a function $f$ from bags to bags. Row order is not
part of a bag. §6.3 shows what that costs.

**Changes.** Between runs, the source changes from $T$ to
$T' = (T - D) \uplus I$, where $D \subseteq T$ are deleted rows and $I$ inserted rows.
An update is a deletion plus an insertion. With no change log, Cleave finds $(I, D)$ by
hashing every row of $T'$ and comparing the hash counts with those stored for $T$.

**Definition 1 (row-local).** $f$ is row-local if $f(A \uplus B) = f(A) \uplus f(B)$ for
all bags $A, B$. It follows that $f(\emptyset) = \emptyset$.

**Rule 1.** If $f$ is row-local, then $f(T') = \big(f(T) - f(D)\big) \uplus f(I)$.

*Proof.* $T = (T - D) \uplus D$, so $f(T) = f(T - D) \uplus f(D)$ and hence
$f(T - D) = f(T) - f(D)$. Then $f(T') = f(T - D) \uplus f(I)$. ∎

So a row-local stage runs only on the changed rows. Running it on the *deleted* rows
tells the pipeline exactly which output rows to remove, without any record of which
input row produced which output row.

**Definition 2 (key-local).** $f$ is key-local on key $k$ if
$f(A \uplus B) = f(A) \uplus f(B)$ for all $A, B$ that share no value of $k$.

**Rule 2.** Let $K$ be the set of key values that appear in $I \uplus D$. If $f$ is
key-local on $k$, then $f(T') = \big(f(T) - f(T|_K)\big) \uplus f(T'|_K)$.

*Proof.* $T|_K$ and $T|_{K^{c}}$ share no key value, so
$f(T) = f(T|_K) \uplus f(T|_{K^{c}})$. The change touches only keys in $K$, so
$T'|_{K^{c}} = T|_{K^{c}}$ and $f(T') = f(T'|_K) \uplus f(T|_{K^{c}})$. Substitute. ∎

Rule 2 does not need the key to appear in the output, and it does not need to know what
$f$ computes per group. It needs the previous input $T$, which Cleave keeps (it is the
previous stage's stored output).

**Global.** If neither definition is believed to hold, $f(T')$ is computed in full and the
output change is the bag difference from the stored $f(T)$.

**Composition.** Every stage turns an input change $(I, D)$ into an output change
$(I_\text{out}, D_\text{out})$. Rows recomputed identically cancel:
$I_\text{out} = f_{\text{new}} - f_{\text{old}}$, $D_\text{out} = f_{\text{old}} - f_{\text{new}}$.
The next stage receives that change. A chain of black-box steps therefore becomes a
chain of delta operators, in the spirit of signed-multiset dataflow [2, 3], but without
knowing the operators.

# 3. Split probing

Given a transform $f$ and its real input at the first run, the probe:

1. **Samples** up to 4,000 rows.
2. **Injects duplicates** (on by default): appends a re-sample of 10% of the sample, so
   the probe sample always contains repeated rows (§6.1 explains why).
3. **Checks determinism**: runs $f$ twice on the sample. Different bags → `global`.
   It also runs $f$ on a shuffled sample. A different bag means $f$ depends on row
   order; the stage is flagged (§6.3).
4. **Tests row-locality**: 8 random splits with a random proportion in $[0.1, 0.9]$, plus
   one single-row split. For each split $(A, B)$ it checks
   $f(A) \uplus f(B) = f(A \uplus B)$ by comparing sorted row-hash arrays. All pass → `row`.
5. **Tests key-locality**: for each column with between 2 and $n-1$ distinct values,
   finest first, it assigns whole key groups to $A$ or $B$ at random (8 splits) and checks
   the same identity. The first column that passes is the coarsest acceptable answer.
6. **Refines the key**: for that column $c$ it tries pairs $(c, c')$, finest first, and
   keeps the first pair that passes. If no single column passed, it tries pairs of
   low-cardinality columns. §6.2 explains why.
7. Otherwise → `global`.

The result is stored as a *certificate* with a fingerprint of the function's bytecode and
constants. When the code changes, the stage is reprobed and recomputed in full.

**Row identity.** Rows are compared by a 64-bit content hash. Columns are sorted by name and
floats rounded to 9 decimals before hashing. Hashing uses polars `hash_rows` when it is
installed and pandas otherwise. Persisted state records which hasher made it and re-hashes
on a mismatch, because polars hashes are not stable across polars versions. The chance of
two different rows colliding is about $n^2 / 2^{65}$, roughly $3 \times 10^{-8}$ at
$n = 10^6$. That is not zero, and the audit (§4) is the safety net for it too.

**What a passed probe means.** A passed probe means only that no counterexample was found
on this sample. Suppose a transform violates the identity on a fraction $q$ of random
splits of the sample. Then $t$ splits all miss it with probability $(1-q)^t$, which for
$t = 8$ and $q = 0.3$ is about $0.058$. More important, $q$ can be exactly 0 on a given
sample, because the violation depends on data the sample lacks. The `drop_duplicates`
case in §6.1 is exactly that. No number of trials fixes it; only changing the sample does.

# 4. Pipeline and audit

`Pipeline.run(source)` hashes the source and diffs it against the stored snapshot. Then it
walks the stages. A stage whose input change is empty is skipped. Otherwise it applies the
rule for its certificate. If removing $D_\text{out}$ from the stored output finds rows that
are not there, the change is inconsistent with the stored state. The stage then falls back
to a full recompute, and the report records the fallback.

**Audit.** With probability $a$ per stage per incremental run (CLI default $a = 0.05$),
the stage is also recomputed in full and compared. On a mismatch, the certificate is
demoted to `global`, the full result is kept, and the corrected change flows downstream,
which repairs later stages too. If a wrong certificate gives a wrong output on every
refresh, the first audit catches it, after $1/a$ refreshes on average (20 at the default).
Outputs written before that are wrong. The audit limits how long an error lasts; it does
not prevent it. `tests/test_pipeline.py::test_audit_demotes_wrong_certificate` forces a
wrong certificate and checks that the audit demotes it and restores the correct output.

# 5. Evaluation

**Setup.** One machine: 4 vCPU Intel Xeon @ 2.30 GHz, Linux, Python 3.13.18, pandas 3.0.5,
numpy 2.5.3, polars 2.2.0 (hashing), pyarrow 26.0.1. Single run per configuration, 3
refreshes per point, medians reported with min and max. No error bars beyond that. All
numbers below come from `results/runtime.json` and `results/probe_suite.json`;
`results/summary.md` tabulates them.

**Data.** A synthetic logistics export (`examples/logistics.py`) with 1,000,000 shipments
over 2,000 routes and 20 carriers. It has messy text fields: mixed-case statuses, dollar
strings, timestamps as text, and inconsistent addresses. A few rows have invalid weights.

**Pipelines.** `clean` → `route_stats` → `cost_share`, none of them declared:

- *vectorized*: `clean` uses only vectorized pandas operations;
- *per-row*: `clean` also normalizes each address with a short Python function and regular
  expressions, a pattern common in real ETL code.

`route_stats` computes per-route count, total, median cost per kg and late rate.
`cost_share` adds each route's share of all cost and a rank. The probe classified
them `row`, `key(route)`, `global` in both pipelines.

**Changes.** Each refresh deletes, updates and inserts about equal numbers of rows,
totalling 0.01%, 0.1%, 1% or 10% of the data. The changes either spread over all routes
(*random*) or are confined to 20 of the 2,000 routes (*localized*). In the localized 10%
case the 20 routes hold only about 10,000 rows, so the change is capped near 20,000
rows. Every refresh's output is compared with a full recompute by bag equality.

## 5.1 Refresh time

![Figure 1. Refresh time against change rate, random spread. Median of 3 refreshes, bars show min to max.](../figures/fig1-runtime.png)

| pipeline | spread | changed | Cleave (s) | full (s) |
|---|---|---|---|---|
| per-row | random | 0.01% | 0.723 | 3.360 |
| per-row | random | 0.1% | 0.819 | 3.373 |
| per-row | random | 1% | 1.060 | 3.260 |
| per-row | random | 10% | 1.357 | 3.544 |
| per-row | localized | 1% | 0.628 | 4.143 |
| vectorized | random | 0.01% | 0.751 | 0.597 |
| vectorized | random | 1% | 0.940 | 0.551 |
| vectorized | localized | 0.1% | 0.679 | 0.627 |

Three observations:

1. **Per-row pipeline:** Cleave was faster at every change rate and spread tested.
2. **Vectorized pipeline:** Cleave was slower in all 8 configurations. Its refresh time
   has a floor of roughly 0.6 to 0.7 s at 1,000,000 rows. That floor is spent hashing
   the export, diffing hash counts, and copying stored tables. A vectorized pipeline that
   does the whole job in about 0.6 s cannot beat it.
3. **Key spread matters for `route_stats`:** with random changes, the median number of
   rows rerun through `route_stats` (old plus new groups) grew from 95,826 at 0.01% to
   1,981,814 at 1%. At 1% nearly every route is touched, so the key rule does about twice
   the work of a full recompute. With localized changes it stayed near 20,200. The
   per-row pipeline still won at 1% random because its expensive stage is `clean`, which
   is row-local.

**First run.** Probing adds to the first run: 1.324 s against 0.636 s for a plain run
(vectorized), and 4.336 s against 3.328 s (per-row). The probe's own median cost per
transform in the suite was 0.268 s.

**An earlier hashing path.** The first version hashed rows with pandas. Its median refresh
over the same 48 configurations was 2.131 s (`results/runtime_v0.json`). That run took
place before pyarrow was installed in the environment, so its full-recompute times are not
comparable with the table above. Only the Cleave column is quoted.

## 5.2 Correctness

47 of 48 incremental outputs were bag-identical to a full recompute. §6.3 explains the
remaining one. The pytest suite (14 tests) checks the bag algebra, probe classes, pipeline
equivalence over a sequence of changes, skip-on-no-change, audit demotion, and reprobing
after a code change.

## 5.3 Probe accuracy

![Figure 2. Probe outcomes over 26 transforms × 5 seeds, with and without duplicate injection.](../figures/fig2-probe.png)

The suite (`benchmarks/probe_suite.py`) has 8 row-local, 12 key-local and 6 global
transforms. They include joins with a static table, rows that expand one-to-many, ranks
and cumulative sums within a key, group filters, a grouping by two columns, a grouping
by a coarser derived column, `drop_duplicates`, random sampling, quantile filters and a
row-count column. Ground truth is my own label. A `key(k)` answer counts as valid if $k$ is
a function of the true grouping on this dataset; for example, `region` is valid for a
transform grouped by `route`. Outcomes are *exact* (finest valid class), *conservative*
(valid but coarser) or *unsafe* (not valid).

| version | exact | conservative | unsafe |
|---|---|---|---|
| no duplicate injection, no key refinement | 124 | 1 | 5 |
| duplicate injection, no key refinement | 125 | 5 | 0 |
| no duplicate injection, key refinement | 125 | 0 | 5 |
| duplicate injection, key refinement (default) | 130 | 0 | 0 |

# 6. Where the method went wrong

These failures came up during the work. Each is reproducible from the repository.

## 6.1 `drop_duplicates()` passed as row-local

With no augmentation, `drop_duplicates()` passed every row split in all 5 seeds. The
cleaned sample has a unique `shipment_id`, so it contains no duplicate rows, and on a bag
without duplicates the transform *is* the identity. But removing duplicates is not
row-local. If a later export repeats an existing row, Rule 1 adds the copy, and a full run
would not. No number of split trials can catch this, because the sample has nothing to
catch. **Fix:** inject re-sampled duplicates into the probe sample. The transform then
fails the row test and is correctly found key-local. After the fix the suite had 0 unsafe
results. `tests/test_probe.py::test_augmentation_exposes_drop_duplicates` pins both
behaviours.

## 6.2 A two-column grouping was reported as one column

A transform grouped by `(route, carrier)` was reported as `key(route)` in 1 of 5 seeds
without augmentation, and 5 of 5 with it. The answer was valid, since grouping by route
keeps each (route, carrier) group whole, but coarser than necessary. The cause was the
candidate generator: it built pairs only from the six most distinct columns, and those were
IDs and floats, not `route` and `carrier`. **Fix:** *refinement*. Once a column $c$ passes,
every finer valid key must split groups of $c$, so the probe tries the pairs $(c, c')$,
finest first. After the fix: 130 of 130 exact.

## 6.3 A float tie broke differently

One refresh out of 48 (per-row, random, 10%) produced a `cost_rank` that differed from
full recompute for two routes. Replaying the same sequence
(`benchmarks/investigate_tie.py`) shows that routes R1134 and R631 both total exactly
$92,157.43. Summed in source order, one total comes out as `92157.43000000001` and ranks
the routes 632 and 633. Summed in Cleave's stored row order, both come out as `92157.43`,
tie, and both rank 632. Neither answer is wrong about the data. Floating-point addition is
not associative, so a sum over a bag has no single value. Rule 2 assumes $f$ depends only
on the bag, and float sums break that assumption in the last bit. The hash rounds to 9
decimals, so the totals themselves compare equal; the difference shows up only when a
later step makes a discrete decision on them (a rank). **What changed:** the probe now
shuffles the sample and flags order-sensitive transforms, which catches the clear cases
such as `rank(method="first")`. The check was prompted by my own example: it first used
`rank(method="first")`, and an early test run showed a mismatch for that reason. It now
uses `method="min"`. Rare float ties like this one are *not*
caught. The practical fix is to keep money in integer cents; the example was left
unchanged so the result above stays reproducible.

## 6.4 The cost of not having a change log

Before profiling, I expected the transforms to dominate the refresh. In fact, hashing a
1,000,000-row export took about 0.6 to 1.2 s with pandas (depending on settings and string storage), which was more than the whole
vectorized pipeline. Moving to polars `hash_rows` and caching sorted hash counts between
runs cut the median refresh from 2.131 s to the numbers in §5.1. A floor remains, and for
cheap pipelines it decides the result.

# 7. Related work

**Incremental view maintenance.** Gupta and Mumick survey classic IVM [1]. Differential
dataflow [2] and DBSP [3] give general algebras of changes over signed multisets, and
Cleave's composition borrows that view. Noria [4] keeps partially-stateful dataflow for
web applications. All of these derive maintenance rules from known operators; Cleave
infers which of two simple rules applies to an unknown operator.

**Incremental ETL in industry.** Enzyme [11] is the closest in goal. It is Databricks'
IVM engine for declarative pipelines, built on Apache Spark, and a cost-based layer picks
a refresh strategy for each materialized view. It fingerprints view definitions written in
SQL or Python, including ones that call user-defined functions, to detect when a definition
changes. Enzyme chooses a strategy from the query plan and a cost model. Cleave has no plan
to read, so it chooses by testing the function on split inputs. dbt incremental models [12]
and Palantir Foundry incremental transforms [13] are opt-in: the author adds a decorator or
model configuration and writes the incremental logic. CocoIndex [14] reruns per-item
functions only when a memoized entry is stale. It keys entries by the function's code
fingerprint and arguments, and finds source changes by rescanning items with cheap checks
such as modification times or ETags. Its unit of reuse is set by how the program is
structured (one memoized call per item). Cleave instead infers whether a whole-table
transform can be reused row by row or group by group. Stream processors such as Flink [7] and Spark Structured Streaming [8]
require their operator APIs.

**Homomorphisms and parallelization.** The third homomorphism theorem [5] and work on
automatic divide-and-conquer parallelization [6] study when a list function splits over
concatenation, by derivation or program inversion. Wang et al. [10] give a homomorphism calculus that
verifies or refutes whether a user-defined aggregation over a dataframe is a homomorphism
and, when it is, constructs the merge operator for incremental and parallel execution.
Their method reasons about the function's code and can prove the property. Cleave only tests
a related property on a black box, so it can find counterexamples but cannot prove anything;
in return it needs no access to the code.

**Testing.** Metamorphic testing [9] and property-based testing [15] check relations between
outputs of related inputs, usually to find bugs. Duque-Torres and Pfahl [19] outline tooling
to generate metamorphic relations, state when they apply, and explain violations. Split
probing uses the same mechanism to choose an execution strategy, and treats a failed
relation as information, not a bug.

**Self-adjusting computation.** Self-adjusting computation [16] and Adapton [17] track
dependencies at run time inside a program. Build systems [18] track them between tasks.
Cleave tracks nothing inside $f$: it treats each transform as a sealed box.

# 8. Version 0.2: four extensions drawn from related work

After v0.1, I read the closest prior work more carefully and took one mechanism from each
source. In every case I adapted it to what Cleave can actually see: a function it can run
but not read. All numbers in this section come from `results/v0.2/`, summarized in
`results/v0.2/summary.md`. The runtime measurements come from a separate session on the
same kind of machine. Full-recompute times in that session were higher than in §5 (for
example, per-row random 0.01%: 4.372 s against 3.360 s), so compare times only within
one run, never across §5 and §8.

## 8.1 A merge class, from homomorphism synthesis

The homomorphism calculus of Wang et al. [10] asks whether a user-defined aggregation $P$
has a merge operator $\oplus$ with $P(D_1 ⊞ D_2) = P(D_1) \oplus P(D_2)$. It refutes or
synthesizes $\oplus$ by reasoning about the program, with SyGuS for the leaf cases. Cleave
cannot read the program, so it searches a small space of merge operators *empirically*.
Once the key $k$ is known (or $k = ()$ for a whole-table aggregate), the probe requires
that the output contains $k$ and has one row per key value. It then assigns each other
output column a *combiner* from a fixed menu: `sum`, `max`, `min`, `first` (constant per
key), or `wmean:w`, a mean weighted by an integer column $w$ that is itself summed. The last
one follows Enzyme, which maintains AVG by decomposing it into SUM and COUNT [11]. Here the
decomposition is discovered from the output rather than rewritten in a plan. A candidate
survives only if, on 8 random row splits *that cut groups* plus one single-row split,
combining $f(A)$ and $f(B)$ by that column's combiner reproduces $f(A ⊞ B)$.

**Rule 3 (merge).** If $f$ merges on $k$ with combiners $c$, let $K$ be the keys in
$f(I) ⊎ f(D)$. Then the rows of $f(T')$ for $K$ are $\text{merge}_c(f(T)|_K, f(I), -f(D))$.
Here $-f(D)$ negates the `sum` columns, which also inverts `wmean` because its numerator is
computed as value × weight. Groups left with no input rows are dropped. Rows outside $K$
are unchanged. Rule 3 never reads the stored *input* of the touched groups, which Rule 2
must. Deletions need every combiner to be invertible (`sum`, `wmean`). The
homomorphism-calculus paper does not cover deletions as far as I read it. Cleave's own
answer is narrow: a stage with `max`, `min` or `first` that sees a deletion falls back to
Rule 2. Version 0.2.0 wrongly counted `first` as invertible. If every row of a key was
replaced with rows carrying a new key-constant value, the stored value won and the output
went stale. An automated review of the pull request found this, and 0.2.1 fixes it with a
regression test. None of the measured configurations used `first`.

On the v0.2 probe suite (33 transforms, the 26 of §5.3 plus 7 aggregations, 5 seeds), the
probe chose the exact class in 165 of 165 runs with duplicate injection. That includes
`merge` for count/sum/mean, max, `any` and whole-table totals, and `key` for a mean without
a count, a distinct count, and the median-based `route_stats`. Without duplicate injection,
the result was 160 exact and 5 unsafe, the same `drop_duplicates()` case as §6.1. The
median probe took 0.324 s, against 0.268 s in v0.1. Merge search makes the first run slower
for the aggregate pipeline: 6.276 s against 5.413 s for v0.1 and 4.190 s for a plain run.

## 8.2 A learned cost model, from Enzyme

Enzyme picks a refresh strategy per materialized view with a cost model over physical
plans, grounded in profiles of earlier refreshes [11]. Cleave has no plan, so its model is
per stage and purely empirical. Every call of a transform is timed, and a line
$t = c_0 + r \cdot \text{rows}$ is fitted to the last 32 calls. Before an incremental
refresh it compares the predicted cost of the incremental calls (the delta rows for
row/merge stages; the old plus new rows of the touched groups for key stages) with one
full call. It takes the cheaper. This directly targets the weakness in §5.1, observation 3:
at a 1% random change, the key rule reran about twice the stage's input.

## 8.3 Delta probing, from metamorphic testing

Metamorphic testing checks relations between the outputs of related inputs [9, 19]. v0.1
used such relations only once, at the first run. v0.2 re-tests the certificate on every
refresh (or with a set probability), using the data that just arrived. Let $X$ be up to 64
inserted rows. Let $S$ be stored rows chosen to *interact* with $X$: rows that share a
value with $X$ in some column, rows that share $X$'s key, and 64 random rows. Cleave then
checks the class identity on $(S, X)$: for `merge`, against the merged outputs; for `key`,
with up to 3 of $X$'s groups taken whole from the new input. On a violation, the stage is
re-probed with $S ⊎ X$ forced into the sample and recomputed in full for that run. If the
re-probe returns the same class, the stage becomes `global`.

My first version picked $S$ as exact duplicates of $X$. A unit test showed this missed a
deduplication on a *projection*: the new row shared only one column value with an old row.
Matching on any column value fixed it.

## 8.4 Fingerprints that follow helpers, from CocoIndex

CocoIndex keys its memoized functions by a fingerprint of their code *and every function
the call reached* [14]. Cleave v0.1 hashed only the stage function's own bytecode. Editing a
helper such as `normalize_address`, or the `_ABBREV` table it reads, therefore did not
trigger a reprobe or a full recompute: stale results would have been kept silently. v0.2
follows global functions, nested code, closure cells and module-level constants
recursively. Adding one entry to `_ABBREV` now changes the fingerprint of `clean_heavy`;
in v0.1 it did not. `tests/test_probe.py::test_fingerprint_follows_helpers_and_constants`
pins this behaviour.

## 8.5 Results

Three variants saw identical export sequences: **v0.1**, **v0.2 without delta probing**
(merge and cost model), and **v0.2** (with delta probing on every refresh). They ran on
three pipelines (vectorized, per-row, and an *aggregate* pipeline whose middle stage,
`route_totals`, is mergeable) and three kinds of change (random, localized, append-only).
That makes 108 refreshes per variant, at 1,000,000 rows and 3 refreshes per point.

![Figure 3. Aggregate pipeline: v0.1 against v0.2 with and without delta probing.](../figures/fig3-v02-runtime.png)

| pipeline | change | v0.1 (s) | v0.2 no delta probe (s) | v0.2 (s) | full (s) |
|---|---|---|---|---|---|
| aggregate | append 1% | 0.929 | 0.539 | 1.256 | 4.888 |
| aggregate | random 0.1% | 0.889 | 0.693 | 1.495 | 4.940 |
| aggregate | append 10% | 1.224 | 1.266 | 1.804 | 6.025 |
| per-row | random 1% | 1.024 | 0.745 | 1.194 | 4.343 |
| vectorized | random 1% | 1.194 | 0.915 | 1.448 | 0.858 |
| vectorized | random 10% | 0.857 | 0.810 | 1.184 | 0.692 |

1. **Merge helps when groups are large and changes are small.** Append-only 1% on the
   aggregate pipeline went from 0.929 s to 0.539 s. At 10% it made no difference
   (1.224 s against 1.266 s).
2. **The cost model removed the worst case of v0.1.** At 1% random, it switched
   `route_stats` to a full recompute in all 3 refreshes, for both the per-row pipeline
   (1.024 s → 0.745 s) and the vectorized one (1.194 s → 0.915 s). The vectorized
   pipeline was still slower than a plain full run (0.858 s). The cost model only weighs
   time inside $f$, not Cleave's own hashing, so it cannot fix §6.4.
3. **Delta probing is expensive.** It took a median of 0.346 to 0.478 s per stage per
   refresh, depending on the stage, and roughly doubled refresh time at small change
   rates. The cost comes from matching column values against all stored rows. It ran 192
   times (on every non-global stage refresh that received inserted rows) and never
   reported a violation, which is expected: these certificates were correct.
4. **Correctness.** In all 324 refreshes (108 per variant), every stage's stored output
   equalled its transform applied to its own stored input (floats to 6 decimals). End to
   end, v0.1 matched a full recompute exactly in 35 of 36 refreshes on each pipeline, but
   the merge variants did so in only 29 of 36 on the aggregate pipeline. Merging sums in a
   different order changes more last bits: in one traced 20,000-row run, 363 of 2,000 route totals
   differed by at most $4.5 \times 10^{-13}$. More rank ties then break differently in
   `cost_share`, the effect of §6.3. I traced one of these mismatches by hand; the others
   are attributed to the same cause because each stage passed its own check, but I did not
   trace them individually.

## 8.6 Catching wrong certificates

`benchmarks/detection_v02.py` plants three wrong certificates on 199,470 cleaned rows and
runs 12 refreshes of 200 new rows each:

- **corrections:** keep the latest version per shipment. All initial versions are 1, so
  the probe finds `merge(shipment_id: max)`. From refresh 4, version-2 corrections with
  new cost and status arrive, and `max` is wrong.
- **projection:** drop duplicate `(route, weight_kg)` pairs, probed without duplicate
  injection, so it is wrongly classed `row`.
- **size switch:** the transform filters rows only once the table passes a size limit,
  which it crosses at refresh 4.

![Figure 4. Refreshes with wrong output for each planted error and safeguard.](../figures/fig4-detection.png)

| scenario | neither | audit 0.1 (10 seeds) | delta probe | both (10 seeds) |
|---|---|---|---|---|
| corrections | 9 wrong | 3.2 wrong (0 to 9) | 0 wrong, caught at refresh 4 | 0 wrong, caught at refresh 4 in 10/10 |
| projection | 12 wrong | 5.7 wrong (0 to 12) | 0 wrong, caught at refresh 1 | 0 wrong, caught at refresh 1 in 10/10 |
| size switch | 9 wrong | 3.2 wrong (0 to 9) | 9 wrong, never caught | 6.7 wrong (0 to 9) |

For the two data-shaped errors, delta probing caught the problem on the first refresh
where the bad data arrived, so no wrong output was ever kept. The re-probe for corrections
found `key(shipment_id)`, which is right. For projection it found
`key(cost_per_kg, weight_kg)`, which holds on this data only because new rows in the
scenario copy the cost of an existing row. In general it is not a valid key for that
transform. The size switch is invisible to delta probing, because its checks run on a few
hundred rows and never cross the limit; only the full audit can see it. With an audit rate
of 0.1 the audit missed the bug entirely in 1 of 10 seeds. The "both" row is worse than
"audit" alone on this scenario because the two share one random stream, so the audits land
on different refreshes. Delta probing made refreshes slower here too: 2.77 s against 1.45 s
over 12 refreshes for corrections, single seed.

**What v0.2 shows.** Each borrowed mechanism did what it was built for: merge avoided
group recomputes, the cost model avoided the bad key case, delta probing caught
data-shaped errors at once, and deep fingerprints closed a silent staleness bug. None of
them removes the floor set by hashing the source (§6.4). Delta probing as built costs about
as much as hashing, so for now it is better run at a low rate or after code or data-shape
changes than on every refresh. I have not measured lower rates.

# 9. Version 0.3: working on the weak points

An outside review of v0.2 summed up where Cleave loses to established tools. It is slower
than a plain rerun when every step is already a cheap vectorized operation. If you have a
change log or can declare incrementality, simpler tools win. Discovery has a cost. And it
has none of the production features of mature systems. Version 0.3 goes after each point
that a library can address. All numbers in this section come from `results/v0.3/`,
summarized in `results/v0.3/summary.md`, and were measured in one session. As in §8,
compare only within it.

## 9.1 Not hashing what did not change

§6.4 traced the loss on cheap pipelines to a fixed cost: with no change log, Cleave hashed
every row of the export to find the difference. A full recompute also has to read the
export, so the fair comparison is from the file on disk. v0.3 adds `run_file` for CSV
exports. It splits the raw bytes into *content-defined chunks* of lines. A line closes a
chunk when a fingerprint of its first and last 8 bytes is 0 modulo 64, so boundaries
depend on content and an inserted line moves at most the chunks around it, as in rsync-
style deduplication. Each chunk gets a BLAKE2b digest. Chunks whose digest was in the last
export are neither parsed nor hashed. Rows of vanished chunks and of new chunks are reduced
to a net bag difference, so the change is exact whatever the boundaries. When more than
35% of chunks changed, one ordinary parse is cheaper, and Cleave does that instead.

| vectorized pipeline, 1,000,000 rows, 106 MB CSV | full recompute | v0.2 (read + hash all) | v0.3 `run_file` | known changes |
|---|---|---|---|---|
| scattered 0.01% | 2.447 s | 2.988 s | 1.315 s | 0.754 s |
| scattered 0.1% | 2.345 s | 2.885 s | 1.527 s | 0.826 s |
| scattered 1% | 2.409 s | 2.587 s | 2.325 s | 0.820 s |
| scattered 10% | 2.499 s | 2.830 s | 3.456 s | 0.966 s |
| append 0.1% | 2.408 s | 3.130 s | 1.000 s | 0.217 s |
| append 10% | 2.988 s | 3.147 s | 1.309 s | 0.252 s |

![Figure 5. Vectorized pipeline refreshed from a CSV file: full recompute, v0.2, v0.3 chunked reading, and known changes.](../figures/fig5-v03-runtime.png)

At a 0.01% scattered change, v0.3 parsed 68 of 15,723 chunks, and finding the change took
0.727 s instead of a full `read_csv`. The vectorized pipeline, which lost in every v0.1 and
v0.2 configuration, now beats a full recompute in 7 of its 8 configurations. It still
loses at 10% scattered changes (3.456 s against 2.499 s): every chunk has changed by then,
and Cleave pays the parse plus its own bookkeeping. Before the 35% threshold, the 1% case
was also a loss (2.646 s against 2.356 s; `results/v0.3/pre-threshold/`). For the per-row
pipeline, a 0.01% scattered refresh took 1.093 s against 4.929 s for a full recompute and
2.821 s for v0.2. Chunking only helps when the export keeps most of its bytes in place. An
export that is re-sorted every day changes every chunk and falls into the full-parse path.

## 9.2 Using a change log when there is one

If changes are already known (a CDC feed, an append-only log), detecting them is wasted
work. `run_changes(inserted, deleted)` takes them directly. It checks that deleted rows
exist in the stored source and that the columns and dtypes match. Then it propagates
through the same certificates. On the vectorized pipeline it took 0.166 to 0.966 s
(medians) across all 8 configurations, against 2.345 to 2.996 s for a full recompute. The
CDC input itself was produced outside the timed region. With a change log, simpler
incremental tools remain a good choice when the logic can be written by hand. This mode
means Cleave no longer has to lose on change detection when the log exists.

## 9.3 Probing less often, but at the right time

Delta probing on every refresh cost 0.35 to 0.48 s per stage (§8.5). v0.3's default,
`delta_probe="adaptive"`, starts by probing every refresh and halves the rate after each
clean probe, down to 0.1. A violation or a reprobe resets it. A probe is also *forced* when
arriving rows carry a value never seen in a low-cardinality column of the stage's input
(at most 1,000 distinct values, tracked as strings). That signal is cheap, because it only
looks at the inserted rows. On the three planted errors of §8.6:

| scenario | every refresh (v0.2) | adaptive (v0.3) |
|---|---|---|
| corrections | 0 wrong, caught at refresh 4; 2.77 s | 0 wrong, caught at refresh 4 in 11/11 runs, where the new `version` value forces a probe; 2.66 s |
| projection | 0 wrong, caught at refresh 1; 3.36 s | 0 wrong, caught at refresh 1 in 11/11; 1.93 s |
| size switch | 9 wrong, never caught; 1.66 s | 9 wrong without audit; with audit 0.1, 5.8 wrong on average, caught in 6 of 10 seeds; 1.17 s |

Seconds are the total for 12 refreshes, single seed without audit. The two columns come
from different sessions on the same kind of machine. Adaptive probing kept the detections
that delta probing achieved and cut its cost where nothing was wrong. It still cannot see
a size-dependent bug.

## 9.4 Production gaps a library can close

- **State without pickle.** State is now a directory: Parquet tables plus a JSON manifest,
  written to a temporary folder and moved into place. Loading it never unpickles anything.
  At 1,000,000 rows it took 82.3 MB against 289.5 MB for the v0.2 pickle and loaded in
  0.195 s against 0.145 s. Saving is slower: 0.881 s against 0.137 s. The pickle format
  did not keep the CSV chunk index; the directory does.
- **Schema changes.** If the source's columns or dtypes change, every stage is recomputed
  and reprobed, instead of diffing incompatible rows.
- **Observability.** Every run can append a JSON line with the source mode, time spent
  finding the change, chunks parsed, and per-stage mode, rows recomputed and probe and
  audit outcomes. `cleave log` prints the history.
- **First run.** Probing and value tracking make the first run slower than a plain one:
  4.598 s against 2.803 s for the vectorized pipeline, and 7.456 s against 5.228 s for the
  per-row one (`results/v0.3/first_run.json`). The first value-tracking version
  stringified every column and took 8.134 s; it now checks cardinality first.

Not addressed: connectors, retries, scheduling, schema evolution beyond "recompute",
distributed or out-of-core execution, and chunked reading of formats other than
newline-delimited CSV. Cleave is a library that a scheduler calls, not an orchestrator, and
mature systems remain the better choice when those features are needed.

**Correctness in v0.3.** All 48 `run_file` refreshes were bag-identical to a full
recompute, and all 48 `run_changes` refreshes matched it after rounding floats to 6
decimals. The test suite has 31 tests.

# 10. Version 0.4: two inputs, and telling an inner join from a left join

Every version so far had one limit in common: a step took one table. Real ETL joins facts
(shipments) to dimensions (routes, rate cards, carriers), and dimensions change too. When
one route's price changes, a pipeline with a black-box join has two options: recompute
the join, or trust a hand-written rule. Version 0.4 extends split probing to steps
`f(main, side)` and finds which refresh rule applies, again by running `f`. Numbers are in
`results/v0.4/` and `results/v0.4/summary.md`.

## 10.1 Three identities on two inputs

With $A$ the main table and $B$ the side table:

- **left-linear:** $f(A_1 ⊎ A_2, B) = f(A_1, B) ⊎ f(A_2, B)$ for random splits of $A$;
- **right-linear:** $f(A, B_1 ⊎ B_2) = f(A, B_1) ⊎ f(A, B_2)$ for random splits of $B$;
- **co-keyed on $(a, b)$:** $f(A, B) = f(A|_K, B|_K) ⊎ f(A|_{K^{c}}, B|_{K^{c}})$, where $K$ is a
  random subset of key values, applied to column $a$ of $A$ and column $b$ of $B$ together.
  Candidate pairs are same-named columns, then pairs where most of $b$'s values occur in
  $a$, so a renamed key (`route` against `route_id`) is found too.

A step that is both left- and right-linear is **bilinear**; one that is only left-linear is
**left**; anything else is **global**.

**Rule 4 (bilinear).** With $A' = (A - D_A) ⊎ I_A$ and $B' = (B - D_B) ⊎ I_B$,
$$f(A', B') = f(A, B) - f(D_A, B) ⊎ f(I_A, B) - f(A', D_B) ⊎ f(A', I_B).$$
*Proof.* Apply Rule 1 to the second argument with the first fixed at $A'$, then to the first
argument with the second fixed at $B$. Each step uses only one linearity. ∎

With a co-key, each term shrinks: $f(X, Y) = f(X, Y|_{K(X)})$, where $K(X)$ is the set of
key values in $X$. This follows from the co-key identity and $f(∅, \cdot) = ∅$, which
left-linearity implies. So a price change for one route evaluates $f$ only on that route's
shipments, against the old and new price rows. A **left** step refreshes changes in $A$
the same way, but must rerun on any change to $B$.

## 10.2 The inner-join / left-join distinction

An inner join and a left join look almost identical in code (`how="inner"` against
`how="left"`). The probe classifies them differently without being told. An inner join
passes all three identities. A left join fails right-linearity, because a shipment whose
route is missing from one half of a split side table is emitted, with empty columns, once
per half. So Cleave learns from behaviour alone that a dimension change can be pushed
through an inner join row by row, but forces a left join to rerun. The same test sorts
semi-joins, anti-joins and steps that use a whole-side statistic (an average rate) as
*left*: correct for the main table, unsafe to update from side changes. A join followed
by a normalization over the whole result is *global*.

On a suite of 11 two-input transforms with hand-labelled truths and 5 seeds each, the
probe chose the exact class and co-key in 55 of 55 runs with duplicate injection on both
inputs. Without injection it got 45 exact and 10 unsafe: the semi-join and a "deduplicate
the side table, then join" step passed as bilinear in all 5 seeds. The route table has one
row per route, so nothing in it could expose them. This is the failure of §6.1, appearing
again on the second input. The median probe took 0.452 s.

## 10.3 Results

The pipeline is `clean` → `enrich` (join with a 2,000-row route table, then an estimated
cost per shipment) → per-region totals, on 1,000,000 shipments read from CSV with
`run_file`. Four variants saw the same sequence of changes: a full recompute, Cleave with
an inner-join `enrich` (probed `bilinear(route=route)`), Cleave with a left-join `enrich`
(probed `left(route=route)`), and Cleave with the inner join *declared* global, which shows
what a black-box join without algebra costs.

![Figure 6. Rate-card updates refreshed through an inner join (bilinear), a left join (left-linear) and a join treated as a black box.](../figures/fig6-v04-joins.png)

| change | full recompute | inner (bilinear) | left | join as black box | rows through `enrich` (inner) |
|---|---|---|---|---|---|
| 1 route's rate | 3.093 s | 0.988 s | 1.338 s | 1.399 s | 1,036 |
| 20 routes' rates | 2.963 s | 0.903 s | 1.345 s | 1.324 s | 19,796 |
| 200 routes' rates | 2.853 s | 1.003 s | 1.237 s | 1.297 s | 199,350 |
| 0.01% of facts | 2.991 s | 1.799 s | 1.659 s | 2.025 s | 132 |
| 1% of facts | 3.079 s | 3.205 s | 2.435 s | 3.068 s | 13,286 |
| 0.1% facts + 20 routes | 3.155 s | 1.525 s | 1.969 s | 2.019 s | 21,467 |

Medians of 3 refreshes; a full recompute of the left-join pipeline took 2.707 to 3.162 s
(median per row of the table).

1. **Dimension updates are where bilinearity pays.** For one changed route, the inner join
   passed 1,036 rows to `enrich` instead of 997,310. The black-box join still beat a full
   recompute, because chunked reading and the other incremental stages help it too. The
   gap between the black-box join and the inner join is what the probe adds.
2. **The left join behaves as its class says.** A rate change reruns its `enrich`
   (`full(side)`), while fact changes go through the delta rule (`left`, 132 rows at 0.01%).
3. **Not a universal win.** At 1% scattered fact changes, the inner variant's median
   (3.205 s, range 2.350 to 3.607 s) was above the full recompute (3.079 s). That case is
   dominated by parsing changed chunks (§9.1), and the timings varied widely.
4. **Correctness.** All 18 refreshes of every variant matched a full recompute after
   rounding floats to 6 decimals; 11 of 18 matched exactly. The 7 exact misses happened in
   all three variants alike, including the one that recomputes the join in full. That
   points at float summation in the downstream region totals rather than at Rule 4, but I
   did not trace them individually.
5. **First run.** With probing, the first run took 6.536 to 7.243 s across the three
   variants.

**Caveats of v0.4.**
- A side table is an external table passed by name, and it is hashed in full whenever it is
  passed, so it is meant to be dimension-sized.
- Two inputs that both come from the pipeline, and steps with more than two inputs, are not
  supported.
- Delta probing does not yet cover two-input steps, although audits do.
- The co-key search tries single-column pairs only.
- The suite and the classes are mine, as before.

# 11. Limitations

- **One machine, one synthetic dataset, one run per configuration.** Three refreshes per
  point, no confidence intervals. Results on real exports may differ.
- **I wrote the probe suite**, and both probe fixes were developed against it. A suite
  written by someone else, or transforms from real codebases, is the honest next test.
- **No soundness guarantee.** A transform can pass every probe and still violate its class
  on future data, through rare values, data-size thresholds or time. Delta probing catches
  data-shaped violations when the data arrives, but not size-dependent ones (§8.6). The
  audit limits how long those last; it does not prevent wrong output before the first audit.
- **Merge combiners are a fixed menu** (sum, max, min, first, weighted mean). Anything else
  falls back to the key rule. Merged float sums drift in the last bits, so the audit re-bases
  them rather than demoting the stage. The menu was also written by me.
- **Delta probing cost** grows with the stored table, because it searches every column of
  every stored row. Adaptive probing (§9.3) runs it less often but does not make one probe
  cheaper.
- **Chunked reading** works only for newline-delimited CSV whose bytes mostly stay in
  place. It loses to a full recompute at 10% scattered changes, and a re-sorted export
  gets no benefit.
- **At most two inputs per stage** (since v0.4), and the second must be an external side
  table, hashed in full whenever it is passed. Joins of two pipeline-internal tables, and
  delta probing of two-input stages, are not supported.
- **Bag semantics.** Row order is not preserved, and order-dependent or float-tie-sensitive
  transforms can differ from a full run (§6.3).
- **Memory.** The source snapshot and every stage output are kept in memory. Since v0.3
  they are stored on disk as Parquet; only the deprecated `.pkl` format unpickles.
- **Not compared against other systems.** I did not benchmark Enzyme, dbt, Materialize or
  Feldera. The baseline is the same pandas code run in full.
- **No one else has reviewed this.** This is a preprint by one author.

# 12. Conclusion

A pipeline can learn a useful amount about a transform it cannot read by running it on
split inputs: whether it maps rows independently and, if not, which column it groups by.
That is enough to apply the standard row-wise and per-group maintenance rules to plain
Python code. The measurement shows that the idea pays off when the transforms are
expensive per row. It also shows that without a change log, detecting the change can cost
more than the transform. Version 0.2 shows that mechanisms from analysable systems carry
over to opaque code once they are recast as tests. Merge operators can be found by trying
them, costs can be learned from timings, and certificates can be re-checked on the rows
that arrive. Future work: an index that makes delta probing independent of table size,
joins between pipeline-internal tables, multi-column co-keys, and a larger merge menu. Version 0.3 removed the largest fixed cost for
file exports by not reading what did not change. What remains is the cost of the
transforms on the change itself, which is what incremental maintenance was meant to pay.

# References

[1] A. Gupta, I. S. Mumick. Maintenance of Materialized Views: Problems, Techniques, and Applications. *IEEE Data Engineering Bulletin* 18(2), 1995.

[2] F. McSherry, D. G. Murray, R. Isaacs, M. Isard. Differential Dataflow. *CIDR*, 2013.

[3] M. Budiu, T. Chajed, F. McSherry, L. Ryzhyk, V. Tannen. DBSP: Automatic Incremental View Maintenance for Rich Query Languages. *PVLDB* 16(7), 2023.

[4] J. Gjengset et al. Noria: dynamic, partially-stateful data-flow for high-performance web applications. *OSDI*, 2018.

[5] J. Gibbons. The Third Homomorphism Theorem. *Journal of Functional Programming* 6(4), 1996.

[6] K. Morita, A. Morihata, K. Matsuzaki, Z. Hu, M. Takeichi. Automatic Inversion Generates Divide-and-Conquer Parallel Programs. *PLDI*, 2007.

[7] P. Carbone et al. Apache Flink: Stream and Batch Processing in a Single Engine. *IEEE Data Engineering Bulletin* 38(4), 2015.

[8] M. Armbrust et al. Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark. *SIGMOD*, 2018.

[9] T. Y. Chen, S. C. Cheung, S. M. Yiu. Metamorphic Testing: A New Approach for Generating Next Test Cases. Technical Report HKUST-CS98-01, 1998.

[10] Z. Wang, R. Fang, L. Zheng, D. Tang, I. Dillig. Homomorphism Calculus for User-Defined Aggregations. *Proc. ACM Program. Lang.* 9 (OOPSLA2), Article 294, 2025. arXiv:2508.15109.

[11] R. Yadav, S. Abeysinghe, M. Yang, et al. Enzyme: Incremental View Maintenance for Data Engineering. *SIGMOD Companion*, 2026. arXiv:2603.27775.

[12] dbt Labs. Incremental models. dbt documentation.

[13] Palantir. Incremental transforms (Python). Foundry documentation.

[14] CocoIndex. Incremental processing (blog and documentation), cocoindex.io, 2025, updated 2026.

[15] K. Claessen, J. Hughes. QuickCheck: A Lightweight Tool for Random Testing of Haskell Programs. *ICFP*, 2000.

[16] U. A. Acar. Self-Adjusting Computation. PhD thesis, Carnegie Mellon University, 2005.

[17] M. A. Hammer, K. Y. Phang, M. Hicks, J. S. Foster. Adapton: Composable, Demand-Driven Incremental Computation. *PLDI*, 2014.

[18] A. Mokhov, N. Mitchell, S. Peyton Jones. Build Systems à la Carte. *ICFP*, 2018.

[19] A. Duque-Torres, D. Pfahl. Towards a Complete Metamorphic Testing Pipeline. *ICSME*, 2023. arXiv:2310.00338.
