# Exact histogram federation

`Collector.ingest(source, generation, Histogram)` persists the latest histogram for each producer. Every bound is an inclusive upper bound in a caller-defined shared unit, and the final count covers all larger observations. Counts are per bucket. Same-generation identical replay is a no-op. Stale or conflicting inputs are refused.

`publish(sources, bounds)` combines the latest snapshot for each requested source in a single SQLite transaction. Publication requires every output boundary to be present at every source, since splitting a source bucket would invent a distribution. A failed publication leaves the previous active histogram readable. Sources coordinate sampling periods, temporality and units externally. Generations order replacements for one producer and carry no common time meaning.

## Reconcile one evidence window

During a rolling bucket switch the monitor holds two evidence pieces for the same sampling window: the pooled fine-bucket histogram over **all** sources (which includes the excluded group), and each source's own histogram (some still coarse). `reconcile(generations, pooled)` reads every listed source's current `(generation, Histogram)` in one SQLite snapshot, checks that every source boundary belongs to `pooled.bounds`, and solves whether the integer coarse counts can be split into the fine buckets so every fine total equals `pooled`. On success it returns an immutable `Window`; later `ingest` calls do not affect it, and several windows can be held and published from independently. `reconcile` never changes the active publication.

`generations` is `{source_name: generation}` with exactly the sources that make up `pooled` (names are case-sensitive, 1–128 chars). Business rejections are `Incompatible` with a `reason` attribute, checked in this order:

- `source_generation` — a listed source is missing or its current generation differs;
- `source_boundaries` — a source finite boundary is not in `pooled.bounds`;
- `inconsistent_pool` — no integer allocation satisfies all coarse and fine counts.

Parameter shape, out-of-range values and unknown cohort sources raise `ValueError`. A window covers at most 256 sources, 4096 pooled finite boundaries and 8192 source finite boundaries in total; accepted boundaries, budgets and counts are at most `2**63-1` and booleans are not integers.

## Gate and exact publish on the same window

```python
from histograms import Collector, Histogram, Incompatible

collector = Collector('buckets.db')
pooled = Histogram((10, 20, 30), (3, 4, 2, 1))
collector.ingest('east', 1, Histogram((20,), (4, 1)))
collector.ingest('west', 1, Histogram((20, 30), (3, 1, 1)))

# generations pin the evidence read in one snapshot
window = collector.reconcile({'east': 1, 'west': 1}, pooled)

# Budget gate for the east cohort: samples strictly above bound 10.
# Returns (least, greatest, decision) over EVERY compatible allocation.
print(window.gate(('east',), 10, 4))   # (2, 5, 'hold')
print(window.gate(('east',), 10, 5))   # (2, 5, 'admit')

# Exact publication over 1..8 pooled boundaries. The excluded west evidence is
# still part of the reconcile and constrains the allocation.
print(window.publish(('east',), (30,)))          # Histogram((30,), (5, 0))
try:
    window.publish(('east',), (10, 20, 30))
except Incompatible as exc:
    print(exc.reason)                            # 'ambiguous'
```

`Window.gate(cohort, bound, allowance)` takes a non-empty duplicate-free tuple of window source names, one pooled boundary and a non-negative integer budget. It returns `(least, greatest, decision)` where the two counts are the attainable minimum/maximum number of cohort samples strictly above `bound` across all compatible full allocations: `admit` when `greatest <= allowance`, `block` when `least > allowance`, otherwise `hold`. The gate never reads or writes the active publication; it can judge the budget even when the fine buckets cannot be published exactly.

`Window.publish(cohort, bounds)` accepts 1–8 strictly increasing boundaries taken from `pooled.bounds` (the output includes the overflow bucket). It returns the cohort `Histogram` only when every output bucket count is identical across all compatible allocations; otherwise it raises `Incompatible(reason='ambiguous')` and leaves the previous active result untouched. A successful window publish atomically replaces the same `published` row used by the legacy `Collector.publish`; the last successful commit wins and is visible after reopening the database.

## Run locally

Python 3.9+ and the standard library. The sample merges two synthetic latency distributions, then checks that an incompatible request leaves the previous publication active.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
merged=7,10,7 total=24 split_bucket=rejected previous_publication=retained
```

The acceptance scenarios (including the 256-source / 4096-boundary / >32-bit-count stress) live in `test_reconcile.py` and `stress_scenario.py`. The stress driver is designed for the production validator's address-space cap and can be run as:

```sh
ulimit -v 98304 && python3 -B stress_scenario.py
```

It prints the reconciled scale, an ambiguous cross-boundary gate range with `hold`/`admit`/`block` budgets, the exact published buckets, and the reopened-database check.
