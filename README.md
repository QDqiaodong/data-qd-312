# Exact histogram federation

`Collector.ingest(source, generation, Histogram)` persists the latest histogram for each producer. Every bound is an inclusive upper bound in a caller-defined shared unit, and the final count covers all larger observations. Counts are per bucket. Same-generation identical replay is a no-op. Stale or conflicting inputs are refused.

`publish(sources, bounds)` combines the latest snapshot for each requested source in a single SQLite transaction. Publication requires every output boundary to be present at every source, since splitting a source bucket would invent a distribution. A failed publication leaves the previous active histogram readable. Sources coordinate sampling periods, temporality and units externally. Generations order replacements for one producer and carry no common time meaning.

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
