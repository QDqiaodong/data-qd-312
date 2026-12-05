"""Acceptance scenario 3: large-scale reconcile + ambiguous gate + exact publish.

Run under the production validator's address-space cap, e.g.:

    ulimit -v 98304 && python3 -B stress_scenario.py

The synthetic evidence is built from a hidden integer allocation so the
reconciled pool is guaranteed consistent.  All counts exceed 32 bits in
aggregate (and the per-column pooled counts are above 2**32 as well).
"""
import resource
import sys
import tempfile
import time
from bisect import bisect_left
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from histograms import Collector, Histogram, Incompatible  # noqa: E402

S_SOURCES = 256
M_BOUNDS = 4096
PER_SOURCE = 32
COHORT_SIZE = 64
GATE_BOUND_INDEX = 2047  # bound value B[2047] == 2048


def vm_size_kb():
    try:
        for line in open('/proc/self/status', encoding='ascii'):
            if line.startswith('VmSize:'):
                return int(line.split()[1])
    except OSError:
        pass
    return -1


def build_evidence():
    bounds = tuple(range(1, M_BOUNDS + 1))  # 4096 strict finite boundaries
    n_fine = M_BOUNDS + 1

    # Non-zero pooled fine counts, each above 2**32, deterministic and bounded.
    pooled_counts = tuple(
        5_000_000_000
        + (f % 13) * 777_777_777
        + (f * 1009 % 99_991) * 10_000
        for f in range(n_fine)
    )
    pooled = Histogram(bounds, pooled_counts)

    # Staggered, per-source boundary index sets (32 each -> 8192 total).
    boundary_indexes = []
    for s in range(S_SOURCES):
        chosen = []
        seen = set()
        j = 0
        while len(chosen) < PER_SOURCE:
            value = (s * 53 + j * 127 + (j * j * 13 + s * 17) % 127) % M_BOUNDS
            if value not in seen:
                seen.add(value)
                chosen.append(value)
            j += 1
        boundary_indexes.append(sorted(chosen))

    # Hidden allocation: every fine column is split with positive integer shares
    # across all sources; accumulate each source's coarse bucket counts.
    seg_counts = [[0] * (PER_SOURCE + 1) for _ in range(S_SOURCES)]
    for f, demand in enumerate(pooled_counts):
        base, rem = divmod(demand, S_SOURCES)
        for s in range(S_SOURCES):
            share = base + (1 if s < rem else 0)  # all shares positive, exact sum
            seg = bisect_left(boundary_indexes[s], f)
            seg_counts[s][seg] += share

    sources = []
    for s in range(S_SOURCES):
        idxs = boundary_indexes[s]
        sb = tuple(bounds[i] for i in idxs)
        sc = tuple(seg_counts[s])
        hist = Histogram(sb, sc)
        sources.append((f'source-{s:03d}', 1, hist, idxs))
    return pooled, sources, boundary_indexes


def main():
    t_start = time.time()
    print(f'[start] VmSize={vm_size_kb()} KiB')
    pooled, sources, boundary_indexes = build_evidence()
    total_pooled = sum(pooled.counts)
    print(f'[data] sources={len(sources)} pooled_bounds={len(pooled.bounds)} '
          f'source_boundaries={sum(len(s[2].bounds) for s in sources)}')
    print(f'[data] pooled_total={total_pooled} (2**32={2**32}, '
          f'above32={total_pooled > 2**32}) max_fine_count={max(pooled.counts)}')
    assert total_pooled <= 2**63 - 1
    assert sum(sum(s[2].counts) for s in sources) == total_pooled

    with tempfile.TemporaryDirectory(prefix='hist-stress-', dir='/tmp') as temp:
        db_path = Path(temp) / 'stress.db'
        collector = Collector(db_path)
        t = time.time()
        for name, generation, hist, _idxs in sources:
            collector.ingest(name, generation, hist)
        print(f'[ingest] {len(sources)} sources in {time.time() - t:.2f}s '
              f'VmSize={vm_size_kb()} KiB')

        generations = {name: gen for name, gen, _h, _i in sources}
        t = time.time()
        window = collector.reconcile(generations, pooled)
        print(f'[reconcile] window frozen in {time.time() - t:.2f}s '
              f'VmSize={vm_size_kb()} KiB')

        cohort = tuple(f'source-{s:03d}' for s in range(COHORT_SIZE))
        bound_value = pooled.bounds[GATE_BOUND_INDEX]
        t = time.time()
        least, greatest, decision = window.gate(cohort, bound_value, 0)
        # Find an allowance that yields each decision using the real range.
        hold = window.gate(cohort, bound_value, least)[2]
        admit = window.gate(cohort, bound_value, greatest)[2]
        block = window.gate(cohort, bound_value, max(0, least - 1))[2]
        print(f'[gate] cohort={COHORT_SIZE} sources bound={bound_value} '
              f'(pooled index {GATE_BOUND_INDEX})')
        print(f'[gate] exceed range least={least} greatest={greatest} '
              f'ambiguous={least < greatest} compute={time.time() - t:.2f}s')
        print(f'[gate] decisions: allowance=least({least}) -> {hold}; '
              f'allowance=greatest({greatest}) -> {admit}; '
              f'allowance=least-1({max(0, least - 1)}) -> {block}')
        assert least < greatest, 'stress gate was expected to be ambiguous'
        assert hold == 'hold' and admit == 'admit' and block == 'block'

        # Same window: exact publication of source-0 over 8 of its own boundaries.
        s0_name, _g, s0_hist, s0_idxs = sources[0]
        publish_positions = s0_idxs[:8]
        publish_bounds = tuple(pooled.bounds[i] for i in publish_positions)
        t = time.time()
        published = window.publish((s0_name,), publish_bounds)
        expected = s0_hist.project(publish_bounds)
        print(f'[publish] cohort=({s0_name},) bounds={publish_bounds} '
              f'in {time.time() - t:.2f}s')
        print(f'[publish] counts={published.counts}')
        print(f'[publish] total={sum(published.counts)} '
              f'matches_source_projection={published == expected}')
        assert published == expected
        active_now = collector.active()
        assert active_now == published
        reopened = Collector(db_path)
        assert reopened.active() == published
        print('[persist] reopened database active == published histogram: OK')

    usage = resource.getrusage(resource.RUSAGE_SELF)
    print(f'[done] elapsed={time.time() - t_start:.2f}s '
          f'VmSize_peak_now={vm_size_kb()} KiB maxrss={usage.ru_maxrss} KiB')
    print('SCENARIO 3 STRESS PASS')


if __name__ == '__main__':
    main()
