"""Publish exact common-boundary histograms from independent sources.

Besides the legacy :meth:`Collector.publish` (merge common boundaries),
:meth:`Collector.reconcile` freezes one evidence window from a single SQLite
snapshot.  A :class:`Window` can answer budget gates and exact publications over
every integer allocation compatible with the pooled fine histogram and the
per-source coarse histograms.  The allocation problem is an interval
transportation flow solved with compact integer arrays so the 256-source /
4096-boundary scale stays inside a 96 MiB address space.
"""
import json
import sqlite3
import sys
import heapq
from array import array
from collections import deque
from contextlib import closing, contextmanager
from dataclasses import dataclass

sys.setrecursionlimit(max(sys.getrecursionlimit(), 100000))

LIMIT = 2 ** 63 - 1
MAX_SOURCES = 256
MAX_POOL_BOUNDS = 4096
MAX_SOURCE_BOUNDARIES = 8192
MAX_PUBLISH_BOUNDS = 8

REASON_SOURCE_GENERATION = 'source_generation'
REASON_SOURCE_BOUNDARIES = 'source_boundaries'
REASON_INCONSISTENT_POOL = 'inconsistent_pool'
REASON_AMBIGUOUS = 'ambiguous'


@dataclass(frozen=True)
class Histogram:
    bounds: tuple
    counts: tuple

    def __post_init__(self):
        if (not isinstance(self.bounds, tuple) or not isinstance(self.counts, tuple)
                or not self.bounds or len(self.counts) != len(self.bounds) + 1
                or any(type(v) is not int or v < 0 for v in self.bounds + self.counts)
                or tuple(sorted(set(self.bounds))) != self.bounds):
            raise ValueError('expected ordered bounds and one nonnegative count per bucket including overflow')

    def project(self, bounds):
        if not set(bounds) <= set(self.bounds):
            raise Incompatible('requested boundary would split an input bucket')
        result = [0] * (len(bounds) + 1)
        target = 0
        for bound, count in zip(self.bounds, self.counts):
            result[target] += count
            if target < len(bounds) and bound == bounds[target]:
                target += 1
        result[-1] += self.counts[-1]
        return Histogram(bounds, tuple(result))


class Incompatible(ValueError):
    """Business rejection.  ``reason`` is one of the reconcile/window codes
    (``None`` for legacy callers that only raise a message)."""

    def __init__(self, *args, reason=None):
        super().__init__(*args)
        self.reason = reason


def _load(body):
    bounds, counts = json.loads(body)
    return Histogram(tuple(bounds), tuple(counts))


class Collector:
    def __init__(self, path):
        self.path = path
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS inputs (source TEXT PRIMARY KEY, generation INTEGER, body TEXT)')
            db.execute('CREATE TABLE IF NOT EXISTS published (id INTEGER PRIMARY KEY CHECK(id=1), body TEXT)')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def _encode(histogram):
        return json.dumps((histogram.bounds, histogram.counts), separators=(',', ':'))

    def ingest(self, source, generation, histogram):
        if (not isinstance(source, str) or not source or type(generation) is not int
                or not 0 <= generation < 2**63 or not isinstance(histogram, Histogram)):
            raise ValueError('invalid snapshot identity or payload')
        body = self._encode(histogram)
        with self._db(write=True) as db:
            previous = db.execute('SELECT generation,body FROM inputs WHERE source=?', (source,)).fetchone()
            if previous:
                if (generation, body) == previous:
                    return False
                if generation <= previous[0]:
                    raise ValueError('stale or conflicting source generation')
            db.execute('INSERT OR REPLACE INTO inputs VALUES (?,?,?)', (source, generation, body))
        return True

    def publish(self, sources, bounds):
        sources, bounds = tuple(sources), tuple(bounds)
        Histogram(bounds, (0,) * (len(bounds) + 1))
        if not sources or len(set(sources)) != len(sources):
            raise ValueError('expected distinct participating sources')
        totals = [0] * (len(bounds) + 1)
        with self._db(write=True) as db:
            for source in sources:
                row = db.execute('SELECT body FROM inputs WHERE source=?', (source,)).fetchone()
                if row is None:
                    raise Incompatible(f'missing source {source}')
                projected = _load(row[0]).project(bounds)
                totals = [left + right for left, right in zip(totals, projected.counts)]
            result = Histogram(bounds, tuple(totals))
            db.execute('INSERT OR REPLACE INTO published VALUES (1,?)', (self._encode(result),))
        return result

    def reconcile(self, generations, pooled):
        """Freeze one evidence window for ``generations`` (``{source: generation}``)
        against the pooled fine ``Histogram``.

        All current ``(generation, histogram)`` rows are read in one SQLite
        snapshot.  Raises :class:`Incompatible` with ``reason`` in
        ``source_generation`` / ``source_boundaries`` / ``inconsistent_pool``
        (checked in that order).  Does not touch the active publication.
        """
        if not isinstance(generations, dict) or not generations:
            raise ValueError('generations must be a non-empty {source: generation} mapping')
        if not isinstance(pooled, Histogram):
            raise ValueError('pooled must be a Histogram')
        names = list(generations)
        if len(names) > MAX_SOURCES:
            raise ValueError(f'at most {MAX_SOURCES} sources per window')
        for name, generation in generations.items():
            if not isinstance(name, str) or not 1 <= len(name) <= 128:
                raise ValueError('source names must be strings of length 1..128')
            if type(generation) is not int or not 0 <= generation < 2 ** 63:
                raise ValueError('generation must be a non-boolean int in [0, 2**63)')
        if len(pooled.bounds) > MAX_POOL_BOUNDS:
            raise ValueError(f'at most {MAX_POOL_BOUNDS} pooled boundaries per window')
        for bound in pooled.bounds:
            if bound > LIMIT:
                raise ValueError('boundary exceeds 2**63-1')
        for count in pooled.counts:
            if count > LIMIT:
                raise ValueError('histogram count exceeds 2**63-1')
        if sum(pooled.counts) > LIMIT:
            raise ValueError('histogram total exceeds 2**63-1')

        # Single read snapshot for every source in this window.
        snapshots = {}
        with self._db() as db:
            for name in names:
                row = db.execute(
                    'SELECT generation, body FROM inputs WHERE source=?', (name,)
                ).fetchone()
                if row is None or row[0] != generations[name]:
                    raise Incompatible(
                        f'source {name!r} is missing or its generation differs',
                        reason=REASON_SOURCE_GENERATION,
                    )
                snapshots[name] = (row[0], _load(row[1]))

        pooled_pos = {bound: i for i, bound in enumerate(pooled.bounds)}
        evidence = []
        total_source_bounds = 0
        for name in names:
            generation, histogram = snapshots[name]
            total_source_bounds += len(histogram.bounds)
            for bound in histogram.bounds:
                if bound not in pooled_pos:
                    raise Incompatible(
                        f'source {name!r} has boundary {bound!r} not in pooled bounds',
                        reason=REASON_SOURCE_BOUNDARIES,
                    )
            for count in histogram.counts:
                if count > LIMIT:
                    raise ValueError('source histogram count exceeds 2**63-1')
            if sum(histogram.counts) > LIMIT:
                raise ValueError('source histogram total exceeds 2**63-1')

            positions = [pooled_pos[bound] for bound in histogram.bounds]
            segments = []
            previous = -1
            for i, position in enumerate(positions):
                segments.append((previous + 1, position, histogram.counts[i]))
                previous = position
            segments.append((positions[-1] + 1, len(pooled.bounds), histogram.counts[-1]))
            evidence.append(_SourceEvidence(name, generation, histogram, tuple(positions),
                                            tuple(segments)))

        if total_source_bounds > MAX_SOURCE_BOUNDARIES:
            raise ValueError(
                f'at most {MAX_SOURCE_BOUNDARIES} source boundaries in total per window'
            )

        n_fine = len(pooled.bounds) + 1
        buckets = []
        for source_index, item in enumerate(evidence):
            for left, right, count in item.segments:
                buckets.append((left, right, count, source_index))

        if not flow_feasible(n_fine, pooled.counts, buckets):
            raise Incompatible(
                'no integer allocation satisfies every source and pooled count',
                reason=REASON_INCONSISTENT_POOL,
            )

        return Window(self, pooled, tuple(evidence), tuple(buckets))

    def active(self):
        with self._db() as db:
            row = db.execute('SELECT body FROM published').fetchone()
            return _load(row[0]) if row else None


@dataclass(frozen=True)
class _SourceEvidence:
    name: str
    generation: int
    histogram: Histogram
    positions: tuple
    segments: tuple


# ---------------------------------------------------------------------------
# Interval-transportation solver
#
# Fine columns 0..n-1 carry exact pooled counts P[f].  Every coarse bucket is a
# supply c attached to a contiguous interval [l, r] of fine columns; an
# allocation assigns integer x[k, f] over those intervals with row sums c and
# column sums P.  All graphs use compact typed arrays so a million arcs stay
# inside the 96 MiB address-space budget.
# ---------------------------------------------------------------------------

class _CompactGraph:
    __slots__ = ('n', 'head', 'to', 'nxt', 'cap', 'cost')

    def __init__(self, n, with_cost=False):
        self.n = n
        self.head = array('i', [-1]) * n
        self.to = array('i')
        self.nxt = array('i')
        self.cap = array('q')
        self.cost = array('b') if with_cost else None

    def add_edge(self, u, v, cap, cost=0):
        e = len(self.to)
        self.to.append(v)
        self.cap.append(cap)
        self.nxt.append(self.head[u])
        if self.cost is not None:
            self.cost.append(cost)
        self.head[u] = e
        r = e + 1
        self.to.append(u)
        self.cap.append(0)
        self.nxt.append(self.head[v])
        if self.cost is not None:
            self.cost.append(-cost)
        self.head[v] = r


def flow_feasible(n_fine, pooled_counts, buckets):
    """True iff an integer allocation satisfies every row and column sum."""
    row_total = sum(item[2] for item in buckets)
    col_total = sum(pooled_counts)
    if row_total != col_total:
        return False
    total = row_total
    k_count = len(buckets)
    source = 0
    unit0 = 1
    fine0 = 1 + k_count
    sink = fine0 + n_fine
    node_count = sink + 1
    graph = _CompactGraph(node_count)
    for k, (left, right, count, _source_index) in enumerate(buckets):
        if count == 0:
            continue
        unit = unit0 + k
        graph.add_edge(source, unit, count)
        for fine in range(left, right + 1):
            graph.add_edge(unit, fine0 + fine, count)
    for fine, demand in enumerate(pooled_counts):
        if demand:
            graph.add_edge(fine0 + fine, sink, demand)

    head, to, nxt, cap = graph.head, graph.to, graph.nxt, graph.cap
    pushed_total = 0

    def bfs_levels():
        level = [-1] * node_count
        level[source] = 0
        queue = deque([source])
        while queue:
            u = queue.popleft()
            next_level = level[u] + 1
            arc = head[u]
            while arc != -1:
                if cap[arc] > 0:
                    v = to[arc]
                    if level[v] < 0:
                        level[v] = next_level
                        queue.append(v)
                arc = nxt[arc]
        return level

    while pushed_total < total:
        level = bfs_levels()
        if level[sink] < 0:
            break
        current = list(head)

        def dfs(u, pushed):
            if u == sink:
                return pushed
            arc = current[u]
            while arc != -1:
                v = to[arc]
                if cap[arc] > 0 and level[v] == level[u] + 1:
                    allowance = pushed if pushed < cap[arc] else cap[arc]
                    sent = dfs(v, allowance)
                    if sent:
                        cap[arc] -= sent
                        cap[arc ^ 1] += sent
                        return sent
                arc = nxt[arc]
                current[u] = arc
            current[u] = -1
            return 0

        while pushed_total < total:
            sent = dfs(source, total - pushed_total)
            if not sent:
                break
            pushed_total += sent
    return pushed_total == total


def _segment_size(n_fine):
    size = 1
    while size < n_fine:
        size <<= 1
    return size


def _min_prefix_cost(n_fine, pooled_counts, buckets, cohort_flag, prefix):
    """Minimum over feasible allocations of the cohort flow landing in fine
    columns ``0..prefix``.  Cost edges are 0/1; interval edges are compressed
    through a segment tree (cost is charged on the range-cover arc)."""
    k_count = len(buckets)
    total = sum(pooled_counts)
    size = _segment_size(n_fine)
    source = 0
    unit0 = 1
    tree_base = unit0 + k_count
    sink = tree_base + 2 * size
    node_count = sink + 1
    infinity_cap = total if total > 0 else 1

    graph = _CompactGraph(node_count, with_cost=True)

    for node in range(1, size):
        graph.add_edge(tree_base + node, tree_base + 2 * node, infinity_cap, 0)
        graph.add_edge(tree_base + node, tree_base + 2 * node + 1, infinity_cap, 0)
    for fine, demand in enumerate(pooled_counts):
        if demand:
            graph.add_edge(tree_base + size + fine, sink, demand, 0)

    def add_range(unit, lo, hi, cost):
        left = lo + size
        right = hi + 1 + size
        while left < right:
            if left & 1:
                graph.add_edge(unit, tree_base + left, infinity_cap, cost)
                left += 1
            if right & 1:
                right -= 1
                graph.add_edge(unit, tree_base + right, infinity_cap, cost)
            left >>= 1
            right >>= 1

    for k, (left, right, count, source_index) in enumerate(buckets):
        if count == 0:
            continue
        unit = unit0 + k
        graph.add_edge(source, unit, count, 0)
        if cohort_flag[source_index] and left <= prefix:
            left_end = min(right, prefix)
            add_range(unit, left, left_end, 1)
            if prefix + 1 <= right:
                add_range(unit, prefix + 1, right, 0)
        else:
            add_range(unit, left, right, 0)

    head, to, nxt, cap, cost = graph.head, graph.to, graph.nxt, graph.cap, graph.cost
    potential = [0] * node_count
    infinite_distance = 10 ** 30
    flow = 0
    min_cost = 0

    while flow < total:
        distance = [infinite_distance] * node_count
        distance[source] = 0
        heap = [(0, source)]
        while heap:
            dist_u, u = heapq.heappop(heap)
            if dist_u != distance[u]:
                continue
            arc = head[u]
            pot_u = potential[u]
            while arc != -1:
                if cap[arc] > 0:
                    v = to[arc]
                    reduced = cost[arc] + pot_u - potential[v]
                    new_dist = dist_u + reduced
                    if new_dist < distance[v]:
                        distance[v] = new_dist
                        heapq.heappush(heap, (new_dist, v))
                arc = nxt[arc]
        if distance[sink] == infinite_distance:
            break
        for v in range(node_count):
            if distance[v] < infinite_distance:
                potential[v] += distance[v]

        level = [-1] * node_count
        level[source] = 0
        queue = deque([source])
        while queue:
            u = queue.popleft()
            next_level = level[u] + 1
            pot_u = potential[u]
            arc = head[u]
            while arc != -1:
                if cap[arc] > 0 and cost[arc] + pot_u - potential[to[arc]] == 0:
                    v = to[arc]
                    if level[v] < 0:
                        level[v] = next_level
                        queue.append(v)
                arc = nxt[arc]
        if level[sink] < 0:
            break

        current = list(head)

        def dfs(u, pushed):
            nonlocal min_cost
            if u == sink:
                return pushed
            arc = current[u]
            pot_u = potential[u]
            while arc != -1:
                v = to[arc]
                if (cap[arc] > 0 and level[v] == level[u] + 1
                        and cost[arc] + pot_u - potential[v] == 0):
                    allowance = pushed if pushed < cap[arc] else cap[arc]
                    sent = dfs(v, allowance)
                    if sent:
                        cap[arc] -= sent
                        cap[arc ^ 1] += sent
                        min_cost += sent * cost[arc]
                        return sent
                arc = nxt[arc]
                current[u] = arc
            current[u] = -1
            return 0

        while flow < total:
            sent = dfs(source, total - flow)
            if not sent:
                break
            flow += sent

    if flow != total:
        raise RuntimeError('internal solver failed to route the full window total')
    return min_cost


def _anchor_map(buckets, source_count):
    """Map source index -> {segment endpoint r: cumulative count through it}."""
    anchors = [None] * source_count
    cumulative = [0] * source_count
    for _left, right, count, source_index in buckets:
        cumulative[source_index] += count
        if anchors[source_index] is None:
            anchors[source_index] = {}
        anchors[source_index][right] = cumulative[source_index]
    return anchors


def prefix_range(n_fine, pooled_counts, buckets, cohort_indices, prefix,
                 source_count, anchors=None):
    """Return ``(min G, max G)`` of the cohort's counts in fine columns
    ``0..prefix`` over every feasible allocation.  Both ends are attainable."""
    if anchors is None:
        anchors = _anchor_map(buckets, source_count)

    fixed = 0
    pinned = True
    for source_index in cohort_indices:
        anchor = anchors[source_index]
        value = anchor.get(prefix) if anchor is not None else None
        if value is None:
            pinned = False
            break
        fixed += value
    if pinned:
        return fixed, fixed

    cohort_flag = [False] * source_count
    for source_index in cohort_indices:
        cohort_flag[source_index] = True
    min_cohort = _min_prefix_cost(
        n_fine, pooled_counts, buckets, cohort_flag, prefix)

    complement_flag = [not flag for flag in cohort_flag]
    min_complement = _min_prefix_cost(
        n_fine, pooled_counts, buckets, complement_flag, prefix)
    pooled_prefix = sum(pooled_counts[:prefix + 1])
    max_cohort = pooled_prefix - min_complement
    return min_cohort, max_cohort


class Window:
    """Frozen reconciled evidence.  Safe to hold multiple windows per collector;
    every answer is derived from the evidence captured by ``reconcile``."""

    def __init__(self, collector, pooled, evidence, buckets):
        self._collector = collector
        self._pooled = pooled
        self._evidence = evidence
        self._by_name = {item.name: i for i, item in enumerate(evidence)}
        self._n_fine = len(pooled.bounds) + 1
        self._positions = {bound: i for i, bound in enumerate(pooled.bounds)}
        self._source_totals = tuple(sum(item.histogram.counts) for item in evidence)
        self._buckets = buckets
        self._anchors = _anchor_map(buckets, len(evidence))
        self._range_cache = {}

    @property
    def sources(self):
        return tuple(item.name for item in self._evidence)

    def _cohort(self, cohort):
        if isinstance(cohort, str):
            raise ValueError('cohort must be a tuple of source names, not a string')
        try:
            names = tuple(cohort)
        except TypeError as exc:
            raise ValueError('cohort must be a non-empty tuple of source names') from exc
        if not names or len(names) != len(set(names)):
            raise ValueError('cohort must be non-empty with distinct source names')
        indices = []
        for name in names:
            if not isinstance(name, str) or name not in self._by_name:
                raise ValueError(f'unknown or invalid cohort source: {name!r}')
            indices.append(self._by_name[name])
        return names, tuple(indices)

    def _range(self, names, indices, prefix):
        key = (tuple(sorted(names)), prefix)
        cached = self._range_cache.get(key)
        if cached is None:
            cached = prefix_range(
                self._n_fine, self._pooled.counts, self._buckets,
                indices, prefix, len(self._evidence), self._anchors,
            )
            self._range_cache[key] = cached
        return cached

    def gate(self, cohort, bound, allowance):
        """Return ``(least, greatest, decision)`` for cohort samples strictly
        greater than ``bound`` (a pooled boundary).  Does not touch active."""
        names, indices = self._cohort(cohort)
        if type(bound) is not int or bound not in self._positions:
            raise ValueError('bound must be one of the pooled finite boundaries')
        if type(allowance) is not int or not 0 <= allowance <= LIMIT:
            raise ValueError('allowance must be a non-boolean integer in [0, 2**63-1]')

        prefix = self._positions[bound]
        min_prefix, max_prefix = self._range(names, indices, prefix)
        cohort_total = sum(self._source_totals[i] for i in indices)
        least = cohort_total - max_prefix
        greatest = cohort_total - min_prefix

        if greatest <= allowance:
            decision = 'admit'
        elif least > allowance:
            decision = 'block'
        else:
            decision = 'hold'
        return least, greatest, decision

    def publish(self, cohort, bounds):
        """Publish the cohort histogram over 1..8 pooled boundaries when every
        output bucket is identical across all compatible allocations."""
        names, indices = self._cohort(cohort)
        if isinstance(bounds, str):
            raise ValueError('bounds must be a tuple of pooled boundaries')
        try:
            requested = tuple(bounds)
        except TypeError as exc:
            raise ValueError('bounds must be a tuple of 1..8 boundaries') from exc
        if not 1 <= len(requested) <= MAX_PUBLISH_BOUNDS:
            raise ValueError(f'bounds must contain 1..{MAX_PUBLISH_BOUNDS} boundaries')
        previous = None
        positions = []
        for bound in requested:
            if type(bound) is not int or bound < 0 or bound > LIMIT:
                raise ValueError('each bound must be a non-boolean int in [0, 2**63-1]')
            if bound not in self._positions:
                raise ValueError('every publish bound must be a pooled boundary')
            if previous is not None and bound <= previous:
                raise ValueError('publish bounds must be strictly increasing')
            previous = bound
            positions.append(self._positions[bound])

        ranges = [self._range(names, indices, prefix) for prefix in positions]
        for min_prefix, max_prefix in ranges:
            if min_prefix != max_prefix:
                raise Incompatible(
                    'requested output bucket counts are not determined by the evidence',
                    reason=REASON_AMBIGUOUS,
                )

        output_counts = []
        prior_prefix = 0
        for (fixed_prefix, _maximum), _position in zip(ranges, positions):
            output_counts.append(fixed_prefix - prior_prefix)
            prior_prefix = fixed_prefix
        cohort_total = sum(self._source_totals[i] for i in indices)
        output_counts.append(cohort_total - prior_prefix)

        result = Histogram(requested, tuple(output_counts))
        body = Collector._encode(result)
        with self._collector._db(write=True) as db:
            db.execute('INSERT OR REPLACE INTO published VALUES (1,?)', (body,))
        return result

