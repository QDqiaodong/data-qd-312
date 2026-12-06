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
import os
import sqlite3
import sys
import heapq
from array import array
from collections import deque
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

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


# ---------------------------------------------------------------------------
# Rollup: hand sealed minutes from a collector to a separate receiver database
# ---------------------------------------------------------------------------

MAX_ROLLUP_SOURCES = 16
MAX_ROLLUP_BOUNDS = 16
MAX_BATCH_LIMIT = 256
MAX_SEQ = 65535
SEAL_NEXT_LIMIT = 65536
MINUTE_SPAN = 4096

REASON_SERIES_CONFLICT = 'series_conflict'
REASON_ACCEPTED = 'accepted'
REASON_DUPLICATE = 'duplicate'
REASON_BATCH_CONFLICT = 'batch_conflict'
REASON_RETIRED = 'retired'
REASON_FULL = 'full'
REASON_BATCH_ORDER = 'batch_order'
REASON_SEAL_PENDING = 'seal_pending'
REASON_SEAL_CONFLICT = 'seal_conflict'


class Rollup:
    """Seal per-source minute batches and deliver their sums to a receiver DB.

    One immutable configuration (collector path, source set, agreed bounds,
    window start and per-source cache quota) identifies a series in both SQLite
    files.  ``submit`` caches batches; ``seal`` records declarations; ``pump``
    atomically appends a consecutive safe prefix to the receiver and only then
    reclaims the delivered batches; ``read`` sees the committed prefix.
    """

    def __init__(self, collector, receiver_path, sources, bounds, start, *,
                 batch_limit=256):
        if not isinstance(collector, Collector):
            raise ValueError('collector must be a Collector')
        try:
            receiver_text = os.fspath(receiver_path)
        except TypeError:
            raise ValueError('receiver_path must be a filesystem path')
        if not isinstance(receiver_text, str):
            raise ValueError('receiver_path must be a text path')
        self._collector = collector
        self._collector_path = os.path.realpath(os.fspath(collector.path))
        self._receiver_path = os.path.realpath(receiver_text)
        if self._receiver_path == self._collector_path:
            raise ValueError('receiver_path must be a different SQLite file')

        if isinstance(sources, (str, bytes)):
            raise ValueError('sources must be an iterable of 1..16 distinct names')
        try:
            names = tuple(sources)
        except TypeError:
            raise ValueError('sources must be an iterable of 1..16 distinct names')
        if not 1 <= len(names) <= MAX_ROLLUP_SOURCES:
            raise ValueError(f'sources must contain 1..{MAX_ROLLUP_SOURCES} names')
        seen = set()
        for name in names:
            if not isinstance(name, str) or not 1 <= len(name) <= 128:
                raise ValueError('source names must be strings of length 1..128')
            if name in seen:
                raise ValueError('source names must be distinct (case-sensitive)')
            seen.add(name)
        self._sources = names

        if isinstance(bounds, (str, bytes)):
            raise ValueError('bounds must be a tuple of 1..16 Histogram boundaries')
        try:
            bound_tuple = tuple(bounds)
        except TypeError:
            raise ValueError('bounds must be a tuple of 1..16 Histogram boundaries')
        if not 1 <= len(bound_tuple) <= MAX_ROLLUP_BOUNDS:
            raise ValueError(f'bounds must contain 1..{MAX_ROLLUP_BOUNDS} boundaries')
        Histogram(bound_tuple, (0,) * (len(bound_tuple) + 1))
        self._bounds = bound_tuple

        if type(start) is not int or not 0 <= start <= 2 ** 63 - MINUTE_SPAN:
            raise ValueError('start must be a non-boolean int in [0, 2**63-4096]')
        self._start = start
        self._end = start + MINUTE_SPAN - 1

        if type(batch_limit) is not int or not 1 <= batch_limit <= MAX_BATCH_LIMIT:
            raise ValueError(f'batch_limit must be a non-boolean int in [1, {MAX_BATCH_LIMIT}]')
        self._batch_limit = batch_limit

        self._config_body = json.dumps({
            'collector': self._collector_path,
            'receiver': self._receiver_path,
            'sources': sorted(names),
            'bounds': list(bound_tuple),
            'start': start,
            'batch_limit': batch_limit,
        }, separators=(',', ':'), sort_keys=True)

        self._initialise()

    # -- SQLite plumbing -----------------------------------------------------

    @staticmethod
    @contextmanager
    def _connect(path, write):
        conn = sqlite3.connect(path, timeout=10, isolation_level=None)
        try:
            conn.execute('PRAGMA busy_timeout=10000')
            conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            try:
                yield conn
            except BaseException:
                try:
                    conn.execute('ROLLBACK')
                except sqlite3.Error:
                    pass
                raise
            else:
                try:
                    conn.execute('COMMIT')
                except BaseException:
                    try:
                        conn.execute('ROLLBACK')
                    except sqlite3.Error:
                        pass
                    raise
        finally:
            conn.close()

    def _collector_db(self, write=False):
        return self._connect(self._collector_path, write)

    def _receiver_db(self, write=False):
        return self._connect(self._receiver_path, write)

    def _initialise(self):
        # Validate both series configs before mutating source state, so a
        # conflicting reopen leaves every existing series untouched.
        with self._collector_db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS rollup_config '
                       '(id INTEGER PRIMARY KEY CHECK(id=1), config TEXT NOT NULL)')
            row = db.execute('SELECT config FROM rollup_config WHERE id=1').fetchone()
            if row is not None and row[0] != self._config_body:
                raise Incompatible('receiver/collector series configuration differs',
                                   reason=REASON_SERIES_CONFLICT)
            self._collector_config_needed = row is None

        with self._receiver_db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS rollup_config '
                       '(id INTEGER PRIMARY KEY CHECK(id=1), config TEXT NOT NULL)')
            row = db.execute('SELECT config FROM rollup_config WHERE id=1').fetchone()
            if row is not None and row[0] != self._config_body:
                raise Incompatible('receiver series configuration differs',
                                   reason=REASON_SERIES_CONFLICT)

        with self._collector_db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS rollup_sources ('
                       'source TEXT PRIMARY KEY, base INTEGER NOT NULL, '
                       'seal_through INTEGER NOT NULL, seal_next INTEGER NOT NULL, '
                       'safe_through INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS rollup_batches ('
                       'source TEXT NOT NULL, seq INTEGER NOT NULL, '
                       'minute INTEGER NOT NULL, body TEXT NOT NULL, '
                       'retired INTEGER NOT NULL DEFAULT 0, '
                       'PRIMARY KEY(source, seq))')
            for name in self._sources:
                db.execute('INSERT OR IGNORE INTO rollup_sources '
                           'VALUES (?,?,?,?,?)',
                           (name, 0, self._start - 1, 0, self._start - 1))
            if self._collector_config_needed:
                config_row = db.execute(
                    'SELECT config FROM rollup_config WHERE id=1').fetchone()
                if config_row is None:
                    db.execute('INSERT INTO rollup_config VALUES (1,?)',
                               (self._config_body,))
                elif config_row[0] != self._config_body:
                    raise Incompatible('collector series configuration differs',
                                       reason=REASON_SERIES_CONFLICT)

        with self._receiver_db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS rollup_out '
                       '(minute INTEGER PRIMARY KEY, body TEXT NOT NULL)')
            config_row = db.execute(
                'SELECT config FROM rollup_config WHERE id=1').fetchone()
            if config_row is None:
                db.execute('INSERT INTO rollup_config VALUES (1,?)',
                           (self._config_body,))
            elif config_row[0] != self._config_body:
                raise Incompatible('receiver series configuration differs',
                                   reason=REASON_SERIES_CONFLICT)
        self._collector_config_needed = False

    # -- small helpers -------------------------------------------------------

    def _validate_source(self, source):
        if not isinstance(source, str) or source not in self._sources:
            raise ValueError('source must be one of the configured source names')

    @staticmethod
    def _require_int(value, low, high, label):
        if type(value) is not int or not low <= value <= high:
            raise ValueError(f'{label} must be a non-boolean int in [{low}, {high}]')

    def _source_state(self, db, source):
        row = db.execute(
            'SELECT base, seal_through, seal_next, safe_through '
            'FROM rollup_sources WHERE source=?', (source,)).fetchone()
        if row is None:
            raise Incompatible('source state is missing', reason=REASON_SERIES_CONFLICT)
        return row

    def _present_count(self, db, source, upto):
        if upto <= 0:
            return 0
        return db.execute(
            'SELECT COUNT(*) FROM rollup_batches WHERE source=? AND seq<?',
            (source, upto)).fetchone()[0]

    # -- submit --------------------------------------------------------------

    def submit(self, source, seq, minute, histogram):
        self._validate_source(source)
        self._require_int(seq, 0, MAX_SEQ, 'seq')
        self._require_int(minute, self._start, self._end, 'minute')
        if not isinstance(histogram, Histogram):
            raise ValueError('histogram must be a Histogram')
        if histogram.bounds != self._bounds:
            raise ValueError('batch histogram must use the agreed boundaries')
        if sum(histogram.counts) > LIMIT:
            raise ValueError('batch histogram total exceeds 2**63-1')
        body = Collector._encode(histogram)

        with self._collector_db(write=True) as db:
            row = db.execute(
                'SELECT minute, body, retired FROM rollup_batches '
                'WHERE source=? AND seq=?', (source, seq)).fetchone()
            if row is not None:
                if row[2]:
                    raise Incompatible('sequence is already retired',
                                       reason=REASON_RETIRED)
                if row[0] == minute and row[1] == body:
                    return REASON_DUPLICATE
                raise Incompatible('sequence is already used by another batch',
                                   reason=REASON_BATCH_CONFLICT)

            base, seal_through, seal_next, safe_through = self._source_state(db, source)
            if not base <= seq < base + self._batch_limit:
                raise Incompatible('source batch quota is exhausted',
                                   reason=REASON_FULL)

            if seq < seal_next:
                if minute > seal_through:
                    raise Incompatible('batch is later than its sealed seq range',
                                       reason=REASON_SEAL_CONFLICT)
            elif minute <= seal_through:
                raise Incompatible('batch is earlier than its sealed seq range',
                                   reason=REASON_SEAL_CONFLICT)

            lower = db.execute(
                'SELECT minute FROM rollup_batches WHERE source=? AND seq<? '
                'ORDER BY seq DESC LIMIT 1', (source, seq)).fetchone()
            if lower is not None and lower[0] > minute:
                raise Incompatible('minute decreases with sequence order',
                                   reason=REASON_BATCH_ORDER)
            upper = db.execute(
                'SELECT minute FROM rollup_batches WHERE source=? AND seq>? '
                'ORDER BY seq ASC LIMIT 1', (source, seq)).fetchone()
            if upper is not None and upper[0] < minute:
                raise Incompatible('minute increases with sequence order',
                                   reason=REASON_BATCH_ORDER)

            db.execute('INSERT INTO rollup_batches (source, seq, minute, body, retired) '
                       'VALUES (?,?,?,?,0)', (source, seq, minute, body))

            if seal_next > 0 and safe_through < seal_through:
                if self._present_count(db, source, seal_next) == seal_next:
                    db.execute('UPDATE rollup_sources SET safe_through=? WHERE source=?',
                               (seal_through, source))
            return REASON_ACCEPTED

    # -- seal ----------------------------------------------------------------

    def seal(self, source, through, next_seq):
        self._validate_source(source)
        self._require_int(through, self._start - 1, self._end, 'through')
        self._require_int(next_seq, 0, SEAL_NEXT_LIMIT, 'next_seq')

        with self._collector_db(write=True) as db:
            base, seal_through, seal_next, safe_through = self._source_state(db, source)

            if through == seal_through and next_seq == seal_next:
                return False

            if next_seq > base + self._batch_limit:
                raise Incompatible('seal exceeds the source batch quota',
                                   reason=REASON_FULL)

            if self._present_count(db, source, seal_next) != seal_next:
                raise Incompatible('previous seal still misses batches',
                                   reason=REASON_SEAL_PENDING)

            if through <= seal_through or next_seq < seal_next:
                raise Incompatible('seal does not move forward',
                                   reason=REASON_SEAL_CONFLICT)

            contradiction = db.execute(
                'SELECT 1 FROM rollup_batches WHERE source=? AND '
                '((seq < ? AND minute > ?) OR (seq >= ? AND minute <= ?)) LIMIT 1',
                (source, next_seq, through, next_seq, through)).fetchone()
            if contradiction is not None:
                raise Incompatible('seal contradicts collected batches',
                                   reason=REASON_SEAL_CONFLICT)

            db.execute('UPDATE rollup_sources SET seal_through=?, seal_next=? '
                       'WHERE source=?', (through, next_seq, source))
            if self._present_count(db, source, next_seq) == next_seq:
                if safe_through < through:
                    db.execute('UPDATE rollup_sources SET safe_through=? WHERE source=?',
                               (through, source))
            return True

    # -- delivery ------------------------------------------------------------

    def _select(self, first, limit):
        """Return up to ``limit`` consecutive deliverable minute histograms."""
        if first > self._end:
            return ()
        with self._collector_db() as db:
            safe = None
            for name in self._sources:
                row = db.execute(
                    'SELECT safe_through FROM rollup_sources WHERE source=?',
                    (name,)).fetchone()
                if row is None:
                    return ()
                bound = row[0]
                safe = bound if safe is None else min(safe, bound)
            if safe is None or safe < first:
                return ()
            last = min(self._end, first + limit - 1, safe)
            if last < first:
                return ()
            rows = db.execute(
                'SELECT minute, body FROM rollup_batches '
                'WHERE minute>=? AND minute<=? ORDER BY minute',
                (first, last)).fetchall()

        buckets = {}
        for minute, body in rows:
            counts = buckets.get(minute)
            if counts is None:
                counts = buckets[minute] = [0] * (len(self._bounds) + 1)
            histogram = _load(body)
            if histogram.bounds != self._bounds:
                raise Incompatible('stored batch uses unexpected boundaries',
                                   reason=REASON_SERIES_CONFLICT)
            for index, count in enumerate(histogram.counts):
                counts[index] += count
        result = []
        for minute in range(first, last + 1):
            counts = buckets.get(minute, [0] * (len(self._bounds) + 1))
            result.append((minute, Histogram(self._bounds, tuple(counts))))
        return tuple(result)

    def _retire_through(self, upto):
        """Reclaim cached batches whose minutes the receiver already holds."""
        if upto < self._start:
            return
        with self._collector_db(write=True) as db:
            changed = db.execute(
                'SELECT COUNT(*) FROM rollup_batches WHERE retired=0 AND minute<=?',
                (upto,)).fetchone()[0]
            if not changed:
                return
            db.execute('UPDATE rollup_batches SET retired=1 '
                       'WHERE retired=0 AND minute<=?', (upto,))
            for name in self._sources:
                base, _through, _next, _safe = self._source_state(db, name)
                while True:
                    row = db.execute(
                        'SELECT retired FROM rollup_batches WHERE source=? AND seq=?',
                        (name, base)).fetchone()
                    if row is None or not row[0]:
                        break
                    base += 1
                db.execute('UPDATE rollup_sources SET base=? WHERE source=?',
                           (base, name))

    def _receiver_high_water(self):
        with self._receiver_db() as db:
            return db.execute('SELECT MAX(minute) FROM rollup_out').fetchone()[0]

    def _receiver_write(self, limit):
        """Atomically append one consecutive safe run; return it as a tuple."""
        with self._receiver_db(write=True) as db:
            high = db.execute('SELECT MAX(minute) FROM rollup_out').fetchone()[0]
            first = self._start if high is None else high + 1
            selected = self._select(first, limit)
            if not selected:
                return ()
            for minute, histogram in selected:
                body = Collector._encode(histogram)
                db.execute('INSERT INTO rollup_out (minute, body) VALUES (?,?)',
                           (minute, body))
            return selected

    def pump(self, limit, *, checkpoint=None):
        self._require_int(limit, 1, 16, 'limit')
        if checkpoint is not None and not callable(checkpoint):
            raise ValueError('checkpoint must be a callable receiving an event name')

        high = self._receiver_high_water()
        if high is not None:
            self._retire_through(high)
        first = self._start if high is None else high + 1
        prepared = self._select(first, limit)
        if not prepared:
            return ()
        if checkpoint is not None:
            checkpoint('prepared')

        written = self._receiver_write(limit)
        if not written:
            return ()
        self._retire_through(written[-1][0])
        if checkpoint is not None:
            checkpoint('committed')
        return written

    def read(self, after, limit):
        self._require_int(limit, 1, 16, 'limit')
        if type(after) is not int:
            raise ValueError('after must be a non-boolean integer minute')
        if after != self._start - 1 and not self._start <= after <= self._end:
            raise ValueError('after must be start-1 or a minute of this window')
        with self._receiver_db() as db:
            rows = db.execute(
                'SELECT minute, body FROM rollup_out WHERE minute>? '
                'ORDER BY minute LIMIT ?', (after, limit)).fetchall()
        return tuple((minute, _load(body)) for minute, body in rows)




# ---------------------------------------------------------------------------
# RouteReplay: assess delivered minute evidence and schedule a standby plan
# ---------------------------------------------------------------------------

REASON_NOT_DELIVERED = 'not_delivered'

MAX_REPLAY_ROUTES = 8
MAX_REPLAY_WIDTH = 64
MAX_DWELL = 256
MAX_SWITCH_COST = 1_000_000
MAX_PPM = 1_000_000


class RouteReplay:
    """Replay already-delivered receiver minutes for 2..8 routes.

    Every route is an independent :class:`Rollup`; the receiver database of
    each route is read (never written, never asked for new data) to recover the
    per-minute histograms.  ``bound`` must be a finite boundary common to every
    route, so the samples strictly above it are exactly the receiver buckets
    after it.  ``assess`` answers one minute; ``plan`` schedules the cheapest
    eligible route for every minute of ``first..last``.  Both entry points read
    the receiver at call time and never write to it.
    """

    def __init__(self, routes, bound, width, min_samples, max_ppm):
        if not isinstance(routes, dict):
            raise ValueError('routes must be a {route: Rollup} mapping')
        if not 2 <= len(routes) <= MAX_REPLAY_ROUTES:
            raise ValueError(f'routes must contain 2..{MAX_REPLAY_ROUTES} lines')
        names = []
        rollups = []
        for name, rollup in routes.items():
            if not isinstance(name, str) or not 1 <= len(name) <= 128:
                raise ValueError('route names must be strings of length 1..128')
            if not isinstance(rollup, Rollup):
                raise ValueError('each route must map to a Rollup')
            names.append(name)
            rollups.append(rollup)
        self._names = tuple(names)
        self._rollups = tuple(rollups)
        self._index = {name: i for i, name in enumerate(names)}

        if type(bound) is not int or bound < 0:
            raise ValueError('bound must be a non-boolean nonnegative integer')
        positions = []
        for rollup in self._rollups:
            if bound not in rollup._bounds:
                raise ValueError("bound must be one of every route's finite boundaries")
            positions.append(rollup._bounds.index(bound))
        self._bound = bound
        self._positions = tuple(positions)

        if type(width) is not int or not 1 <= width <= MAX_REPLAY_WIDTH:
            raise ValueError(f'width must be a non-boolean int in [1, {MAX_REPLAY_WIDTH}]')
        if type(min_samples) is not int or not 1 <= min_samples <= LIMIT:
            raise ValueError(f'min_samples must be a non-boolean int in [1, 2**63-1]')
        if type(max_ppm) is not int or not 0 <= max_ppm <= MAX_PPM:
            raise ValueError(f'max_ppm must be a non-boolean int in [0, {MAX_PPM}]')
        self._width = width
        self._min_samples = min_samples
        self._max_ppm = max_ppm

        start = self._rollups[0]._start
        end = self._rollups[0]._end
        for rollup in self._rollups:
            if rollup._start != start or rollup._end != end:
                raise ValueError('every route must share the same monitoring period')
        self._start = start
        self._end = end

    # -- read-only receiver access ------------------------------------------

    @staticmethod
    def _fetch(rollup, first, last):
        uri = Path(rollup._receiver_path).as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True, timeout=10)) as db:
            db.execute('PRAGMA busy_timeout=10000')
            return db.execute(
                'SELECT minute, body FROM rollup_out '
                'WHERE minute>=? AND minute<=? ORDER BY minute',
                (first, last),).fetchall()

    def _read_minutes(self, first, last):
        """Return, per route, ``(bad, total)`` prefix series over ``first..last``.

        Each series is padded with a leading zero so index ``m - first + 1``
        is the cumulative count through minute ``m``.  A missing minute raises
        ``not_delivered`` before the series is returned.
        """
        per_route = []
        for rollup, position in zip(self._rollups, self._positions):
            bounds = rollup._bounds
            # Padded with a leading zero: index ``m - first + 1`` is the
            # cumulative sum through minute ``m``.
            bad_series = [0] * (last - first + 2)
            total_series = [0] * (last - first + 2)
            rows = self._fetch(rollup, first, last)
            by_minute = {}
            for minute, body in rows:
                histogram = _load(body)
                if histogram.bounds != bounds:
                    raise Incompatible('receiver series uses unexpected boundaries',
                                       reason=REASON_SERIES_CONFLICT)
                by_minute[minute] = (sum(histogram.counts[position + 1:]),
                                     sum(histogram.counts))
            for m in range(first, last + 1):
                if m not in by_minute:
                    raise Incompatible('a required minute was not delivered',
                                       reason=REASON_NOT_DELIVERED)
            bad_run = 0
            total_run = 0
            for index, m in enumerate(range(first, last + 1), start=1):
                bad, total = by_minute[m]
                bad_run += bad
                total_run += total
                bad_series[index] = bad_run
                total_series[index] = total_run
            per_route.append((bad_series, total_series))
        return per_route

    # -- assessment ----------------------------------------------------------

    def assess(self, minute):
        """Return ``{route: (bad, total, ppm, eligible)}`` for ``minute``."""
        if type(minute) is not int:
            raise ValueError('minute must be a non-boolean integer')
        first = minute - self._width + 1
        if not self._start <= minute <= self._end or first < self._start:
            raise ValueError('minute must lie in the period with enough prior minutes')

        per_route = self._read_minutes(first, minute)

        result = {}
        span = minute - first + 1  # cumulative index of the queried minute
        for name, (bad_series, total_series) in zip(self._names, per_route):
            bad = bad_series[span]
            total = total_series[span]
            current_bad = bad_series[span] - bad_series[span - 1]
            current_total = total_series[span] - total_series[span - 1]
            ppm = 0 if current_total == 0 else (
                current_bad * MAX_PPM + current_total - 1) // current_total
            eligible = (total >= self._min_samples
                        and bad * MAX_PPM <= total * self._max_ppm)
            result[name] = (bad, total, ppm, eligible)
        return result

    # -- planning ------------------------------------------------------------

    def plan(self, first, last, initial, dwell, switches):
        """Cheapest eligible route for every minute of ``first..last``.

        Returns ``(cost, changes, legs)``; ``cost`` counts the summed per-minute
        ppm plus switch costs, ``changes`` the number of route switches, and
        ``legs`` a tuple of inclusive ``(start, end, route)`` segments.  A route
        is only usable when its :meth:`assess` window is complete and eligible.
        """
        if type(first) is not int or type(last) is not int:
            raise ValueError('first and last must be non-boolean integers')
        if not self._start <= first <= last <= self._end:
            raise ValueError('first..last must be an increasing range in the period')
        if first - self._width + 1 < self._start:
            raise ValueError('first must have enough prior minutes in the period')
        if not isinstance(initial, str) or initial not in self._index:
            raise ValueError('initial must name one of the routes')
        if not isinstance(dwell, dict):
            raise ValueError('dwell must be a {route: minutes} mapping')
        if set(dwell) != set(self._names):
            raise ValueError('dwell must cover exactly the route names')
        dwell_steps = []
        for name in self._names:
            value = dwell[name]
            if type(value) is not int or not 1 <= value <= MAX_DWELL:
                raise ValueError(f'dwell must be a non-boolean int in [1, {MAX_DWELL}]')
            dwell_steps.append(value)
        if not isinstance(switches, dict):
            raise ValueError('switches must be a {(from, to): cost} mapping')
        edge_cost = [[None] * len(self._names) for _ in self._names]
        for key, value in switches.items():
            if not isinstance(key, tuple) or len(key) != 2:
                raise ValueError('switch keys must be (from_route, to_route) pairs')
            source, target = key
            if source not in self._index or target not in self._index:
                raise ValueError('switch endpoints must name configured routes')
            if source == target:
                raise ValueError('switch endpoints must differ')
            if type(value) is not int or not 0 <= value <= MAX_SWITCH_COST:
                raise ValueError(f'switch costs must be non-boolean ints in '
                                 f'[0, {MAX_SWITCH_COST}]')
            edge_cost[self._index[source]][self._index[target]] = value

        # Every required minute must be delivered for every route before the
        # planner may commit to any assignment.
        required_first = first - self._width + 1
        per_route = self._read_minutes(required_first, last)

        n_minutes = last - first + 1
        n_routes = len(self._names)
        # ``minute_cost[k][r]`` is the per-minute ppm or ``None`` if ineligible.
        minute_cost = [[None] * n_routes for _ in range(n_minutes)]
        for route_index, (bad_series, total_series) in enumerate(per_route):
            offset_first = first - required_first + 1
            for k in range(n_minutes):
                end = k + offset_first
                bad = bad_series[end] - bad_series[end - self._width]
                total = total_series[end] - total_series[end - self._width]
                if (total >= self._min_samples
                        and bad * MAX_PPM <= total * self._max_ppm):
                    current_total = total_series[end] - total_series[end - 1]
                    current_bad = bad_series[end] - bad_series[end - 1]
                    if current_total:
                        minute_cost[k][route_index] = (
                            (current_bad * MAX_PPM + current_total - 1)
                            // current_total)
                    else:
                        minute_cost[k][route_index] = 0

        initial_index = self._index[initial]
        returned = _interval_plan(
            minute_cost, dwell_steps, edge_cost, initial_index)
        if returned is None:
            return None
        cost, changes, legs = returned
        absolute = tuple((start + first, end + first, self._names[route])
                         for start, end, route in legs)
        return cost, changes, absolute


def _interval_plan(minute_cost, dwell_steps, edge_cost, initial_index):
    """Exact min-(cost, switches) cover of every minute by eligible legs.

    ``minute_cost[k][r]`` is the per-minute ppm of route ``r`` at minute ``k``
    (relative to the planning range) or ``None`` when that route is ineligible.
    A leg is a maximal contiguous run of one route; a switch sits on the
    boundary between two adjacent legs.  Every leg entered through a switch
    must serve at least that route's dwell, including the leg still running at
    the final minute.  The leg before minute 0 is ``initial_index`` and counts
    as already held, so the first minute may hand over freely.

    State ``(route, run)`` describes an active leg: ``run == 0`` means its dwell
    is satisfied and a switch may leave it; ``run >= 1`` counts minutes served
    while the dwell is still outstanding.

    Returns ``None`` when no legal cover exists, else ``(cost, switches, legs)``
    with inclusive ``(start, end, route_index)`` triples relative to the range.
    """
    n_minutes = len(minute_cost)
    n_routes = len(edge_cost)
    if n_minutes == 0:
        return 0, 0, ()

    # ``current`` maps (route, run) -> (cost, switches, leg_start, past_leg);
    # ``leg_start`` is None only for the virtual leg before minute 0, whose
    # ``past_leg`` chain is empty.  ``past_leg`` is (start, route, previous).
    initial = {(initial_index, 0): (0, 0, None, None)}
    switch_costs = [
        [edge_cost[route][target] if target != route else None
         for target in range(n_routes)]
        for route in range(n_routes)
    ]

    for minute, costs in enumerate(minute_cost):
        following = {}
        for (route, run), (cost, switches, start, past) in initial.items():
            value = costs[route]
            if value is not None:
                if run:
                    stepped = run + 1
                    next_run = 0 if stepped >= dwell_steps[route] else stepped
                else:
                    next_run = 0
                key = (route, next_run)
                held = following.get(key)
                if held is None or (cost + value, switches) < (held[0], held[1]):
                    following[key] = (cost + value, switches,
                                      minute if start is None else start, past)
            if run:
                continue  # dwelling: no hand-over yet
            # Dwell satisfied (or virtual initial): switch out of ``route``.
            outgoing = switch_costs[route]
            for target in range(n_routes):
                edge = outgoing[target]
                if edge is None:
                    continue
                value = costs[target]
                if value is None:
                    continue
                target_run = 0 if dwell_steps[target] <= 1 else 1
                key = (target, target_run)
                entry = cost + value + edge
                past_leg = None if start is None else (start, route, past)
                held = following.get(key)
                if held is None or (entry, switches + 1) < (held[0], held[1]):
                    following[key] = (entry, switches + 1, minute, past_leg)
        initial = following

    winner = None
    for (route, run), value in initial.items():
        if run:
            continue
        if winner is None or (value[0], value[1]) < (winner[1][0], winner[1][1]):
            winner = (route, value)
    if winner is None:
        return None

    route, (cost, switches, start, past) = winner
    if start is None:
        # The whole range stays on the initial route, whose leg began before
        # minute 0; clip it to the range.
        start = 0
    legs = [(start, n_minutes - 1, route)]
    while past is not None:
        past_start, past_route, link = past
        legs.append((past_start, start - 1, past_route))
        start = past_start
        past = link
    legs.sort()
    return cost, switches, tuple(legs)
