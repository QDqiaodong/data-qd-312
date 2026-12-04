"""Publish exact common-boundary histograms from independent sources."""
import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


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
    pass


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

    def active(self):
        with self._db() as db:
            row = db.execute('SELECT body FROM published').fetchone()
            return _load(row[0]) if row else None
