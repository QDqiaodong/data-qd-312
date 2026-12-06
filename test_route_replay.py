"""Tests for RouteReplay: assess delivered minutes and schedule standby legs."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from histograms import Collector, Histogram, Incompatible, Rollup, RouteReplay


MAIN = [(0, 2), (0, 8), (2, 10), (2, 10), (10, 10), (10, 10)]
SPARE = [(3, 3), (0, 7), (0, 2), (8, 10), (0, 10), (0, 10)]
BOUND = 10


def buckets(pair):
    """Turn an acceptance ``(bad, total)`` row into ``(at-or-below, above)``."""
    bad, total = pair
    return total - bad, bad


class ReplayFixture(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.dir = Path(self._temp.name)
        self._serial = 0

    def tearDown(self):
        self._temp.cleanup()

    def deliver(self, rows, *, limit=16, deliver=None):
        """Build a Rollup whose receiver holds ``deliver`` of ``rows``."""
        self._serial += 1
        tag = self._serial
        collector = Collector(self.dir / f'c{tag}.db')
        rollup = Rollup(collector, self.dir / f'r{tag}.db', ('s',), (BOUND,),
                       0, batch_limit=limit)
        count = len(rows) if deliver is None else deliver
        for minute in range(count):
            at_or_below, above = buckets(rows[minute])
            rollup.submit('s', minute, minute,
                          Histogram((BOUND,), (at_or_below, above)))
        rollup.seal('s', count - 1, count)
        rollup.pump(16)
        return rollup

    def replay(self, main_rows, spare_rows, **kwargs):
        main = self.deliver(main_rows)
        spare = self.deliver(spare_rows)
        return RouteReplay({'main': main, 'spare': spare}, BOUND, 2, 4, 400000,
                           **kwargs), main, spare


class AcceptanceScenarioOne(ReplayFixture):
    def test_assess_and_plan(self):
        replay, main, spare = self.replay(MAIN, SPARE)
        self.assertEqual(replay.assess(1)['spare'], (3, 10, 0, True))
        self.assertEqual(replay.assess(1)['main'], (0, 10, 0, True))
        self.assertEqual(replay.assess(2)['main'], (2, 18, 200000, True))
        self.assertEqual(replay.assess(3)['spare'], (8, 12, 800000, False))

        switches = {('main', 'spare'): 1, ('spare', 'main'): 1}
        dwell = {'main': 2, 'spare': 2}
        result = replay.plan(1, 5, 'main', dwell, switches)
        self.assertEqual(result,
                         (400001, 1, ((1, 3, 'main'), (4, 5, 'spare'))))

        # A switch to spare at minute 2 would save 200000 that minute but
        # cannot hold out the required two-minute dwell.
        early = replay.plan(1, 5, 'main', dwell,
                            {('main', 'spare'): 1})
        self.assertEqual(early,
                         (400001, 1, ((1, 3, 'main'), (4, 5, 'spare'))))

    def test_plan_requires_sufficient_prior_minutes(self):
        replay, _main, _spare = self.replay(MAIN, SPARE)
        with self.assertRaises(ValueError):
            replay.plan(0, 5, 'main', {'main': 1, 'spare': 1}, {})

    def test_read_pagination_survives_replay(self):
        replay, main, _spare = self.replay(MAIN, SPARE)
        before = main.read(-1, 16)
        replay.assess(5)
        self.assertEqual(main.read(-1, 16), before)
        self.assertEqual([m for m, _h in before], list(range(6)))


class ChangedSpareScenario(ReplayFixture):
    def test_ppm_zero_but_ineligible_yields_none(self):
        rows = list(SPARE)
        rows[3] = (10, 10)  # spare minute 3 gains ten bad samples
        replay, _main, _spare = self.replay(MAIN, rows)
        verdict = replay.assess(4)['spare']
        self.assertEqual(verdict[0], 10)          # ten bad in the window
        self.assertEqual(verdict[2], 0)            # minute 4 itself is clean
        self.assertFalse(verdict[3])               # but the window fails the gate
        switches = {('main', 'spare'): 1, ('spare', 'main'): 1}
        self.assertIsNone(replay.plan(1, 5, 'main',
                                      {'main': 2, 'spare': 2}, switches))


class LateDeliveryScenario(ReplayFixture):
    def test_missing_minutes_raise_not_delivered_first(self):
        main = self.deliver(MAIN, deliver=6)
        spare = self.deliver(SPARE, deliver=4)
        replay = RouteReplay({'main': main, 'spare': spare}, BOUND, 2, 4, 400000)
        switches = {('main', 'spare'): 1, ('spare', 'main'): 1}
        with self.assertRaises(Incompatible) as ctx:
            replay.plan(1, 5, 'main', {'main': 2, 'spare': 2}, switches)
        self.assertEqual(ctx.exception.reason, 'not_delivered')
        with self.assertRaises(Incompatible) as ctx:
            replay.assess(4)
        self.assertEqual(ctx.exception.reason, 'not_delivered')


class LargeScaleScenario(ReplayFixture):
    N = 128
    DWELL = 16
    SWAP = 64

    def rows(self):
        # Two routes swap a clean/soiled advantage exactly at SWAP; six more
        # routes are eligible most of the time but break eligibility in bursts.
        data = {}
        data['r0'] = [(0, 100) if m < self.SWAP else (100, 100)
                      for m in range(self.N)]
        data['r1'] = [(100, 100) if m < self.SWAP else (0, 100)
                      for m in range(self.N)]
        for i in range(2, 8):
            period = 40 + 5 * i
            gap = 6 + i
            data[f'r{i}'] = [(60, 100) if (m + 7 * i) % period < gap
                             else (30, 100) for m in range(self.N)]
        return data

    def build(self, name, rows):
        self._serial += 1
        collector = Collector(self.dir / f'L{self._serial}c.db')
        rollup = Rollup(collector, self.dir / f'L{self._serial}r.db',
                        ('s',), (BOUND,), 0, batch_limit=256)
        for start in range(0, self.N, 16):
            chunk = min(16, self.N - start)
            for minute in range(start, start + chunk):
                lo, hi = rows[minute]
                rollup.submit('s', minute, minute,
                              Histogram((BOUND,), (hi - lo, lo)))
            rollup.seal('s', start + chunk - 1, start + chunk)
            rollup.pump(16)
        return rollup

    def test_minimum_cost_switch_position_and_reads_unchanged(self):
        data = self.rows()
        names = [f'r{i}' for i in range(8)]
        routes = {name: self.build(name, data[name]) for name in names}
        replay = RouteReplay(routes, BOUND, 1, 10, 400000)

        def read_all(rollup):
            out, after = [], -1
            while True:
                batch = rollup.read(after, 16)
                if not batch:
                    return out
                out.extend(batch)
                after = batch[-1][0]

        before = {name: read_all(routes[name]) for name in names}
        switches = {(a, b): 1 for a in names for b in names if a != b}
        result = replay.plan(3, self.N - 1, 'r0',
                             {name: self.DWELL for name in names}, switches)
        self.assertEqual(result,
                         (1, 1, ((3, self.SWAP - 1, 'r0'),
                                 (self.SWAP, self.N - 1, 'r1'))))

        after = {name: read_all(routes[name]) for name in names}
        self.assertEqual(before, after)
        self.assertEqual(before['r0'], [(m, Histogram((BOUND,), (100, 0)
                                                      if m < self.SWAP else (0, 100)))
                                        for m in range(self.N)])


if __name__ == '__main__':
    unittest.main(verbosity=2)
