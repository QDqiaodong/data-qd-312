"""Tests for Collector.reconcile / Window gate / Window.publish."""
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from histograms import Collector, Histogram, Incompatible


POOLED = Histogram((10, 20, 30), (3, 4, 2, 1))
EAST_G1 = Histogram((20,), (4, 1))
WEST_G1 = Histogram((20, 30), (3, 1, 1))
WEST_G2 = Histogram((10, 20, 30), (2, 1, 1, 1))


class ReconcileScenarioTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.path = Path(self._temp.name) / 'buckets.db'
        self.collector = Collector(self.path)
        self.collector.ingest('east', 1, EAST_G1)
        self.collector.ingest('west', 1, WEST_G1)

    def tearDown(self):
        self._temp.cleanup()

    def test_scenario1_gate_publish_generation_upgrade_and_persistence(self):
        c = self.collector
        seeded = c.publish(('east', 'west'), (20,))
        self.assertEqual(seeded, Histogram((20,), (7, 3)))

        w1 = c.reconcile({'east': 1, 'west': 1}, POOLED)
        self.assertEqual(w1.sources, ('east', 'west'))

        self.assertEqual(w1.gate(('east',), 10, 4), (2, 5, 'hold'))
        self.assertEqual(w1.gate(('east',), 10, 5), (2, 5, 'admit'))

        with self.assertRaises(Incompatible) as ctx:
            w1.publish(('east',), (10, 20, 30))
        self.assertEqual(ctx.exception.reason, 'ambiguous')
        # failed publication keeps the previous active result
        self.assertEqual(c.active(), Histogram((20,), (7, 3)))

        published = w1.publish(('east',), (30,))
        self.assertEqual(published, Histogram((30,), (5, 0)))
        self.assertEqual(c.active(), Histogram((30,), (5, 0)))

        c.ingest('west', 2, WEST_G2)
        w2 = c.reconcile({'east': 1, 'west': 2}, POOLED)
        self.assertEqual(w2.publish(('east',), (10, 20, 30)),
                         Histogram((10, 20, 30), (1, 3, 1, 0)))
        self.assertEqual(w2.gate(('east',), 10, 4), (4, 4, 'admit'))
        self.assertEqual(w2.gate(('east',), 10, 3), (4, 4, 'block'))

        # old window keeps answering from its frozen evidence
        self.assertEqual(w1.gate(('east',), 10, 4), (2, 5, 'hold'))
        # gate never writes active
        self.assertEqual(c.active(), Histogram((10, 20, 30), (1, 3, 1, 0)))

        # reopen: last successful commit is w2's publication
        self.assertEqual(Collector(self.path).active(),
                         Histogram((10, 20, 30), (1, 3, 1, 0)))

        with self.assertRaises(Incompatible) as ctx:
            c.reconcile({'east': 1, 'west': 1}, POOLED)
        self.assertEqual(ctx.exception.reason, 'source_generation')

        with self.assertRaises(Incompatible) as ctx:
            c.reconcile({'east': 1, 'north': 1}, POOLED)
        self.assertEqual(ctx.exception.reason, 'source_generation')

    def test_scenario2_contention_is_inconsistent_pool_and_active_survives(self):
        c = self.collector
        c.ingest('east', 2, Histogram((20,), (2, 3)))
        c.ingest('west', 2, Histogram((10, 30), (0, 5, 0)))
        active = c.publish(('east',), (20,))
        with self.assertRaises(Incompatible) as ctx:
            c.reconcile({'east': 2, 'west': 2}, POOLED)
        self.assertEqual(ctx.exception.reason, 'inconsistent_pool')
        self.assertEqual(c.active(), active)

    def test_reconcile_does_not_change_active(self):
        c = self.collector
        active = c.publish(('east',), (20,))
        c.reconcile({'east': 1, 'west': 1}, POOLED)
        self.assertEqual(c.active(), active)


class ReconcileErrorOrderTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.path = Path(self._temp.name) / 'b.db'
        self.c = Collector(self.path)
        self.c.ingest('east', 1, Histogram((20,), (4, 1)))
        self.c.ingest('west', 1, Histogram((20, 30), (3, 1, 1)))

    def tearDown(self):
        self._temp.cleanup()

    def test_missing_and_stale_generation_reason(self):
        with self.assertRaises(Incompatible) as ctx:
            self.c.reconcile({'east': 1, 'west': 2}, POOLED)
        self.assertEqual(ctx.exception.reason, 'source_generation')
        with self.assertRaises(Incompatible) as ctx:
            self.c.reconcile({'east': 1, 'ghost': 1}, POOLED)
        self.assertEqual(ctx.exception.reason, 'source_generation')

    def test_boundary_reason(self):
        # west replacement reports a boundary outside the pooled set
        self.c.ingest('west', 2, Histogram((25, 30), (3, 1, 1)))
        with self.assertRaises(Incompatible) as ctx:
            self.c.reconcile({'east': 1, 'west': 2}, POOLED)
        self.assertEqual(ctx.exception.reason, 'source_boundaries')

    def test_generation_checked_before_boundaries(self):
        self.c.ingest('west', 2, Histogram((25, 30), (9, 9, 9)))
        with self.assertRaises(Incompatible) as ctx:
            self.c.reconcile({'east': 1, 'west': 1}, POOLED)
        self.assertEqual(ctx.exception.reason, 'source_generation')

    def test_legacy_publish_incompatible_has_no_reason(self):
        with self.assertRaises(Incompatible) as ctx:
            self.c.publish(('ghost',), (10,))
        self.assertIsNone(ctx.exception.reason)


class ParameterValidationTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.c = Collector(Path(self._temp.name) / 'b.db')
        self.c.ingest('a', 0, Histogram((10,), (1, 1)))
        self.window = self.c.reconcile({'a': 0}, Histogram((10,), (1, 1)))

    def tearDown(self):
        self._temp.cleanup()

    def test_reconcile_shape(self):
        good_pooled = Histogram((10,), (1, 1))
        for bad_generations in (None, [], 'x', {}, {'a': True}, {'a': -1},
                                {'a': 2 ** 63}, {'a': 1.0}, {'': 0},
                                {'x' * 129: 0}, {1: 0}):
            with self.assertRaises(ValueError):
                self.c.reconcile(bad_generations, good_pooled)
        with self.assertRaises(ValueError):
            self.c.reconcile({'a': 0}, (10,))

    def test_cohort_validation(self):
        for bad in ((), ('a', 'a'), ('b',), ('a', 'b'), 'a', (1,), (None,)):
            with self.assertRaises(ValueError):
                self.window.gate(bad, 10, 0)
            with self.assertRaises(ValueError):
                self.window.publish(bad, (10,))

    def test_gate_parameter_validation(self):
        for bound in (20, 10.0, True, '10', None):
            with self.assertRaises(ValueError):
                self.window.gate(('a',), bound, 0)
        for allowance in (-1, 2 ** 63, 1.0, True, False, '4', None):
            with self.assertRaises(ValueError):
                self.window.gate(('a',), 10, allowance)

    def test_publish_bounds_validation(self):
        for bounds in ((), (10, 20, 30, 40, 50, 60, 70, 80, 90),
                       (20, 10), (10, 10), (10, True), (10.0,), (5,), (2 ** 63,)):
            with self.assertRaises(ValueError):
                self.window.publish(('a',), bounds)

    def test_too_many_sources_and_bounds(self):
        names = {f's{i:03d}': 0 for i in range(257)}
        with self.assertRaises(ValueError):
            self.c.reconcile(names, Histogram((10,), tuple([0, 0])))
        big_bounds = tuple(range(1, 4098))
        with self.assertRaises(ValueError):
            self.c.reconcile({'a': 0}, Histogram(big_bounds, (0,) * 4098))


class WindowIsolationAndInteropTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.path = Path(self._temp.name) / 'b.db'
        self.c = Collector(self.path)
        self.pooled = POOLED
        self.c.ingest('east', 1, EAST_G1)
        self.c.ingest('west', 1, WEST_G1)
        self.w1 = self.c.reconcile({'east': 1, 'west': 1}, self.pooled)

    def tearDown(self):
        self._temp.cleanup()

    def test_multiple_windows_freeze_evidence_and_publish_order(self):
        c = self.c
        w1_gate = self.w1.gate(('east',), 10, 4)
        c.ingest('west', 2, WEST_G2)
        w2 = c.reconcile({'east': 1, 'west': 2}, self.pooled)

        self.assertEqual(self.w1.gate(('east',), 10, 4), w1_gate)
        self.assertEqual(w2.gate(('east',), 10, 4), (4, 4, 'admit'))

        # w2 exact publish becomes active
        self.assertEqual(w2.publish(('east',), (10, 20, 30)),
                         Histogram((10, 20, 30), (1, 3, 1, 0)))
        self.assertEqual(c.active(), Histogram((10, 20, 30), (1, 3, 1, 0)))

        # the older window can still publish and then owns the active slot
        self.assertEqual(self.w1.publish(('east',), (30,)),
                         Histogram((30,), (5, 0)))
        self.assertEqual(c.active(), Histogram((30,), (5, 0)))

        # legacy publish shares the same active position and wins when last
        legacy = c.publish(('east',), (20,))
        self.assertEqual(legacy, EAST_G1)
        self.assertEqual(c.active(), EAST_G1)
        # a window publish after that wins again, and survives reopening
        w2.publish(('east',), (10, 20, 30))
        self.assertEqual(Collector(self.path).active(),
                         Histogram((10, 20, 30), (1, 3, 1, 0)))

    def test_full_cohort_publish_matches_pooled_projection(self):
        # Cohort = every source: cumulative sums are pinned to the pool.
        result = self.w1.publish(('east', 'west'), (10, 30))
        self.assertEqual(result, self.pooled.project((10, 30)))
        self.assertEqual(result, Histogram((10, 30), (3, 4 + 2, 1)))

    def test_single_source_cohort_still_uses_excluded_evidence(self):
        # east alone at bound 10 keeps the full range constrained by west.
        self.assertEqual(self.w1.gate(('east',), 10, 4), (2, 5, 'hold'))
        # west alone has exact fine structure at gen1 for (20,30)
        self.assertEqual(self.w1.publish(('west',), (20, 30)), WEST_G1)

    def test_large_counts_above_32bit(self):
        k = 10 ** 10
        pooled_big = Histogram((10, 20, 30), (3 * k, 4 * k, 2 * k, 1 * k))
        c = self.c
        c.ingest('big-east', 1, Histogram((20,), (4 * k, 1 * k)))
        c.ingest('big-west', 1, Histogram((20, 30), (3 * k, 1 * k, 1 * k)))
        w = c.reconcile({'big-east': 1, 'big-west': 1}, pooled_big)
        self.assertEqual(w.gate(('big-east',), 10, 4 * k),
                         (2 * k, 5 * k, 'hold'))
        self.assertEqual(w.gate(('big-east',), 10, 5 * k),
                         (2 * k, 5 * k, 'admit'))
        self.assertEqual(w.publish(('big-east',), (30,)),
                         Histogram((30,), (5 * k, 0)))


if __name__ == '__main__':
    unittest.main(verbosity=2)
