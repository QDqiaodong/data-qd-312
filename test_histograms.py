import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import WANT, exercise
from histograms import Collector, Histogram, Incompatible


class CollectorTests(unittest.TestCase):
    def test_exact_projection_and_failed_publication(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'buckets.db'), (WANT, WANT))

    def test_snapshot_replay_stale_write_and_missing_sources(self):
        with TemporaryDirectory() as temp:
            collector = Collector(Path(temp) / 'buckets.db')
            histogram = Histogram((5,), (3, 1))
            self.assertTrue(collector.ingest('west', 2, histogram))
            self.assertFalse(collector.ingest('west', 2, histogram))
            with self.assertRaises(ValueError):
                collector.ingest('west', 1, histogram)
            with self.assertRaises(Incompatible):
                collector.publish(('east', 'west'), (5,))
            self.assertIsNone(collector.active())
            self.assertEqual(collector.publish(('west',), (5,)), histogram)
