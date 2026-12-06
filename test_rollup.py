"""Tests for Rollup: sealed minute delivery into a separate receiver DB."""
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from histograms import Collector, Histogram, Incompatible, Rollup


BOUNDS = (10,)


def hist(low, high):
    return Histogram(BOUNDS, (low, high))


class RollupTests(unittest.TestCase):
    def setUp(self):
        self._temp = TemporaryDirectory()
        self.dir = Path(self._temp.name)
        self.collector = Collector(self.dir / 'collector.db')
        self.receiver = self.dir / 'receiver.db'

    def tearDown(self):
        self._temp.cleanup()

    def rollup(self, **kwargs):
        return Rollup(self.collector, self.receiver, ('east', 'west'),
                      BOUNDS, 0, **kwargs)

    def single(self, **kwargs):
        return Rollup(self.collector, self.receiver, ('east',),
                      BOUNDS, 0, **kwargs)

    # -- acceptance scenario 1 ---------------------------------------------

    def test_scenario1_seal_gap_full_and_reopen_after_committed_exit(self):
        r = self.rollup(batch_limit=3)
        self.assertEqual(r.submit('east', 0, 0, hist(4, 1)), 'accepted')
        self.assertEqual(r.submit('east', 2, 2, hist(3, 2)), 'accepted')
        self.assertTrue(r.seal('east', 2, 3))
        self.assertEqual(r.submit('west', 0, 0, hist(2, 3)), 'accepted')
        self.assertTrue(r.seal('west', 2, 1))

        self.assertEqual(r.pump(2), ())
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 3, 3, hist(1, 1))
        self.assertEqual(ctx.exception.reason, 'full')

        self.assertEqual(r.submit('east', 1, 0, hist(5, 2)), 'accepted')
        self.assertEqual(r.submit('east', 1, 0, hist(5, 2)), 'duplicate')

        # A fresh forwarding process commits two minutes, then dies at the
        # committed checkpoint.
        other = self.rollup(batch_limit=3)

        def exit_after_commit(event):
            if event == 'committed':
                raise SystemExit('simulated crash after commit')

        with self.assertRaises(SystemExit):
            other.pump(2, checkpoint=exit_after_commit)

        reader = self.rollup(batch_limit=3)
        self.assertEqual(reader.read(-1, 16), (
            (0, hist(11, 6)),
            (1, hist(0, 0)),
        ))

        self.assertEqual(other.pump(2), ((2, hist(3, 2)),))
        self.assertEqual(reader.read(-1, 16), (
            (0, hist(11, 6)),
            (1, hist(0, 0)),
            (2, hist(3, 2)),
        ))

        # Quota reclaimed after delivery; the retired replay sees no content.
        self.assertEqual(r.submit('east', 3, 3, hist(1, 1)), 'accepted')
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 1, 0, hist(5, 2))
        self.assertEqual(ctx.exception.reason, 'retired')

    # -- acceptance scenario 2 ---------------------------------------------

    def test_scenario2_prepared_pause_race_and_callback_failure(self):
        c = self.collector
        c.ingest('east', 9, Histogram((10,), (1, 1)))
        legacy = c.publish(('east',), (10,))  # active legacy publication

        r = self.rollup(batch_limit=8)
        for name in ('east', 'west'):
            for seq, minute in enumerate((0, 1, 2)):
                r.submit(name, seq, minute, hist(1, 0))
            r.seal(name, 2, 3)
        self.assertEqual(len(r.pump(3)), 3)
        self.assertEqual(c.active(), legacy)  # legacy path untouched

        for name in ('east', 'west'):
            r.submit(name, 3, 3, hist(1, 0))
            r.seal(name, 3, 4)

        class Pause(Exception):
            pass

        paused_events = []

        def pause_at_prepared(event):
            paused_events.append(event)
            if event == 'prepared':
                raise Pause()

        proc_a = self.rollup(batch_limit=8)
        with self.assertRaises(Pause):
            proc_a.pump(1, checkpoint=pause_at_prepared)
        self.assertEqual(paused_events, ['prepared'])
        self.assertNotIn(3, [m for m, _h in proc_a.read(-1, 16)])

        # Collection continues while the other process is parked.
        for name in ('east', 'west'):
            r.submit(name, 4, 4, hist(2, 2))
        self.assertEqual(r.submit('west', 4, 4, hist(2, 2)), 'duplicate')

        # The competing process delivers minute 3 first.
        proc_b = self.rollup(batch_limit=8)
        self.assertEqual(proc_b.pump(2), ((3, hist(2, 0)),))
        # Resuming A must neither duplicate nor overwrite minute 3.
        self.assertEqual(proc_a.pump(2), ())
        minutes = [m for m, _h in proc_b.read(-1, 16)]
        self.assertEqual(minutes, [0, 1, 2, 3])

        # New seals release minute 4.
        for name in ('east', 'west'):
            r.seal(name, 4, 5)
        self.assertEqual(proc_a.pump(2), ((4, hist(4, 4)),))

        # prepared failure in its own temporary pair: nothing is written.
        with TemporaryDirectory() as independent:
            base = Path(independent)
            collector2 = Collector(base / 'c.db')
            r2 = Rollup(collector2, base / 'r.db', ('s',), BOUNDS, 0,
                        batch_limit=2)
            r2.submit('s', 0, 0, hist(4, 4))
            r2.seal('s', 0, 1)

            def fail(event):
                if event == 'prepared':
                    raise ValueError('prepared callback blew up')

            with self.assertRaises(ValueError):
                r2.pump(1, checkpoint=fail)
            self.assertEqual(r2.read(-1, 16), ())
            self.assertEqual(r2.pump(1), ((0, hist(4, 4)),))
            self.assertEqual(r2.read(-1, 16), ((0, hist(4, 4)),))

    # -- declaration and quota rules ---------------------------------------

    def test_seal_pending_backtrack_conflict_and_quota(self):
        r = self.single(batch_limit=4)
        r.submit('east', 0, 0, hist(1, 0))
        r.submit('east', 1, 1, hist(1, 0))
        # next_seq 5 would exceed base(0) + batch_limit(4).
        with self.assertRaises(Incompatible) as ctx:
            r.seal('east', 1, 5)
        self.assertEqual(ctx.exception.reason, 'full')
        self.assertTrue(r.seal('east', 1, 3))
        self.assertFalse(r.seal('east', 1, 3))
        # through 2 advances, but the previous declaration still misses seq 2.
        with self.assertRaises(Incompatible) as ctx:
            r.seal('east', 2, 3)
        self.assertEqual(ctx.exception.reason, 'seal_pending')

        # Fill seq 2 with minute 1; the earlier seal advances safety to 1.
        r.submit('east', 2, 1, hist(1, 0))
        self.assertEqual(r.pump(16), ((0, hist(1, 0)), (1, hist(2, 0))))

        # Now base is 2 (seq 0..2 were delivered), so next_seq 4 fits.  No
        # further seal is pending, so a backwards declaration is a conflict.
        self.assertTrue(r.seal('east', 4, 4))
        self.assertEqual(r.pump(16), ())
        with self.assertRaises(Incompatible) as ctx:
            r.seal('east', 3, 4)  # backwards
        self.assertEqual(ctx.exception.reason, 'seal_pending')
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 3, 5, hist(1, 0))  # seq < next but minute past seal
        self.assertEqual(ctx.exception.reason, 'seal_conflict')
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 4, 4, hist(1, 0))  # seq >= next inside sealed minute
        self.assertEqual(ctx.exception.reason, 'seal_conflict')

        r.submit('east', 3, 2, hist(1, 0))
        self.assertEqual(r.pump(16),
                         ((2, hist(1, 0)), (3, hist(0, 0)), (4, hist(0, 0))))

    def test_seal_pending_waits_for_gap_then_advances(self):
        r = self.single(batch_limit=4)
        r.submit('east', 0, 0, hist(1, 0))
        # through 0 with next_seq 3 promises seq 1 and 2 which are missing.
        self.assertTrue(r.seal('east', 0, 3))
        self.assertEqual(r.pump(16), ())
        with self.assertRaises(Incompatible) as ctx:
            r.seal('east', 1, 3)  # previous declaration misses batches
        self.assertEqual(ctx.exception.reason, 'seal_pending')
        r.submit('east', 1, 0, hist(1, 0))
        r.submit('east', 2, 0, hist(1, 0))
        # Filling the gap makes the safe minute advance without a new seal.
        self.assertEqual(r.pump(16), ((0, hist(3, 0)),))
        # Delivered sequences are retired, so replay reports retirement rather
        # than re-comparing content.
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 1, 0, hist(1, 0))
        self.assertEqual(ctx.exception.reason, 'retired')

    def test_batch_order_and_duplicate_content_conflict(self):
        r = self.single(batch_limit=8)
        r.submit('east', 2, 2, hist(1, 0))
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 1, 3, hist(1, 0))  # later minute for earlier seq
        self.assertEqual(ctx.exception.reason, 'batch_order')
        r.submit('east', 1, 1, hist(1, 0))
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 3, 1, hist(1, 0))  # earlier minute for later seq
        self.assertEqual(ctx.exception.reason, 'batch_order')

    def test_identical_seq_different_content_is_batch_conflict(self):
        r = self.single(batch_limit=4)
        r.submit('east', 0, 0, hist(1, 0))
        with self.assertRaises(Incompatible) as ctx:
            r.submit('east', 0, 0, hist(2, 0))
        self.assertEqual(ctx.exception.reason, 'batch_conflict')

    # -- read and pump parameter validation --------------------------------

    def test_reader_window_and_parameter_validation(self):
        r = self.rollup(batch_limit=2)
        for after, limit in ((-2, 1), (4096, 1), (-1, 0), (-1, 17), (True, 1),
                             (-1, True), (-1, 1.0), ('-1', 1)):
            with self.assertRaises(ValueError):
                r.read(after, limit)
        for limit in (0, 17, True, 1.0, '1'):
            with self.assertRaises(ValueError):
                r.pump(limit)
        with self.assertRaises(ValueError):
            r.pump(1, checkpoint='prepared')

    def test_constructor_validation_and_series_conflict(self):
        good = self.rollup(batch_limit=2)
        self.assertEqual(good.pump(1), ())
        # Same configuration reopens fine.
        again = Rollup(self.collector, self.receiver, ('east', 'west'),
                       BOUNDS, 0, batch_limit=2)
        self.assertEqual(again.pump(1), ())
        with self.assertRaises(Incompatible) as ctx:
            Rollup(self.collector, self.receiver, ('east', 'west'),
                   (10, 20), 0, batch_limit=2)
        self.assertEqual(ctx.exception.reason, 'series_conflict')
        with self.assertRaises(Incompatible) as ctx:
            Rollup(self.collector, self.receiver, ('east',), BOUNDS, 0,
                   batch_limit=2)
        self.assertEqual(ctx.exception.reason, 'series_conflict')

        c = self.collector
        bad = [
            dict(sources=(), bounds=BOUNDS, start=0, batch_limit=1),
            dict(sources=('a', 'a'), bounds=BOUNDS, start=0, batch_limit=1),
            dict(sources=('a',), bounds=(), start=0, batch_limit=1),
            dict(sources=('a',), bounds=(10, 10), start=0, batch_limit=1),
            dict(sources=('a',), bounds=tuple(range(1, 18)), start=0, batch_limit=1),
            dict(sources=('',), bounds=BOUNDS, start=0, batch_limit=1),
            dict(sources=('a' * 129,), bounds=BOUNDS, start=0, batch_limit=1),
            dict(sources=('a',), bounds=BOUNDS, start=-1, batch_limit=1),
            dict(sources=('a',), bounds=BOUNDS, start=2 ** 63 - 4095, batch_limit=1),
            dict(sources=('a',), bounds=BOUNDS, start=True, batch_limit=1),
            dict(sources=('a',), bounds=BOUNDS, start=0, batch_limit=0),
            dict(sources=('a',), bounds=BOUNDS, start=0, batch_limit=257),
            dict(sources=('a',), bounds=BOUNDS, start=0, batch_limit=True),
            dict(sources=('a',), bounds=BOUNDS, start=0, batch_limit=1.0),
        ]
        with TemporaryDirectory() as other_dir:
            other_c = Collector(Path(other_dir) / 'c.db')
            other_r = Path(other_dir) / 'r.db'
            for params in bad:
                with self.assertRaises(ValueError):
                    Rollup(other_c, other_r, **params)


if __name__ == '__main__':
    unittest.main(verbosity=2)
