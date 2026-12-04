from pathlib import Path
from tempfile import TemporaryDirectory

from histograms import Collector, Histogram, Incompatible


WANT = Histogram((10, 100), (7, 10, 7))


def exercise(path):
    collector = Collector(path)
    collector.ingest('east', 1, Histogram((10, 30, 100), (2, 3, 4, 5)))
    collector.ingest('west', 1, Histogram((10, 100), (5, 3, 2)))
    result = collector.publish(('east', 'west'), (10, 100))
    try:
        collector.publish(('east', 'west'), (10, 30, 100))
    except Incompatible:
        return result, Collector(path).active()
    raise AssertionError('split bucket was accepted')


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp) / 'buckets.db') == (WANT, WANT)
        print('merged=7,10,7 total=24 split_bucket=rejected previous_publication=retained')
