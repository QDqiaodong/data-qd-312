"""Acceptance scenario 4: full-scale RouteReplay plan under an address-space cap.

Run under the production validator's 64 MiB cap, e.g.:

    ulimit -v 65536 && python3 -B route_replay_scenario.py

Builds eight 4096-minute receiver series.  Two routes swap a clean/soiled
advantage halfway through, so the cheapest plan must switch exactly at that
boundary; six more routes are eligible most of the time but break eligibility
in periodic bursts.  The driver checks the optimal cost, switch position and
complete leg path, and that every receiver read is byte-for-byte identical
before and after the replay.
"""
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from histograms import Collector, Histogram, Rollup, RouteReplay  # noqa: E402

N = 4096
DWELL = 256
BOUND = 10
WIDTH = 1
MIN_SAMPLES = 10
MAX_PPM = 400000
SWAP = 2048
LINES = 8


def rows_for():
    rows = {}
    rows['r0'] = [(0, 100) if m < SWAP else (100, 100) for m in range(N)]
    rows['r1'] = [(100, 100) if m < SWAP else (0, 100) for m in range(N)]
    for i in range(2, 8):
        period = 40 + 5 * i
        gap = 6 + i
        rows[f'r{i}'] = [(60, 100) if (m + 7 * i) % period < gap
                         else (30, 100) for m in range(N)]
    return rows


def build(tmp, name, rows):
    collector = Collector(tmp / f'{name}-c.db')
    rollup = Rollup(collector, tmp / f'{name}-r.db', ('s',), (BOUND,), 0,
                    batch_limit=256)
    for start in range(0, N, 16):
        chunk = min(16, N - start)
        for minute in range(start, start + chunk):
            bad, total = rows[minute]
            rollup.submit('s', minute, minute,
                          Histogram((BOUND,), (total - bad, bad)))
        rollup.seal('s', start + chunk - 1, start + chunk)
        rollup.pump(16)
    return rollup


def read_all(rollup):
    out, after = [], -1
    while True:
        batch = rollup.read(after, 16)
        if not batch:
            return out
        out.extend(batch)
        after = batch[-1][0]


def main():
    start = time.time()
    print(f'[start] VmSize={open("/proc/self/status").read().split("VmSize:")[1].split()[0]} KiB')
    rows = rows_for()
    tmp = Path(tempfile.mkdtemp(prefix='route-replay-', dir='/tmp'))
    names = [f'r{i}' for i in range(LINES)]
    routes = {name: build(tmp, name, rows[name]) for name in names}
    before = {name: read_all(routes[name]) for name in names}

    replay = RouteReplay(routes, BOUND, WIDTH, MIN_SAMPLES, MAX_PPM)
    switches = {(a, b): 1 for a in names for b in names if a != b}
    dwell = {name: DWELL for name in names}
    t = time.time()
    result = replay.plan(3, N - 1, 'r0', dwell, switches)
    print(f'[plan] cost={result[0]} switches={result[1]} legs={result[2]} '
          f'in {time.time() - t:.2f}s')
    assert result == (1, 1, ((3, SWAP - 1, 'r0'), (SWAP, N - 1, 'r1')))

    after = {name: read_all(routes[name]) for name in names}
    assert before == after, 'a receiver read changed during the replay'
    print(f'[reads] {len(before["r0"])} minutes per route unchanged: OK')
    print(f'[done] elapsed={time.time() - start:.2f}s '
          f'VmSize={open("/proc/self/status").read().split("VmSize:")[1].split()[0]} KiB')
    print('SCENARIO 4 ROUTE REPLAY PASS')


if __name__ == '__main__':
    main()
