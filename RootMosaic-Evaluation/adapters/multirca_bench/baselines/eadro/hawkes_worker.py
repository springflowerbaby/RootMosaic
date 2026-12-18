"""Python 3.7 worker for the official tick 0.7.0.1 Windows wheel.

Only ADM4 is used; disable discovery of the unrelated, broken global TensorFlow
installation required by tick's optional cumulant estimator. No estimator fallback.
"""
import argparse
import json
from pathlib import Path
import sys
import warnings

sys.modules['tensorflow'] = None
import numpy as np
from tick.hawkes import HawkesADM4


def encode(events, node_num, event_num, duration):
    result = np.zeros((node_num, event_num), dtype=np.float32)
    for node in range(node_num):
        streams = {}
        for n, event, timestamp in events:
            if n == node and 0 <= timestamp < duration:
                streams.setdefault(event, []).append(float(timestamp))
        active = sorted(streams)
        if not active:
            continue  # Observed empty event stream, no fabricated events at t=0.
        knots = []
        for event in active:
            times = np.asarray(sorted(streams[event]), dtype=np.float64)
            for i in range(1, len(times)):
                if times[i] <= times[i-1]:
                    times[i] = np.nextafter(times[i-1], np.inf)
            if times[-1] >= duration:
                raise ValueError('Tie resolution moved an event outside the window')
            knots.append(times)
        model = HawkesADM4(3, n_threads=1)
        model.fit(knots, end_times=float(duration), baseline_start=np.ones(len(active)) * .2)
        baseline = model.baseline
        if not np.isfinite(baseline).all() or (baseline < 0).any():
            raise RuntimeError('Non-finite/negative Hawkes baseline; no substitute features produced')
        result[node, active] = baseline
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--jobs', required=True)
    args = parser.parse_args()
    payload = json.loads(Path(args.jobs).read_text(encoding='utf-8'))
    warnings.filterwarnings('ignore', category=RuntimeWarning)
    for i, job in enumerate(payload['jobs']):
        out = Path(job['output'])
        if not out.exists():
            features = encode(job['events'], payload['node_num'], payload['event_num'], payload['duration'])
            np.save(out, features, allow_pickle=False)
        if (i + 1) % 10 == 0 or i + 1 == len(payload['jobs']):
            print('Hawkes {}/{}'.format(i+1, len(payload['jobs'])), flush=True)


if __name__ == '__main__':
    main()
