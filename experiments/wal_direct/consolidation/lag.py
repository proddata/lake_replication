#!/usr/bin/env python3
"""Time from client commit response to first observed durable publication count."""
import argparse
import json
import math
from pathlib import Path


def position(lsn):
    hi, lo = lsn.split('/')
    return int(hi, 16) * 2**32 + int(lo, 16)


def observed_lag(source, samples, total):
    if len(source) != total or total < 1:
        raise ValueError('incomplete source timeline')
    last = 0
    for i, (seq, seconds, _) in enumerate(source, 1):
        if seq != i or not math.isfinite(seconds) or seconds < last:
            raise ValueError('invalid client timeline')
        last = seconds
    delays = []
    last = 0
    previous = 0
    for row in samples:
        commits, now = row['commits'], row['seconds']
        end = position(row['published_lsn'])
        if (not math.isfinite(now) or now < last or not len(delays) <= commits <= total
                or end < previous or position(row['feedback_lsn']) > end):
            raise ValueError('inconsistent progress sample')
        previous, last = end, now
        while len(delays) < commits:
            # The publisher can commit while a source reply is in transit.
            delays.append(max(0, now-source[len(delays)][1]))
    if len(delays) != total:
        raise ValueError('missing final progress')
    delays.sort()
    return dict(p50=delays[math.ceil(total*.50)-1], p95=delays[math.ceil(total*.95)-1],
                p99=delays[math.ceil(total*.99)-1], maximum=delays[-1])


def measure(path):
    result = json.loads((path/'results.json').read_text())
    if result['status'] != 'passed':
        raise ValueError('failed run cannot establish complete lag')
    samples = [json.loads(line) for line in (path/'progress.jsonl').read_text().splitlines()]
    source = [json.loads(line) for line in (path/'source.jsonl').read_text().splitlines()]
    return observed_lag(source, samples+[result['final']], result['seconds']*result['target_tps'])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('runs', type=Path, nargs='+')
    for path in parser.parse_args().runs:
        print(path.name, json.dumps(measure(path)))
