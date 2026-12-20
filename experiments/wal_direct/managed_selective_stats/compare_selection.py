"""Compare two fixed, same-image ordered idle replays with projection off/on."""
import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'managed_replay'))
from compare import identity, summarize


def compare(off, on):
    if [run['selective_stats'] for run in (off, on)] != ['off', 'on']:
        raise ValueError('supply the off and on results in that order')
    for run in (off, on):
        if (run['arm'] != 'idle' or run['status'] != 'passed' or run['cleanup_returncode']
                or not all(check['passed'] for check in run['checks'])):
            raise ValueError(f"unsuccessful idle replay {run['project']}")
    if (off['project'] == on['project'] or identity(off) != identity(on)
            or off['files_sha256'] != on['files_sha256']
            or off['final_rows_sha256'] != on['final_rows_sha256']):
        raise ValueError('pair differs in source, runtime, age, caps or final row witnesses')
    return [dict(selection=run['selective_stats'], projection_traces=run['projection_traces'],
                 **summarize(run)) for run in (off, on)]


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('off', type=Path)
    parser.add_argument('on', type=Path)
    args = parser.parse_args()
    print(json.dumps(compare(json.loads(args.off.read_text()), json.loads(args.on.read_text())),
                     indent=2, allow_nan=False))
